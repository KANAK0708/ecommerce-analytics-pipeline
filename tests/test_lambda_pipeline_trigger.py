"""Unit tests for aws/lambda_pipeline_trigger.py. No AWS calls, no real credentials.

S3 and Glue are replaced by small in-memory fakes. One test also drives the Glue
adapter through botocore's Stubber, which checks the request shapes against the
real Glue API model.
"""

from __future__ import annotations

import hashlib
import io
import itertools
from datetime import datetime, timedelta, timezone

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from aws import lambda_bronze_validator as v
from aws import lambda_pipeline_trigger as t

BUCKET = v.EXPECTED_BUCKET
T0 = datetime(2026, 12, 25, 10, 0, 0, tzinfo=timezone.utc)
NAMES = ("customers", "inventory", "orders")
GOOD = {name: (v.EXPECTED_HEADERS[name] + "\n" + ",".join("x" * len(v.EXPECTED_HEADERS[name].split(","))) + "\n")
        for name in NAMES}


def client_error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


class FakeS3:
    def __init__(self):
        self.objects: dict[str, tuple[bytes, datetime]] = {}

    def put(self, name: str, seconds: int = 0, body: str | None = None) -> dict:
        """Store bronze/<name>.csv uploaded at T0+seconds and return its S3 event."""
        key = f"bronze/{name}.csv"
        data = (GOOD[name] if body is None else body).encode()
        self.objects[key] = (data, T0 + timedelta(seconds=seconds))
        return {"Records": [{"eventName": "ObjectCreated:Put",
                             "s3": {"bucket": {"name": BUCKET},
                                    "object": {"key": key, "size": len(data),
                                               "eTag": hashlib.md5(data).hexdigest(), "sequencer": "0"}}}]}

    def _get(self, key, operation):
        if key not in self.objects:
            raise client_error("404" if operation == "HeadObject" else "NoSuchKey", operation)
        return self.objects[key]

    def get_object(self, Bucket, Key, Range):
        return {"Body": io.BytesIO(self._get(Key, "GetObject")[0][:4096])}

    def head_object(self, Bucket, Key):
        data, modified = self._get(Key, "HeadObject")
        return {"ContentLength": len(data), "LastModified": modified,
                "ETag": f'"{hashlib.md5(data).hexdigest()}"'}


class FakeGlue:
    """Behaves like a job with MaxConcurrentRuns=1."""

    def __init__(self):
        self.runs: list[dict] = []
        self.errors: list[str] = []  # error codes to raise on the next start calls
        self._ids = itertools.count(1)

    def get_job_runs(self, JobName, MaxResults):
        return {"JobRuns": list(reversed(self.runs))[:MaxResults]}

    def start_job_run(self, JobName, Arguments):
        if self.errors:
            raise client_error(self.errors.pop(0), "StartJobRun")
        if any(r["JobRunState"] == "RUNNING" for r in self.runs):
            raise client_error("ConcurrentRunsExceededException", "StartJobRun")
        run = {"Id": f"jr_{next(self._ids)}", "JobRunState": "RUNNING", "Arguments": Arguments}
        self.runs.append(run)
        return {"JobRunId": run["Id"]}


@pytest.fixture(autouse=True)
def job_name(monkeypatch):
    monkeypatch.setenv("GLUE_JOB_NAME", "ecommerce-medallion-etl")
    monkeypatch.delenv("BATCH_WINDOW_SECONDS", raising=False)


@pytest.fixture
def aws():
    return FakeS3(), FakeGlue()


def run(event, aws):
    return t.lambda_handler(event, None, s3=aws[0], glue=aws[1])


def outcome(event, aws) -> str:
    return run(event, aws)["outcomes"][0]["outcome"]


def upload_all(s3, offsets=(0, 1, 2)) -> list[dict]:
    return [s3.put(name, seconds) for name, seconds in zip(NAMES, offsets)]


# --- parsing and rejection (rules come from the Phase 3 validator) ---
def test_valid_event_is_parsed(aws):
    event = aws[0].put("orders")
    result = run(event, aws)
    assert result["records"] == 1 and result["valid"] == 1
    assert result["outcomes"][0]["key"] == "bronze/orders.csv"


@pytest.mark.parametrize("change", [
    {"bucket": {"name": "someone-elses-bucket"}},
    {"object": {"key": "bronze/products.csv", "size": 10}},
    {"object": {"key": "silver/orders.csv", "size": 10}},
    {"object": {"key": "bronze/orders.json", "size": 10}},
    {"object": {"key": "bronze/orders.csv", "size": 0}},
])
def test_invalid_bucket_or_file_is_rejected(aws, change):
    upload_all(aws[0])
    event = aws[0].put("orders", 3)
    event["Records"][0]["s3"].update(change)
    result = run(event, aws)
    assert result["rejected"] == 1 and result["outcomes"][0]["outcome"] == "INVALID_FILE"
    assert aws[1].runs == []


@pytest.mark.parametrize("event", [None, {}, {"Records": "x"}, {"Records": [1, {"sqs": {}}]}])
def test_non_s3_events_are_ignored(aws, event):
    assert run(event, aws)["outcomes"] == []


# --- batch detection ---
@pytest.mark.parametrize("present", [("orders",), ("customers", "orders"), ("customers", "inventory")])
def test_incomplete_batch_waits(aws, present):
    events = [aws[0].put(name) for name in present]
    assert [outcome(e, aws) for e in events] == ["WAITING_FOR_FILES"] * len(present)
    assert aws[1].runs == []


@pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
def test_three_arrivals_start_glue_exactly_once_in_any_order(aws, order):
    for i in order:
        run(aws[0].put(NAMES[i], seconds=i), aws)
    assert len(aws[1].runs) == 1


@pytest.mark.parametrize("delivery", list(itertools.permutations(range(3))))
def test_out_of_order_delivery_after_all_uploaded(aws, delivery):
    """Same-second uploads and late events must still give one run, never zero."""
    events = upload_all(aws[0], offsets=(0, 0, 0))
    outcomes = []
    for i in delivery:
        outcomes.append(outcome(events[i], aws))
    assert outcomes == ["STARTED", "ALREADY_STARTED", "ALREADY_STARTED"]
    assert len(aws[1].runs) == 1


def test_last_delivered_event_for_the_newest_file_is_not_needed(aws):
    """The newest file's event arrives before the others exist: a later event starts the run."""
    s3 = aws[0]
    orders = s3.put("orders", 5)
    assert outcome(orders, aws) == "WAITING_FOR_FILES"
    s3.put("inventory", 4)
    customers = s3.put("customers", 3)  # older timestamp, e.g. a slower multipart upload
    assert outcome(customers, aws) == "STARTED"


def test_one_new_file_beside_old_ones_does_not_start(aws):
    upload_all(aws[0])
    assert outcome(aws[0].put("orders", 3600, GOOD["orders"] * 1), aws) == "STALE_BATCH"
    assert aws[1].runs == []


def test_batch_window_is_configurable(aws, monkeypatch):
    monkeypatch.setenv("BATCH_WINDOW_SECONDS", "7200")
    upload_all(aws[0])
    assert outcome(aws[0].put("orders", 3600), aws) == "STARTED"


def test_one_bad_file_blocks_the_batch(aws):
    s3 = aws[0]
    s3.put("customers", body="wrong,header\n1,2\n")
    s3.put("inventory", 1)
    orders = s3.put("orders", 2)
    result = run(orders, aws)["outcomes"][0]
    assert result["outcome"] == "BATCH_REJECTED"
    assert result["rejected_files"] == {"bronze/customers.csv": ["header_mismatch"]}
    assert aws[1].runs == []


def test_event_for_an_overwritten_file_is_skipped(aws):
    events = upload_all(aws[0])
    aws[0].put("orders", 30, GOOD["orders"] + GOOD["orders"].splitlines()[1] + "\n")
    assert outcome(events[2], aws) == "SUPERSEDED"
    assert aws[1].runs == []


# --- idempotency, retries, failures ---
def test_repeated_invocations_start_once(aws):
    events = upload_all(aws[0])
    for event in events * 5:
        run(event, aws)
    assert len(aws[1].runs) == 1


@pytest.mark.parametrize("state", ["SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED"])
def test_a_batch_already_attempted_is_not_started_again(aws, state):
    events = upload_all(aws[0])
    run(events[2], aws)
    aws[1].runs[0]["JobRunState"] = state
    assert outcome(events[2], aws) == "ALREADY_STARTED"
    assert len(aws[1].runs) == 1


def test_reupload_after_a_failed_run_is_a_new_batch(aws):
    run(upload_all(aws[0])[2], aws)
    aws[1].runs[0]["JobRunState"] = "FAILED"
    for event in upload_all(aws[0], offsets=(3600, 3601, 3602)):
        run(event, aws)
    assert len(aws[1].runs) == 2
    assert aws[1].runs[0]["Arguments"]["--batch_id"] != aws[1].runs[1]["Arguments"]["--batch_id"]


def test_busy_job_raises_so_lambda_retries(aws):
    run(upload_all(aws[0])[2], aws)
    events = upload_all(aws[0], offsets=(60, 61, 62))
    with pytest.raises(ClientError, match="ConcurrentRunsExceededException"):
        run(events[2], aws)
    aws[1].runs[0]["JobRunState"] = "SUCCEEDED"
    assert outcome(events[2], aws) == "STARTED"  # the retry


def test_glue_error_is_raised_and_the_retry_succeeds(aws):
    events = upload_all(aws[0])
    aws[1].errors.append("ThrottlingException")
    with pytest.raises(ClientError):
        run(events[2], aws)
    assert outcome(events[2], aws) == "STARTED"
    assert len(aws[1].runs) == 1


def test_s3_access_error_is_raised(aws):
    events = upload_all(aws[0])

    def denied(**kwargs):
        raise client_error("AccessDenied", "HeadObject")

    aws[0].head_object = denied
    with pytest.raises(ClientError, match="AccessDenied"):
        run(events[2], aws)
    assert aws[1].runs == []


@pytest.mark.parametrize("value", [None, ""])
def test_no_job_name_means_no_glue_calls(aws, monkeypatch, value):
    if value is None:
        monkeypatch.delenv("GLUE_JOB_NAME")
    else:
        monkeypatch.setenv("GLUE_JOB_NAME", value)
    events = upload_all(aws[0])
    assert t.lambda_handler(events[2], None, s3=aws[0], glue=object())["outcomes"][0]["outcome"] == "GLUE_DISABLED"


def test_glue_adapter_uses_the_real_api_shapes():
    client = boto3.client("glue", region_name="ap-south-1",
                          aws_access_key_id="testing", aws_secret_access_key="testing")
    job = t.GlueJob(client, "ecommerce-medallion-etl")
    with Stubber(client) as stub:
        stub.add_response("get_job_runs",
                          {"JobRuns": [{"Id": "jr_1", "Arguments": {"--batch_id": "abc"}}]},
                          {"JobName": "ecommerce-medallion-etl", "MaxResults": 50})
        stub.add_response("start_job_run", {"JobRunId": "jr_2"},
                          {"JobName": "ecommerce-medallion-etl", "Arguments": {"--batch_id": "def"}})
        assert job.find_run("abc") == "jr_1"
        assert job.start("def") == "jr_2"
        stub.assert_no_pending_responses()
