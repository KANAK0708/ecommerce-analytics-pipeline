"""Tests for the Lambda orchestration. No AWS calls, no real credentials.

FakeS3 enforces aws/deploy/lambda-policy.json, so a handler that reaches outside
its permissions fails here the way it would in AWS.
"""

from __future__ import annotations

import fnmatch
import hashlib
import io
import itertools
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import ANY, Stubber

from aws import batch_ledger as bl
from aws import lambda_bronze_validator as v
from aws import lambda_pipeline_trigger as t
from aws import make_manifest

BUCKET = v.EXPECTED_BUCKET
NAMES = ("customers", "inventory", "orders")
POLICY = json.loads((Path(__file__).resolve().parents[1] / "aws" / "deploy" / "lambda-policy.json").read_text())
T0 = datetime(2026, 12, 25, 10, 0, 0, tzinfo=timezone.utc)


def error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


def allowed(action: str, resource: str, prefix: str | None = None) -> bool:
    for s in POLICY["Statement"]:
        actions = [s["Action"]] if isinstance(s["Action"], str) else s["Action"]
        resources = [s["Resource"]] if isinstance(s["Resource"], str) else s["Resource"]
        if action in actions and any(fnmatch.fnmatchcase(resource, r) for r in resources):
            patterns = s.get("Condition", {}).get("StringLike", {}).get("s3:prefix")
            if patterns is None or (prefix is not None and any(fnmatch.fnmatchcase(prefix, p) for p in patterns)):
                return True
    return False


class FakeS3:
    def __init__(self):
        self.objects: dict[str, tuple[bytes, datetime]] = {}
        self.clock = T0
        self.conflicts = 0  # make the next N conditional writes lose

    def put(self, key: str, data: bytes):
        self.clock += timedelta(seconds=1)
        self.objects[key] = (data, self.clock)

    def _check(self, action, key):
        if not allowed(action, f"arn:aws:s3:::{BUCKET}/{key}"):
            raise error("AccessDenied", action)

    def get_object(self, Bucket, Key, Range=None):
        self._check("s3:GetObject", Key)
        if Key not in self.objects:
            # Without unconditional s3:ListBucket, S3 hides whether a key exists.
            raise error("AccessDenied", "GetObject")
        data = self.objects[Key][0]
        if Range:
            data = data[: int(Range.split("-")[1]) + 1]
        return {"Body": io.BytesIO(data), "ETag": hashlib.md5(self.objects[Key][0]).hexdigest()}

    def put_object(self, Bucket, Key, Body, IfMatch=None, IfNoneMatch=None):
        self._check("s3:PutObject", Key)
        current = hashlib.md5(self.objects[Key][0]).hexdigest() if Key in self.objects else None
        if self.conflicts:
            self.conflicts -= 1
            raise error("PreconditionFailed", "PutObject")
        if (IfNoneMatch and current) or (IfMatch and IfMatch != current):
            raise error("PreconditionFailed", "PutObject")
        self.put(Key, Body)

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        if not allowed("s3:ListBucket", f"arn:aws:s3:::{BUCKET}", Prefix):
            raise error("AccessDenied", "ListObjectsV2")
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        page = {"Contents": [{"Key": k, "Size": len(self.objects[k][0]), "LastModified": self.objects[k][1]}
                             for k in keys[start:start + 3]], "IsTruncated": start + 3 < len(keys)}
        if page["IsTruncated"]:
            page["NextContinuationToken"] = str(start + 3)
        return page


class FakeGlue:
    """Behaves like a job with MaxConcurrentRuns=1."""

    def __init__(self):
        self.runs: list[dict] = []
        self.errors: list[str] = []
        self.ids = itertools.count(1)

    def start_job_run(self, JobName, Arguments):
        if self.errors:
            raise error(self.errors.pop(0), "StartJobRun")
        if any(r["JobRunState"] == "RUNNING" for r in self.runs):
            raise error("ConcurrentRunsExceededException", "StartJobRun")
        run = {"Id": f"jr_{next(self.ids)}", "JobRunState": "RUNNING", "Arguments": Arguments}
        self.runs.append(run)
        return {"JobRunId": run["Id"]}

    def get_job_run(self, JobName, RunId):
        for run in self.runs:
            if run["Id"] == RunId:
                return {"JobRun": run}
        raise error("EntityNotFoundException", "GetJobRun")

    def get_job_runs(self, JobName, NextToken=None):
        newest = list(reversed(self.runs))
        start = int(NextToken or 0)
        page = {"JobRuns": newest[start:start + 2]}
        if start + 2 < len(newest):
            page["NextToken"] = str(start + 2)
        return page

    def finish(self, state="SUCCEEDED"):
        self.runs[-1]["JobRunState"] = state


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("GLUE_JOB_NAME", "ecommerce-medallion-etl")
    monkeypatch.delenv("MAX_ATTEMPTS", raising=False)


@pytest.fixture
def aws():
    return FakeS3(), FakeGlue()


def content(name: str, tag: str) -> bytes:
    header = v.EXPECTED_HEADERS[name]
    return (header + "\n" + ",".join([tag] * len(header.split(","))) + "\n").encode()


def manifest(batch_id: str, files: dict[str, bytes]) -> bytes:
    return json.dumps({"batch_id": batch_id,
                       "files": {n: hashlib.sha256(d).hexdigest() for n, d in files.items()}}).encode()


def upload(s3, batch_id: str, tag: str | None = None, skip=()) -> dict[str, bytes]:
    files = {f"{n}.csv": content(n, tag or batch_id) for n in NAMES}
    for name, data in {**files, "manifest.json": manifest(batch_id, files)}.items():
        if name not in skip:
            s3.put(f"bronze/batches/{batch_id}/{name}", data)
    return files


def event(s3, key: str, bucket: str = BUCKET) -> dict:
    size = len(s3.objects[key][0]) if key in s3.objects else 10
    return {"Records": [{"eventName": "ObjectCreated:Put",
                         "s3": {"bucket": {"name": bucket}, "object": {"key": key, "size": size}}}]}


def send(aws, batch_id, name="manifest.json") -> str:
    result = t.lambda_handler(event(aws[0], f"bronze/batches/{batch_id}/{name}"), None, s3=aws[0], glue=aws[1])
    return result["outcomes"][0]["outcome"]


def tick(aws, source="aws.glue"):
    return t.lambda_handler({"source": source}, None, s3=aws[0], glue=aws[1])


def status(aws, batch_id) -> str:
    return json.loads(aws[0].objects[bl.LEDGER_KEY][0])["batches"][batch_id]["status"]


def started(aws) -> list[str]:
    return [r["Arguments"]["--batch_id"] for r in aws[1].runs]


# --- recognising a batch ---
def test_complete_batch_starts_glue_with_that_batch_folder(aws):
    files = upload(aws[0], "b1")
    assert send(aws, "b1") == "PENDING"
    args = aws[1].runs[0]["Arguments"]
    assert args["--bronze_path"] == f"s3://{BUCKET}/bronze/batches/b1/"
    for name, data in files.items():
        assert f"{name[:-4]}={hashlib.sha256(data).hexdigest()}" in args["--file_sha256"]
    assert status(aws, "b1") == "RUNNING"


@pytest.mark.parametrize("missing", ["manifest.json", "customers.csv", "inventory.csv", "orders.csv"])
def test_incomplete_batch_waits(aws, missing):
    upload(aws[0], "b1", skip=(missing,))
    present = "orders.csv" if missing != "orders.csv" else "customers.csv"
    assert send(aws, "b1", present) == "WAITING_FOR_FILES"
    assert aws[1].runs == []


@pytest.mark.parametrize("order", list(itertools.permutations(["customers.csv", "orders.csv", "manifest.json"])))
def test_one_run_whatever_order_the_events_arrive(aws, order):
    upload(aws[0], "b1")
    for name in order:
        send(aws, "b1", name)
    assert started(aws) == ["b1"]


def test_files_from_different_batches_are_never_combined(aws):
    upload(aws[0], "b1", skip=("orders.csv",))
    upload(aws[0], "b2", skip=("customers.csv", "inventory.csv"))
    assert send(aws, "b1") == "WAITING_FOR_FILES" and send(aws, "b2") == "WAITING_FOR_FILES"
    assert aws[1].runs == []


def test_file_that_does_not_match_the_manifest_is_rejected(aws):
    upload(aws[0], "b1")
    aws[0].put("bronze/batches/b1/orders.csv", content("orders", "from-another-batch"))
    assert send(aws, "b1") == "REJECTED"
    assert aws[1].runs == [] and status(aws, "b1") == "REJECTED"


def test_corrected_upload_clears_a_rejection(aws):
    files = upload(aws[0], "b1")
    aws[0].put("bronze/batches/b1/orders.csv", b"wrong,header\n1,2\n")
    assert send(aws, "b1") == "REJECTED"
    aws[0].put("bronze/batches/b1/orders.csv", files["orders.csv"])
    assert send(aws, "b1", "orders.csv") == "PENDING"
    assert started(aws) == ["b1"]


@pytest.mark.parametrize("body", [b"not json", b"[]", b'{"batch_id": "other", "files": {}}',
                                  b'{"batch_id": "b1", "files": {"customers.csv": "abc"}}'])
def test_bad_manifest_is_rejected(aws, body):
    upload(aws[0], "b1")
    aws[0].put("bronze/batches/b1/manifest.json", body)
    assert send(aws, "b1") == "REJECTED" and aws[1].runs == []


def test_reusing_a_batch_id_for_new_data_is_refused(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    aws[1].finish()
    upload(aws[0], "b1", tag="new-data")
    assert send(aws, "b1") == "BATCH_ID_REUSED"
    assert started(aws) == ["b1"]


def test_file_changed_while_queued_is_not_run(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    upload(aws[0], "b2")
    send(aws, "b2")
    aws[0].put("bronze/batches/b2/orders.csv", content("orders", "changed"))
    aws[1].finish()
    tick(aws)
    assert status(aws, "b2") == "REJECTED" and started(aws) == ["b1"]


@pytest.mark.parametrize("key", ["bronze/orders.csv", "bronze/batches/b1/extra.csv", "silver/orders.csv"])
def test_other_keys_never_start_glue(aws, key):
    upload(aws[0], "b1")
    aws[0].put(key, content("orders", "x"))
    t.lambda_handler(event(aws[0], key), None, s3=aws[0], glue=aws[1])
    assert aws[1].runs == []


def test_wrong_bucket_and_non_s3_events_are_ignored(aws):
    upload(aws[0], "b1")
    e = event(aws[0], "bronze/batches/b1/manifest.json", bucket="other")
    assert t.lambda_handler(e, None, s3=aws[0], glue=aws[1])["outcomes"][0]["outcome"] == "INVALID_FILE"
    for junk in (None, {}, {"Records": [{"sqs": {}}]}):
        t.lambda_handler(junk, None, s3=aws[0], glue=aws[1])
    assert aws[1].runs == []


# --- queue while Glue is busy ---
def test_batches_arriving_while_glue_runs_are_queued_and_processed_in_order(aws):
    for batch_id in ("b1", "b2", "b3"):
        upload(aws[0], batch_id)
        send(aws, batch_id)
    assert started(aws) == ["b1"] and status(aws, "b2") == status(aws, "b3") == "PENDING"
    for _ in range(3):
        aws[1].finish()
        tick(aws)
    assert started(aws) == ["b1", "b2", "b3"]
    assert [status(aws, b) for b in ("b1", "b2", "b3")] == ["SUCCEEDED"] * 3


def test_manual_glue_run_does_not_lose_the_batch(aws):
    aws[1].runs.append({"Id": "manual", "JobRunState": "RUNNING", "Arguments": {}})
    upload(aws[0], "b1")
    for _ in range(10):
        send(aws, "b1")
    assert status(aws, "b1") == "PENDING"
    aws[1].finish()
    tick(aws, "aws.events")
    assert status(aws, "b1") == "RUNNING"


# --- failures and retries ---
def test_glue_failure_is_retried_once_then_reported_failed(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    aws[1].finish("FAILED")
    tick(aws)
    assert started(aws) == ["b1", "b1"]
    aws[1].finish("TIMEOUT")
    result = tick(aws)
    assert status(aws, "b1") == "FAILED" and started(aws) == ["b1", "b1"]
    assert {"batch_id": "b1", "status": "FAILED"}.items() <= result["changes"][0].items()
    assert send(aws, "b1") == "DUPLICATE" and len(aws[1].runs) == 2


def test_stopped_run_is_not_retried_and_manual_retry_works(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    aws[1].finish("STOPPED")
    tick(aws)
    assert status(aws, "b1") == "FAILED" and len(aws[1].runs) == 1
    t.lambda_handler({"retry_batch": "b1"}, None, s3=aws[0], glue=aws[1])
    assert status(aws, "b1") == "RUNNING" and len(aws[1].runs) == 2


def test_start_errors_are_raised_and_end_in_an_explicit_failure(aws):
    upload(aws[0], "b1")
    aws[1].errors += ["ThrottlingException", "ThrottlingException"]
    with pytest.raises(ClientError):
        send(aws, "b1")
    assert status(aws, "b1") == "PENDING"
    with pytest.raises(ClientError):
        tick(aws)
    assert status(aws, "b1") == "FAILED" and aws[1].runs == []


@pytest.mark.parametrize("glue_started", [True, False])
def test_crash_during_start_never_duplicates_a_run(aws, monkeypatch, glue_started):
    upload(aws[0], "b1")
    real = aws[1].start_job_run

    def crash(**kwargs):
        if glue_started:
            real(**kwargs)
        raise TimeoutError("connection lost")

    aws[1].start_job_run = crash
    with pytest.raises(TimeoutError):
        send(aws, "b1")
    aws[1].start_job_run = real
    tick(aws)
    assert len(aws[1].runs) == int(glue_started)
    monkeypatch.setattr(bl, "now", lambda: datetime.now(timezone.utc) + timedelta(hours=1))
    tick(aws)
    assert len(aws[1].runs) == 1 and status(aws, "b1") == "RUNNING"


# --- durable idempotency ---
def test_duplicate_events_after_success_do_nothing(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    aws[1].finish()
    tick(aws)
    for name in ("manifest.json", "orders.csv", "customers.csv") * 3:
        assert send(aws, "b1", name) == "DUPLICATE"
    assert started(aws) == ["b1"] and status(aws, "b1") == "SUCCEEDED"


def test_more_than_50_processed_batches_are_still_remembered(aws):
    for i in range(60):
        upload(aws[0], f"b{i}")
        send(aws, f"b{i}")
        aws[1].finish()
    tick(aws)
    assert send(aws, "b0") == "DUPLICATE"
    assert len(aws[1].runs) == 60


def test_concurrent_ledger_writes_are_retried(aws):
    upload(aws[0], "b1")
    send(aws, "b1")
    upload(aws[0], "b2")
    aws[0].conflicts = 3
    assert send(aws, "b2") == "PENDING"
    assert status(aws, "b1") == "RUNNING" and status(aws, "b2") == "PENDING"


def test_scheduled_sweep_recovers_a_batch_whose_events_were_lost(aws, monkeypatch):
    upload(aws[0], "b1")
    monkeypatch.setattr(bl, "now", lambda: T0 + timedelta(minutes=30))
    tick(aws, "aws.events")
    assert started(aws) == ["b1"]


def test_sweep_ignores_old_batches_if_the_ledger_is_lost(aws, monkeypatch):
    upload(aws[0], "b1")
    monkeypatch.setattr(bl, "now", lambda: T0 + timedelta(days=3))
    tick(aws, "aws.events")
    assert aws[1].runs == []


def test_no_job_name_means_validate_only(aws, monkeypatch):
    monkeypatch.delenv("GLUE_JOB_NAME")
    upload(aws[0], "b1")
    assert send(aws, "b1") == "GLUE_DISABLED"
    assert bl.LEDGER_KEY not in aws[0].objects and aws[1].runs == []


# --- permissions ---
def test_s3_permissions_are_restricted():
    arn = f"arn:aws:s3:::{BUCKET}"
    assert allowed("s3:ListBucket", arn, "bronze/batches/b1/")
    for prefix in (None, "", "silver/", "gold/", "scripts/", "pipeline-state/"):
        assert not allowed("s3:ListBucket", arn, prefix), prefix
    assert allowed("s3:GetObject", f"{arn}/bronze/batches/b1/orders.csv")
    for key in ("silver/x", "gold/x", "scripts/x", "athena-results/x", "pipeline-state/other.json"):
        assert not allowed("s3:GetObject", f"{arn}/{key}") and not allowed("s3:PutObject", f"{arn}/{key}")
    assert not allowed("s3:PutObject", f"{arn}/bronze/batches/b1/orders.csv")


# --- manifest helper and real API shapes ---
def test_make_manifest_is_accepted_by_the_lambda(aws, tmp_path):
    for name in NAMES:
        (tmp_path / f"{name}.csv").write_bytes(content(name, "h"))
    path = make_manifest.write_manifest(tmp_path, "b1")
    for name in (*[f"{n}.csv" for n in NAMES], "manifest.json"):
        aws[0].put(f"bronze/batches/b1/{name}", (tmp_path / name).read_bytes())
    assert path == tmp_path / "manifest.json" and send(aws, "b1") == "PENDING"
    with pytest.raises(ValueError, match="batch_id"):
        make_manifest.write_manifest(tmp_path, "../x")


def test_request_shapes_match_the_real_apis():
    keys = dict(region_name="ap-south-1", aws_access_key_id="testing", aws_secret_access_key="testing")
    s3, glue = boto3.client("s3", **keys), boto3.client("glue", **keys)
    with Stubber(s3) as s3stub, Stubber(glue) as gluestub:
        s3stub.add_response("put_object", {}, {"Bucket": BUCKET, "Key": bl.LEDGER_KEY, "Body": ANY, "IfMatch": "e"})
        s3stub.add_response("put_object", {}, {"Bucket": BUCKET, "Key": bl.LEDGER_KEY, "Body": ANY, "IfNoneMatch": "*"})
        assert bl.Ledger(s3, BUCKET).save({}, "e") and bl.Ledger(s3, BUCKET).save({}, None)
        name = "ecommerce-medallion-etl"
        gluestub.add_response("start_job_run", {"JobRunId": "jr"}, {"JobName": name, "Arguments": {"--batch_id": "b"}})
        gluestub.add_response("get_job_run", {"JobRun": {}}, {"JobName": name, "RunId": "jr"})
        gluestub.add_response("get_job_runs", {"JobRuns": []}, {"JobName": name})
        glue.start_job_run(JobName=name, Arguments={"--batch_id": "b"})
        glue.get_job_run(JobName=name, RunId="jr")
        assert bl.find_run(glue, name, "token") is None
