"""Unit tests for aws/lambda_bronze_validator.py.

S3 is faked with botocore's Stubber: each test queues the exact S3 responses the
handler should request, in order. No network calls, no real credentials.
"""

from __future__ import annotations

import io
import json
from pathlib import Path

import boto3
import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber

from aws import lambda_bronze_validator as v

BUCKET = v.EXPECTED_BUCKET
ORDERS_HEADER = v.EXPECTED_HEADERS["orders"]
ORDERS_ROW = "O1,C1,2026-01-01,P1,1,9.99"
VALID_ORDERS = (ORDERS_HEADER + "\n" + ORDERS_ROW + "\n").encode()


@pytest.fixture
def s3():
    # Dummy keys only so botocore can build the client; Stubber answers every call.
    client = boto3.client(
        "s3", region_name="ap-south-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )
    with Stubber(client) as stub:
        client.stub = stub
        yield client
        stub.assert_no_pending_responses()


def make_event(key, size=100, bucket=BUCKET):
    return {"Records": [{"eventName": "ObjectCreated:Put",
                         "s3": {"bucket": {"name": bucket},
                                "object": {"key": key, "size": size, "eTag": "e", "sequencer": "0"}}}]}


def stub_get(s3, key, data: bytes):
    s3.stub.add_response(
        "get_object",
        {"Body": StreamingBody(io.BytesIO(data), len(data))},
        {"Bucket": BUCKET, "Key": key, "Range": "bytes=0-4095"},
    )


def stub_batch(s3, missing=()):
    for name in ("customers", "inventory", "orders"):
        key = f"bronze/{name}.csv"
        if name in missing:
            s3.stub.add_client_error("head_object", "404", expected_params={"Bucket": BUCKET, "Key": key})
        else:
            s3.stub.add_response("head_object", {}, {"Bucket": BUCKET, "Key": key})


def validate(s3, key, size=100, bucket=BUCKET):
    return v.validate_record(make_event(key, size, bucket)["Records"][0], s3=s3)


def test_valid_file_and_complete_batch(s3):
    stub_get(s3, "bronze/orders.csv", (ORDERS_HEADER + "\nO1,C1,2026-01-01,P1,1,9.99\n").encode())
    stub_batch(s3)
    summary = v.lambda_handler(make_event("bronze/orders.csv"), None, s3=s3)
    assert summary == {"records": 1, "valid": 1, "rejected": 0, "batch_complete": True}


def test_batch_waiting_lists_missing_files(s3):
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    stub_batch(s3, missing=("customers", "inventory"))
    r = validate(s3, "bronze/orders.csv")
    assert r["status"] == "VALID"
    assert r["batch"] == "BATCH_WAITING"
    assert r["batch_missing"] == ["customers", "inventory"]


@pytest.mark.parametrize("header_bytes", [
    b"\xef\xbb\xbf" + ORDERS_HEADER.encode() + b"\r\n" + ORDERS_ROW.encode() + b"\r\n",  # BOM + CRLF
    ORDERS_HEADER.encode() + b"  \n" + ORDERS_ROW.encode() + b"\n\n",  # trailing spaces, blank line
])
def test_bom_and_crlf_headers_accepted(s3, header_bytes):
    stub_get(s3, "bronze/orders.csv", header_bytes)
    stub_batch(s3)
    assert validate(s3, "bronze/orders.csv")["status"] == "VALID"


@pytest.mark.parametrize("raw_key", [
    "bronze/Orders.csv",          # upper case
    "bronze/orders.CSV",          # upper-case extension
    "bronze/2026/orders.csv",     # sub-folder
    "silver/orders.csv",          # wrong prefix
    "bronze/orders+final.csv",    # '+' decodes to a space
    "bronze/../bronze/orders.csv",
])
def test_invalid_keys_rejected_without_reading(s3, raw_key):
    r = validate(s3, raw_key)  # no stubbed S3 calls: any read would fail the test
    assert r["status"] == "REJECTED" and r["errors"] == ["invalid_key"]


@pytest.mark.parametrize("raw_key", ["bronze/orders.json", "bronze/orders.xlsx", "bronze/orders", "bronze/notes.txt"])
def test_unsupported_file_types_rejected(s3, raw_key):
    r = validate(s3, raw_key)
    assert r["errors"] == ["unsupported_file_type"]
    assert r["messages"] == [v.ERROR_MESSAGES["unsupported_file_type"]]


def test_url_encoded_valid_key_is_decoded(s3):
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    stub_batch(s3)
    r = validate(s3, "bronze%2Forders.csv")
    assert r["key"] == "bronze/orders.csv" and r["status"] == "VALID"


def test_unexpected_bucket_rejected(s3):
    r = validate(s3, "bronze/orders.csv", bucket="someone-elses-bucket")
    assert r["errors"] == ["unexpected_bucket"]


@pytest.mark.parametrize("size,error", [(0, "empty_file"), (v.MAX_BYTES + 1, "file_too_large")])
def test_size_limits(s3, size, error):
    assert validate(s3, "bronze/orders.csv", size=size)["errors"] == [error]


def test_header_mismatch_reports_found_header(s3):
    stub_get(s3, "bronze/orders.csv", v.EXPECTED_HEADERS["customers"].encode() + b"\n")  # swapped file
    r = validate(s3, "bronze/orders.csv")
    assert r["errors"] == ["header_mismatch"]
    assert r["found_header"] == v.EXPECTED_HEADERS["customers"]
    assert "batch" not in r  # batch check only runs for valid files


def test_non_utf8_rejected(s3):
    stub_get(s3, "bronze/orders.csv", "order_id,café".encode("utf-16"))
    assert validate(s3, "bronze/orders.csv")["errors"] == ["not_utf8"]


def test_multibyte_char_cut_at_4kb_boundary_is_not_flagged(s3):
    # Header + full rows, then a cut-off last line where a 2-byte 'é' straddles byte 4096.
    prefix = (ORDERS_HEADER + "\n").encode()
    row = (ORDERS_ROW + "\n").encode()
    body = prefix + row * ((4095 - len(prefix)) // len(row) - 1)
    data = body + b"x" * (4095 - len(body)) + "é".encode()[:1]
    stub_get(s3, "bronze/orders.csv", data)
    stub_batch(s3)
    assert validate(s3, "bronze/orders.csv", size=10_000)["status"] == "VALID"


def test_header_only_file_has_no_data_rows(s3):
    stub_get(s3, "bronze/orders.csv", (ORDERS_HEADER + "\n").encode())
    r = validate(s3, "bronze/orders.csv")
    assert r["errors"] == ["no_data_rows"]
    assert r["messages"] == ["File has a header but no data rows."]


@pytest.mark.parametrize("body,bad_lines", [
    (ORDERS_ROW + "\nO2,C2,2026-01-02,P2,1\n", [3]),                # short row
    ("O2,C2,2026-01-02,P2,1,9.99,EXTRA\n" + ORDERS_ROW + "\n", [2]),  # long row
])
def test_wrong_field_count_is_malformed(s3, body, bad_lines):
    stub_get(s3, "bronze/orders.csv", (ORDERS_HEADER + "\n" + body).encode())
    r = validate(s3, "bronze/orders.csv")
    assert r["errors"] == ["malformed_csv"]
    assert r["bad_lines"] == bad_lines and r["expected_fields"] == 6


def test_unclosed_quote_is_malformed(s3):
    stub_get(s3, "bronze/orders.csv", (ORDERS_HEADER + '\nO1,"C1,2026-01-01,P1,1,9.99\n').encode())
    r = validate(s3, "bronze/orders.csv")
    assert r["errors"] == ["malformed_csv"] and "csv_error" in r


def test_missing_column_is_named(s3):
    stub_get(s3, "bronze/orders.csv", b"order_id,customer_id,order_date,product_id,qty\nO1,C1,2026-01-01,P1,1\n")
    r = validate(s3, "bronze/orders.csv")
    assert r["errors"] == ["header_mismatch"]
    assert r["missing_columns"] == ["quantity", "unit_price"]
    assert r["unexpected_columns"] == ["qty"]


def test_object_deleted_before_check(s3):
    s3.stub.add_client_error("get_object", "NoSuchKey")
    assert validate(s3, "bronze/orders.csv")["errors"] == ["object_missing"]


def test_access_denied_is_raised_for_lambda_retry(s3):
    s3.stub.add_client_error("get_object", "AccessDenied", http_status_code=403)
    with pytest.raises(v.ClientError):
        validate(s3, "bronze/orders.csv")


def test_rejected_file_logged_as_error_json_and_event_not_logged(s3, caplog):
    caplog.set_level("INFO")
    summary = v.lambda_handler(make_event("bronze/bad name.csv"), None, s3=s3)
    assert summary == {"records": 1, "valid": 0, "rejected": 1, "batch_complete": False}
    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1 and '"status": "REJECTED"' in errors[0].getMessage()
    assert "Records" not in caplog.text  # raw event (with uploader IP) never logged


def test_empty_and_non_s3_events_do_not_crash(s3):
    assert v.lambda_handler({}, None, s3=s3)["records"] == 0
    assert v.lambda_handler({"Records": [{"eventSource": "aws:sqs"}]}, None, s3=s3)["valid"] == 0


# ---------------------------------------------------------------------------
# Sample files on disk (tests/fixtures/lambda_bronze) and the sample S3 event.
# Each file is "uploaded" as bronze/<dataset>.csv through the fake S3.
# ---------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "lambda_bronze"


def validate_file(s3, path: Path, dataset: str, batch_ok: bool = True):
    key = f"bronze/{dataset}.csv"
    data = path.read_bytes()
    if data:  # the empty file is rejected on size alone, before any read
        stub_get(s3, key, data[: v.HEADER_READ_BYTES])
        if batch_ok:
            stub_batch(s3)
    return validate(s3, key, size=len(data))


@pytest.mark.parametrize("filename,dataset", [
    ("customers.csv", "customers"),
    ("inventory.csv", "inventory"),
    ("orders.csv", "orders"),
    ("orders_bom_crlf.csv", "orders"),
])
def test_valid_sample_files(s3, filename, dataset):
    r = validate_file(s3, FIXTURES / "valid" / filename, dataset)
    assert r["status"] == "VALID", r["errors"]


@pytest.mark.parametrize("filename,error", [
    ("orders_missing_column.csv", "header_mismatch"),
    ("orders_swapped_customers.csv", "header_mismatch"),
    ("orders_no_header.csv", "header_mismatch"),
    ("orders_utf16.csv", "not_utf8"),
    ("orders_excel_renamed.csv", "not_utf8"),
    ("orders_empty.csv", "empty_file"),
    ("orders_header_only.csv", "no_data_rows"),
    ("orders_wrong_field_count.csv", "malformed_csv"),
    ("orders_unclosed_quote.csv", "malformed_csv"),
])
def test_invalid_sample_files(s3, filename, error):
    r = validate_file(s3, FIXTURES / "invalid" / filename, "orders", batch_ok=False)
    assert r["status"] == "REJECTED" and r["errors"] == [error]


def test_documented_sample_event(s3):
    event = json.loads((ROOT / "aws" / "sample_events" / "s3_put_bronze_orders.json").read_text())
    stub_get(s3, "bronze/orders.csv", (FIXTURES / "valid" / "orders.csv").read_bytes())
    stub_batch(s3, missing=("customers",))
    summary = v.lambda_handler(event, None, s3=s3)
    assert summary == {"records": 1, "valid": 1, "rejected": 0, "batch_complete": False}


@pytest.mark.parametrize("dataset", ["customers", "inventory", "orders"])
def test_real_phase1_bronze_files_pass(s3, dataset):
    """The generator's real output (data/raw, git-ignored) must satisfy the validator."""
    path = ROOT / "data" / "raw" / f"{dataset}.csv"
    if not path.exists():
        s3.stub.deactivate()  # nothing queued; keep the fixture's teardown check happy
        pytest.skip("data/raw not generated on this machine")
    assert validate_file(s3, path, dataset)["status"] == "VALID"


# ---------------------------------------------------------------------------
# Invalid S3 event structures: must be REJECTED / IGNORED, never crash
# (a crash makes Lambda retry an event that can never succeed).
# ---------------------------------------------------------------------------
def s3_record(bucket=BUCKET, key="bronze/orders.csv", size=100):
    return {"eventName": "ObjectCreated:Put",
            "s3": {"bucket": {"name": bucket}, "object": {"key": key, "size": size}}}


@pytest.mark.parametrize("record", [
    {"s3": {}},                                                          # no bucket / object
    {"s3": {"bucket": {"name": BUCKET}}},                                # no object
    {"s3": {"object": {"key": "bronze/orders.csv", "size": 1}}},         # no bucket
    {"s3": {"bucket": {"name": BUCKET}, "object": {"size": 1}}},         # no key
    s3_record(size="abc"),                                               # non-numeric size
    s3_record(size=-5),                                                  # negative size
    s3_record(key=5),                                                    # key not a string
    s3_record(key=""),                                                   # empty key
    s3_record(bucket=None),                                              # bucket not a string
    {"s3": "not-a-dict"},
])
def test_malformed_s3_record_rejected_as_invalid_event(s3, record):
    # Give every record a valid eventName so the *structure* checks are what reject it.
    record = {"eventName": "ObjectCreated:Put", **record}
    r = v.validate_record(record, s3=s3)  # no S3 calls stubbed: none may happen
    assert "eventName" not in r["detail"]
    assert r["status"] == "REJECTED" and r["errors"] == ["invalid_event"]
    assert r["messages"] == [v.ERROR_MESSAGES["invalid_event"]] and r["detail"]


@pytest.mark.parametrize("event,records", [
    (None, 0),
    ([], 0),
    ("text", 0),
    ({"Records": None}, 0),
    ({"Records": {"s3": {}}}, 0),          # Records not a list
    ({"Records": ["s3-looking-string"]}, 1),
    ({"Records": [{"eventSource": "aws:sqs"}]}, 1),
])
def test_invalid_event_shapes_do_not_crash(s3, event, records):
    summary = v.lambda_handler(event, None, s3=s3)
    assert summary == {"records": records, "valid": 0, "rejected": 0, "batch_complete": False}


def test_wrong_bucket_and_wrong_key_both_reported(s3):
    r = validate(s3, "bronze/sales.csv", bucket="other-bucket")
    assert r["errors"] == ["unexpected_bucket", "invalid_key"]
    assert len(r["messages"]) == 2


@pytest.mark.parametrize("dataset,bad_header,missing", [
    ("customers", "customer_id,signup_date", ["country"]),
    ("inventory", "product_id,product_name,category,stock,reorder_threshold", ["current_stock"]),
])
def test_wrong_headers_for_customers_and_inventory(s3, dataset, bad_header, missing):
    key = f"bronze/{dataset}.csv"
    stub_get(s3, key, (bad_header + "\nX,Y\n").encode())
    r = validate(s3, key)
    assert r["errors"] == ["header_mismatch"] and r["missing_columns"] == missing


# ---------------------------------------------------------------------------
# Logging: one parseable JSON line per file, at the right level.
# ---------------------------------------------------------------------------
def json_logs(caplog, level):
    return [json.loads(r.getMessage()) for r in caplog.records if r.levelname == level]


def test_logging_levels_and_json_structure(s3, caplog):
    caplog.set_level("INFO")
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    stub_batch(s3)
    event = {"Records": [make_event("bronze/orders.csv")["Records"][0],
                         s3_record(key="bronze/orders.json"),
                         {"s3": {}},
                         {"eventSource": "aws:sqs"}]}
    summary = v.lambda_handler(event, None, s3=s3)
    assert summary == {"records": 4, "valid": 1, "rejected": 2, "batch_complete": True}

    info = json_logs(caplog, "INFO")
    assert info[0]["status"] == "VALID" and info[0]["batch"] == "BATCH_COMPLETE"
    assert info[-1] == {"summary": summary}
    errors = json_logs(caplog, "ERROR")
    assert [e["errors"] for e in errors] == [["unsupported_file_type"], ["invalid_event"]]
    assert json_logs(caplog, "WARNING") == [{"status": "IGNORED", "reason": "not_an_s3_record"}]


# ---------------------------------------------------------------------------
# Duplicate / repeated deliveries: S3 may deliver the same event more than once.
# The validator only reads, so a repeat is harmless and gives the same answer;
# the sequencer in each log line lets you spot the duplicate.
# ---------------------------------------------------------------------------
def test_duplicate_records_in_one_event_are_harmless(s3, caplog):
    caplog.set_level("INFO")
    for _ in range(2):
        stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
        stub_batch(s3)
    record = make_event("bronze/orders.csv")["Records"][0]
    summary = v.lambda_handler({"Records": [record, record]}, None, s3=s3)
    assert summary == {"records": 2, "valid": 2, "rejected": 0, "batch_complete": True}
    results = [r for r in json_logs(caplog, "INFO") if "status" in r]
    assert results[0] == results[1] and results[0]["sequencer"] == "0"
    # Stubber only had get_object/head_object queued: no write/delete call was made.


def test_repeated_invocation_gives_same_result(s3):
    outputs = []
    for _ in range(2):
        stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
        stub_batch(s3, missing=("inventory",))
        outputs.append(validate(s3, "bronze/orders.csv"))
    assert outputs[0] == outputs[1] and outputs[0]["batch"] == "BATCH_WAITING"


def test_access_denied_during_batch_check_is_raised(s3):
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    s3.stub.add_client_error("head_object", "AccessDenied", http_status_code=403)
    with pytest.raises(v.ClientError):
        validate(s3, "bronze/orders.csv")


# ---------------------------------------------------------------------------
# Codex QA defect 1: eventName must be an S3 ObjectCreated event.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("event_name", [
    "ObjectCreated:Put", "ObjectCreated:Post", "ObjectCreated:Copy", "ObjectCreated:CompleteMultipartUpload",
])
def test_object_created_event_names_accepted(s3, event_name):
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    stub_batch(s3)
    record = s3_record()
    record["eventName"] = event_name
    r = v.validate_record(record, s3=s3)
    assert r["status"] == "VALID" and r["event"] == event_name


@pytest.mark.parametrize("event_name", [
    "MISSING", None, "", "ObjectRemoved:Delete", "ObjectRestore:Completed", "ObjectCreated:",
    "objectcreated:put", "s3:ObjectCreated:*", 123, ["ObjectCreated:Put"],
])
def test_missing_or_unexpected_event_name_rejected(s3, event_name):
    record = s3_record()
    if event_name == "MISSING":
        del record["eventName"]
    else:
        record["eventName"] = event_name
    r = v.validate_record(record, s3=s3)  # no S3 calls stubbed: none may happen
    assert r["status"] == "REJECTED" and r["errors"] == ["invalid_event"]
    assert "eventName" in r["detail"]


# ---------------------------------------------------------------------------
# Codex QA defect 2: size must be a non-negative integer, never truncated or coerced.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("size", [1.9, 100.0, -1, -0.5, "100", "abc", True, False, None, [100], {"n": 1}])
def test_invalid_sizes_rejected_without_coercion(s3, size):
    r = v.validate_record(s3_record(size=size), s3=s3)
    assert r["status"] == "REJECTED" and r["errors"] == ["invalid_event"]
    assert "size must be a non-negative integer" in r["detail"]


def test_zero_size_is_still_empty_file_not_invalid_event(s3):
    assert v.validate_record(s3_record(size=0), s3=s3)["errors"] == ["empty_file"]


def test_valid_integer_size_kept_exactly(s3):
    stub_get(s3, "bronze/orders.csv", VALID_ORDERS)
    stub_batch(s3)
    assert v.validate_record(s3_record(size=517320), s3=s3)["size"] == 517320
