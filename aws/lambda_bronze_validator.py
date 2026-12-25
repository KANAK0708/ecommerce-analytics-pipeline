"""
ecommerce-bronze-validator (Phase 3 / TASK-4.1, Option A).

Triggered by S3 ObjectCreated events on bronze/*.csv. For every file it checks:
    bucket -> file type -> filename -> size -> UTF-8 encoding -> exact contract header
    -> sampled rows are well-formed CSV with the right number of fields
and then whether the 3-file batch (customers, inventory, orders) is complete.
Each result is logged as ONE JSON line, which CloudWatch Logs stores and lets us search.

Read-only by design: it never writes, moves or deletes S3 objects, so it cannot
damage Bronze data or re-trigger itself (see docs/decisions.md section 2).

Error policy:
- A bad file is a *validation result* (status REJECTED), not an exception, so Lambda
  does not retry it.
- Infrastructure problems (AccessDenied, throttling) are re-raised so Lambda's
  built-in retry can try again.
"""

from __future__ import annotations

import codecs
import csv
import io
import json
import logging
import os
import re
import urllib.parse

from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Configuration. Env vars allow overriding in AWS without code changes.
EXPECTED_BUCKET = os.environ.get("EXPECTED_BUCKET", "kanak-ecommerce-analytics-2026-693121")
MAX_BYTES = int(os.environ.get("MAX_BYTES", str(50 * 1024 * 1024)))
HEADER_READ_BYTES = 4096

# Only the three contract files, lower-case, directly under bronze/ (no sub-folders, no "..").
KEY_PATTERN = re.compile(r"^bronze/(customers|inventory|orders)\.csv$")

# Exact headers from coordination/API_AND_DATA_CONTRACTS.md.
EXPECTED_HEADERS = {
    "customers": "customer_id,signup_date,country",
    "inventory": "product_id,product_name,category,current_stock,reorder_threshold",
    "orders": "order_id,customer_id,order_date,product_id,quantity,unit_price",
}

# Plain-English explanation for every error code (returned and logged with the codes).
ERROR_MESSAGES = {
    "unexpected_bucket": "Event came from a bucket this function is not configured for.",
    "unsupported_file_type": "Only .csv files are accepted in bronze/.",
    "invalid_key": "File name must be bronze/customers.csv, bronze/inventory.csv or bronze/orders.csv.",
    "empty_file": "File is empty (0 bytes).",
    "file_too_large": "File is larger than the configured MAX_BYTES limit.",
    "not_utf8": "File is not UTF-8 text (for example UTF-16, or a binary file such as .xlsx renamed to .csv).",
    "header_mismatch": "Header line does not match the data contract for this file.",
    "no_data_rows": "File has a header but no data rows.",
    "malformed_csv": "File is not well-formed CSV (wrong number of fields or an unclosed quote).",
    "object_missing": "File no longer exists in S3 (deleted or replaced before it was checked).",
    "invalid_event": ("S3 event record is not a valid ObjectCreated event (eventName, bucket name, "
                      "object key or non-negative integer size is missing or wrong)."),
}
MAX_REPORTED_BAD_LINES = 5

# S3 sends e.g. ObjectCreated:Put / :Post / :Copy / :CompleteMultipartUpload.
EVENT_NAME_PATTERN = re.compile(r"^ObjectCreated:[A-Za-z]+$")

# Error codes S3 uses for "object does not exist" (GetObject vs HeadObject differ).
NOT_FOUND = {"NoSuchKey", "404", "NotFound"}

_s3_client = None


def get_s3_client():
    """Create the boto3 S3 client on first use (keeps imports side-effect free for tests)."""
    global _s3_client
    if _s3_client is None:
        import boto3

        _s3_client = boto3.client("s3")
    return _s3_client


def read_sample(s3, bucket: str, key: str, size: int) -> tuple[str, bool]:
    """Download only the first 4 KB and return (decoded text, whole_file_read).

    Uses an incremental UTF-8 decoder so a multi-byte character cut in half at the
    4 KB boundary is not mistaken for invalid UTF-8. 'utf-8-sig' strips a BOM.
    Raises UnicodeDecodeError if the bytes are not UTF-8.
    """
    body = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{HEADER_READ_BYTES - 1}")["Body"].read()
    whole_file_read = size <= HEADER_READ_BYTES
    text = codecs.getincrementaldecoder("utf-8-sig")().decode(body, final=whole_file_read)
    return text, whole_file_read


def check_csv_sample(text: str, dataset: str, whole_file_read: bool) -> tuple[list[str], dict]:
    """Check the header and the sampled data rows of one Bronze file.

    Returns (error codes, extra details for the log). Only the sample is checked;
    full row-level cleaning is Silver's job (Phase 2).
    """
    if not whole_file_read:
        # The last line of a partial read is probably cut off: only check complete lines.
        text = text[: text.rfind("\n") + 1]
    expected = EXPECTED_HEADERS[dataset].split(",")

    try:
        rows = list(csv.reader(io.StringIO(text), strict=True))  # strict: unclosed quote -> csv.Error
    except csv.Error as err:
        return ["malformed_csv"], {"csv_error": str(err)}

    header = rows[0] if rows else []
    if ",".join(header).strip() != EXPECTED_HEADERS[dataset]:
        found = [c.strip() for c in header]
        return ["header_mismatch"], {
            "found_header": ",".join(header)[:200],
            "missing_columns": [c for c in expected if c not in found],
            "unexpected_columns": [c for c in found if c not in expected][:20],
        }

    # (physical line number, row); blank lines are ignored, as Spark does.
    data = [(n, r) for n, r in enumerate(rows[1:], start=2) if r]
    if not data:
        return ["no_data_rows"], {}
    bad_lines = [n for n, r in data if len(r) != len(expected)]
    if bad_lines:
        return ["malformed_csv"], {
            "expected_fields": len(expected),
            "bad_lines": bad_lines[:MAX_REPORTED_BAD_LINES],
        }
    return [], {"sampled_rows": len(data)}


def missing_batch_files(s3, bucket: str) -> list[str]:
    """Return which of the 3 contract files are not in bronze/ yet (HeadObject = metadata only)."""
    missing = []
    for name in EXPECTED_HEADERS:
        try:
            s3.head_object(Bucket=bucket, Key=f"bronze/{name}.csv")
        except ClientError as err:
            if err.response["Error"]["Code"] in NOT_FOUND:
                missing.append(name)
            else:
                raise
    return missing


def parse_record(record: dict) -> dict:
    """Pull bucket, decoded key, size, eTag and sequencer out of one S3 event record.

    Raises ValueError if the record does not have the S3 ObjectCreated shape.
    """
    event_name = record.get("eventName")
    if not isinstance(event_name, str) or not EVENT_NAME_PATTERN.match(event_name):
        raise ValueError(f"malformed S3 record: eventName must be ObjectCreated:*, got {event_name!r:.80}")
    try:
        s3_info = record["s3"]
        obj = s3_info["object"]
        bucket = s3_info["bucket"]["name"]
        raw_key = obj["key"]
        size = obj.get("size", 0)
    except (KeyError, TypeError, AttributeError) as err:
        raise ValueError(f"malformed S3 record: {type(err).__name__}: {err}") from err
    if not isinstance(bucket, str) or not isinstance(raw_key, str) or not bucket or not raw_key:
        raise ValueError("malformed S3 record: bucket name and object key must be non-empty strings")
    # Exact int only: no truncating 1.9 -> 1, no "100" strings; bool is a subclass of int, so exclude it.
    if type(size) is not int or size < 0:
        raise ValueError(f"malformed S3 record: size must be a non-negative integer, got {size!r:.80}")
    return {
        "event": event_name,
        "bucket": bucket,
        # S3 events URL-encode keys: spaces arrive as '+', specials as '%xx'.
        "key": urllib.parse.unquote_plus(raw_key),
        "size": size,
        "etag": obj.get("eTag"),
        "sequencer": obj.get("sequencer"),  # helps spot duplicate deliveries
        "errors": [],
    }


def validate_record(record: dict, s3=None) -> dict:
    """Validate one S3 event record and return a result dict.

    Raises only on infrastructure errors; validation failures (including a malformed
    record) go in result["errors"], so Lambda does not retry them.
    """
    try:
        result = parse_record(record)
    except ValueError as err:
        return {"event": None, "errors": ["invalid_event"], "detail": str(err)[:200],
                "status": "REJECTED", "messages": [ERROR_MESSAGES["invalid_event"]]}
    bucket, key, size = result["bucket"], result["key"], result["size"]
    s3 = s3 or get_s3_client()

    match = KEY_PATTERN.match(key)
    if bucket != EXPECTED_BUCKET:
        result["errors"].append("unexpected_bucket")
    if not key.lower().endswith(".csv"):
        result["errors"].append("unsupported_file_type")
    elif not match:
        result["errors"].append("invalid_key")
    if size == 0:
        result["errors"].append("empty_file")
    elif size > MAX_BYTES:
        result["errors"].append("file_too_large")

    # Only read file content once the cheap metadata checks pass.
    if not result["errors"]:
        dataset = match.group(1)
        try:
            text, whole_file_read = read_sample(s3, bucket, key, size)
            errors, details = check_csv_sample(text, dataset, whole_file_read)
            result["errors"].extend(errors)
            result.update(details)
        except UnicodeDecodeError:
            result["errors"].append("not_utf8")
        except ClientError as err:
            if err.response["Error"]["Code"] in NOT_FOUND:
                result["errors"].append("object_missing")
            else:
                raise  # AccessDenied / throttling -> let Lambda retry

    result["status"] = "REJECTED" if result["errors"] else "VALID"
    result["messages"] = [ERROR_MESSAGES[e] for e in result["errors"]]
    if result["status"] == "VALID":
        missing = missing_batch_files(s3, bucket)
        result["batch"] = "BATCH_COMPLETE" if not missing else "BATCH_WAITING"
        result["batch_missing"] = missing
    return result


def lambda_handler(event, context, s3=None):
    """Lambda entry point: validate every record, log one JSON line each, return a summary.

    The raw event is deliberately not logged: it contains the uploader's IP and principal ID.
    """
    records = event.get("Records") if isinstance(event, dict) else None
    if not isinstance(records, list):
        logger.warning(json.dumps({"status": "IGNORED", "reason": "no_records_list"}))
        records = []
    results = []
    for record in records:
        if not isinstance(record, dict) or "s3" not in record:
            logger.warning(json.dumps({"status": "IGNORED", "reason": "not_an_s3_record"}))
            continue
        result = validate_record(record, s3=s3)
        log = logger.error if result["status"] == "REJECTED" else logger.info
        log(json.dumps(result))
        results.append(result)

    summary = {
        "records": len(records),
        "valid": sum(r["status"] == "VALID" for r in results),
        "rejected": sum(r["status"] == "REJECTED" for r in results),
        "batch_complete": any(r.get("batch") == "BATCH_COMPLETE" for r in results),
    }
    logger.info(json.dumps({"summary": summary}))
    return summary
