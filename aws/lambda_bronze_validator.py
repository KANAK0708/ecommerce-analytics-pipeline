"""
ecommerce-bronze-validator (Phase 3 / TASK-4.1, Option A).

Triggered by S3 ObjectCreated events on bronze/*.csv. For every file it checks:
    bucket -> filename -> size -> UTF-8 encoding -> exact contract header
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


def read_header(s3, bucket: str, key: str, size: int) -> str:
    """Download only the first 4 KB and return the first line.

    Uses an incremental UTF-8 decoder so a multi-byte character cut in half at the
    4 KB boundary is not mistaken for invalid UTF-8. 'utf-8-sig' strips a BOM.
    Raises UnicodeDecodeError if the bytes are not UTF-8.
    """
    body = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{HEADER_READ_BYTES - 1}")["Body"].read()
    whole_file_read = size <= HEADER_READ_BYTES
    text = codecs.getincrementaldecoder("utf-8-sig")().decode(body, final=whole_file_read)
    lines = text.splitlines()  # handles both LF and CRLF
    return lines[0].strip() if lines else ""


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


def validate_record(record: dict, s3=None) -> dict:
    """Validate one S3 event record and return a result dict.

    Raises only on infrastructure errors; validation failures go in result["errors"].
    """
    s3 = s3 or get_s3_client()
    s3_info = record["s3"]
    bucket = s3_info["bucket"]["name"]
    # S3 events URL-encode keys: spaces arrive as '+', specials as '%xx'.
    key = urllib.parse.unquote_plus(s3_info["object"]["key"])
    size = int(s3_info["object"].get("size", 0))
    result = {
        "event": record.get("eventName"),
        "bucket": bucket,
        "key": key,
        "size": size,
        "etag": s3_info["object"].get("eTag"),
        "sequencer": s3_info["object"].get("sequencer"),  # helps spot duplicate deliveries
        "errors": [],
    }

    match = KEY_PATTERN.match(key)
    if bucket != EXPECTED_BUCKET:
        result["errors"].append("unexpected_bucket")
    if not match:
        result["errors"].append("invalid_key")
    if size == 0:
        result["errors"].append("empty_file")
    elif size > MAX_BYTES:
        result["errors"].append("file_too_large")

    # Only read file content once the cheap metadata checks pass.
    if not result["errors"]:
        dataset = match.group(1)
        try:
            header = read_header(s3, bucket, key, size)
            if header != EXPECTED_HEADERS[dataset]:
                result["errors"].append("header_mismatch")
                result["found_header"] = header[:200]
        except UnicodeDecodeError:
            result["errors"].append("not_utf8")
        except ClientError as err:
            if err.response["Error"]["Code"] in NOT_FOUND:
                result["errors"].append("object_missing")
            else:
                raise  # AccessDenied / throttling -> let Lambda retry

    result["status"] = "REJECTED" if result["errors"] else "VALID"
    if result["status"] == "VALID":
        missing = missing_batch_files(s3, bucket)
        result["batch"] = "BATCH_COMPLETE" if not missing else "BATCH_WAITING"
        result["batch_missing"] = missing
    return result


def lambda_handler(event, context, s3=None):
    """Lambda entry point: validate every record, log one JSON line each, return a summary.

    The raw event is deliberately not logged: it contains the uploader's IP and principal ID.
    """
    records = (event or {}).get("Records") or []
    results = []
    for record in records:
        if "s3" not in record:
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
