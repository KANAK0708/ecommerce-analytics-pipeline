"""
ecommerce-bronze-validator, Phase 4: validate Bronze batches and queue them for Glue.

Handler: aws.lambda_pipeline_trigger.lambda_handler

A batch is one folder
---------------------
    bronze/batches/<batch_id>/customers.csv
    bronze/batches/<batch_id>/inventory.csv
    bronze/batches/<batch_id>/orders.csv
    bronze/batches/<batch_id>/manifest.json   (made by aws/make_manifest.py)

The manifest names the batch and holds the SHA-256 of each file. A batch is
complete only when all four objects exist in the same folder, the three hashes
match the manifest, and each file passes the Phase 3 validator's content rules.
Files from two folders are never combined, and Glue checks the hashes again.

Three kinds of invocation
-------------------------
* S3 upload            check that batch, record it, start Glue if it is free
* Glue state change    record the result, start the next queued batch
* EventBridge schedule the same, plus pick up recent batches whose events were lost
{"retry_batch": id} reruns a FAILED batch by hand.

Glue is only used when the GLUE_JOB_NAME environment variable is set.
Infrastructure errors are raised so Lambda retries; bad files are results, not errors.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from datetime import timedelta

from botocore.exceptions import ClientError

from aws import batch_ledger
from aws import lambda_bronze_validator as validator

logger = logging.getLogger()
logger.setLevel(logging.INFO)

MANIFEST = "manifest.json"
DATA_FILES = tuple(f"{name}.csv" for name in validator.EXPECTED_HEADERS)
BATCH_ID = r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}"
BATCH_KEY = re.compile(rf"^bronze/batches/({BATCH_ID})/(customers\.csv|inventory\.csv|orders\.csv|manifest\.json)$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")
MAX_MANIFEST_BYTES = 4096
RECOVERY_WINDOW = timedelta(hours=24)


def check_file(s3, bucket: str, key: str, dataset: str, size: int) -> list[str]:
    """The Phase 3 content rules (size, UTF-8, header, rows) for a file at any key."""
    if size == 0:
        return ["empty_file"]
    if size > validator.MAX_BYTES:
        return ["file_too_large"]
    try:
        text, whole = validator.read_sample(s3, bucket, key, size)
    except UnicodeDecodeError:
        return ["not_utf8"]
    return validator.check_csv_sample(text, dataset, whole)[0]


def file_sha256(s3, bucket: str, key: str) -> str:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    digest = hashlib.sha256()
    for chunk in iter(lambda: body.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def list_objects(s3, bucket: str, prefix: str) -> list[dict]:
    request, objects = {"Bucket": bucket, "Prefix": prefix}, []
    while True:
        page = s3.list_objects_v2(**request)
        objects += page.get("Contents", [])
        if not page.get("IsTruncated"):
            return objects
        request["ContinuationToken"] = page["NextContinuationToken"]


def read_manifest(s3, bucket: str, batch_id: str, size: int) -> dict[str, str]:
    """Return {file name: sha256}. Raises ValueError if the manifest is not usable."""
    if not 0 < size <= MAX_MANIFEST_BYTES:
        raise ValueError("manifest is empty or too large")
    data = json.loads(s3.get_object(Bucket=bucket, Key=f"bronze/batches/{batch_id}/{MANIFEST}")["Body"].read())
    if not isinstance(data, dict) or data.get("batch_id") != batch_id:
        raise ValueError("manifest batch_id must equal its folder name")
    files = data.get("files")
    if not isinstance(files, dict) or sorted(files) != sorted(DATA_FILES):
        raise ValueError(f"manifest must list exactly {', '.join(DATA_FILES)}")
    if not all(isinstance(h, str) and SHA256.match(h) for h in files.values()):
        raise ValueError("manifest hashes must be 64 hex characters")
    return files


def inspect_batch(s3, bucket: str, batch_id: str) -> dict:
    """Look at one batch folder: state is WAITING, REJECTED or PENDING (ready)."""
    prefix = f"bronze/batches/{batch_id}/"
    found = {o["Key"][len(prefix):]: o for o in list_objects(s3, bucket, prefix)}
    missing = [name for name in (*DATA_FILES, MANIFEST) if name not in found]
    if missing:
        return {"state": "WAITING", "missing": missing}
    try:
        files = read_manifest(s3, bucket, batch_id, found[MANIFEST]["Size"])
    except ValueError as err:  # includes bad JSON and bad UTF-8
        return {"state": "REJECTED", "files": {}, "error": {MANIFEST: [str(err)[:200]]},
                "submitted_at": found[MANIFEST]["LastModified"].isoformat()}
    problems = {}
    for name, expected in files.items():
        errors = check_file(s3, bucket, prefix + name, name[:-4], found[name]["Size"])
        if not errors and file_sha256(s3, bucket, prefix + name) != expected:
            errors = ["does_not_match_manifest"]
        if errors:
            problems[name] = errors
    return {"state": "REJECTED" if problems else "PENDING", "files": files, "error": problems,
            "submitted_at": found[MANIFEST]["LastModified"].isoformat()}


def submit(s3, ledger, bucket: str, batch_id: str) -> dict:
    """Record one batch in the ledger (once), ready for dispatch."""
    found = inspect_batch(s3, bucket, batch_id)
    if found["state"] == "WAITING":
        return {"outcome": "WAITING_FOR_FILES", "batch_id": batch_id, "missing": found["missing"]}

    def record(batches):
        current = batches.get(batch_id)
        if current and current["status"] != "REJECTED":
            reused = found["files"] and current["files"] != found["files"]
            return False, ("BATCH_ID_REUSED" if reused else "DUPLICATE")
        batches[batch_id] = {"status": found["state"], "files": found["files"], "attempts": 0,
                             "submitted_at": found["submitted_at"], "error": found["error"] or None}
        return True, found["state"]

    outcome = {"outcome": ledger.update(record), "batch_id": batch_id}
    if found["error"]:
        outcome["rejected_files"] = found["error"]
    return outcome


def handle_upload(s3, record: dict, glue_enabled: bool) -> tuple[dict, str | None]:
    """Return (outcome, batch_id to submit) for one S3 event record."""
    try:
        parsed = validator.parse_record(record)
    except ValueError as err:
        return {"outcome": "INVALID_FILE", "error": str(err)[:200]}, None
    bucket, key = parsed["bucket"], parsed["key"]
    outcome = {"key": key}
    if bucket != validator.EXPECTED_BUCKET:
        return {**outcome, "outcome": "INVALID_FILE", "error": "unexpected_bucket"}, None

    match = BATCH_KEY.match(key)
    if not match:
        flat = validator.KEY_PATTERN.match(key)
        if not flat:
            return {**outcome, "outcome": "INVALID_FILE", "error": "invalid_key"}, None
        errors = check_file(s3, bucket, key, flat.group(1), parsed["size"])
        return {**outcome, "outcome": "NOT_IN_A_BATCH", "errors": errors}, None
    if not glue_enabled:
        found = inspect_batch(s3, bucket, match.group(1))
        return {**outcome, "outcome": "GLUE_DISABLED", "batch_state": found["state"]}, None
    return outcome, match.group(1)


def recover(s3, ledger, bucket: str) -> None:
    """Submit recent batches that are not in the ledger (their S3 events failed).

    Only the last 24 hours, so a lost ledger cannot rerun the whole history.
    """
    known, _ = ledger.load()
    cutoff = batch_ledger.now() - RECOVERY_WINDOW
    for obj in list_objects(s3, bucket, "bronze/batches/"):
        match = BATCH_KEY.match(obj["Key"])
        if match and match.group(2) == MANIFEST and match.group(1) not in known and obj["LastModified"] >= cutoff:
            try:
                logger.info(json.dumps(submit(s3, ledger, bucket, match.group(1))))
            except ClientError as err:  # one unreadable batch must not block the others
                logger.error(json.dumps({"batch_id": match.group(1), "error": str(err)[:200]}))


def lambda_handler(event, context, s3=None, glue=None):
    """Lambda entry point. ``s3`` and ``glue`` are boto3 clients, replaced in tests."""
    event = event if isinstance(event, dict) else {}
    s3 = s3 or validator.get_s3_client()
    job_name = os.environ.get("GLUE_JOB_NAME")
    bucket = validator.EXPECTED_BUCKET
    ledger = batch_ledger.Ledger(s3, bucket)
    if job_name and glue is None:
        import boto3

        glue = boto3.client("glue")

    def verify(batch_id, record):
        found = inspect_batch(s3, bucket, batch_id)
        if found["state"] == "PENDING" and found["files"] == record["files"]:
            return None
        return found.get("error") or {"batch": ["files changed or removed after it was recorded"]}

    def run_queue():
        return batch_ledger.dispatch(ledger, glue, job_name, bucket, verify) if job_name else []

    records = event.get("Records")
    records = records if isinstance(records, list) else []
    outcomes, changes = [], []

    if event.get("source") in ("aws.glue", "aws.events"):
        changes = run_queue()  # first free the slot held by a finished run
        if job_name and event["source"] == "aws.events":
            recover(s3, ledger, bucket)
            changes += run_queue()
    elif "retry_batch" in event and job_name:
        def reset(batches):
            record = batches.get(event["retry_batch"])
            if not record or record["status"] != "FAILED":
                return False, "NOT_A_FAILED_BATCH"
            record.update(status="PENDING", attempts=0, error=None)
            return True, "PENDING"

        outcomes.append({"batch_id": event["retry_batch"], "outcome": ledger.update(reset)})
        changes = run_queue()
    else:
        for record in records:
            if not isinstance(record, dict) or "s3" not in record:
                logger.warning(json.dumps({"status": "IGNORED", "reason": "not_an_s3_record"}))
                continue
            outcome, batch_id = handle_upload(s3, record, bool(job_name))
            if batch_id:
                outcome.update(submit(s3, ledger, bucket, batch_id))
            log = logger.error if outcome["outcome"] in ("REJECTED", "INVALID_FILE", "BATCH_ID_REUSED") else logger.info
            log(json.dumps(outcome))
            outcomes.append(outcome)
        if any("batch_id" in o for o in outcomes):
            changes = run_queue()

    summary = {"outcomes": outcomes, "changes": changes}
    logger.info(json.dumps({"summary": summary}))
    return summary
