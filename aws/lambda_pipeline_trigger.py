"""
ecommerce-bronze-validator, Phase 4: validate Bronze uploads, then start the Glue ETL.

Handler: aws.lambda_pipeline_trigger.lambda_handler

Flow for each S3 record
-----------------------
1. The Phase 3 validator checks the file (rules live only in lambda_bronze_validator.py).
2. All three Bronze files must exist and have been uploaded within one time window
   (BATCH_WINDOW_SECONDS, default 900). That is what "the same batch" means here,
   because the fixed file names carry no batch number.
3. The event must describe the file that is in S3 now, not one since overwritten.
4. All three files are validated again.
5. A batch_id is derived from the three files. If Glue already has a run with that
   batch_id (in any state) nothing is started; otherwise one run is started.

Exactly one run per batch rests on two things: the batch_id lookup, and the Glue
job's MaxConcurrentRuns=1. If two events race past the lookup, Glue rejects the
second start, the error is raised, Lambda retries, and the retry finds the run.

Glue is only called when the GLUE_JOB_NAME environment variable is set.
Infrastructure errors are raised so Lambda retries; bad files are results, not errors.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os

from botocore.exceptions import ClientError

from aws import lambda_bronze_validator as validator

logger = logging.getLogger()
logger.setLevel(logging.INFO)

DEFAULT_BATCH_WINDOW_SECONDS = 900
RUNS_TO_CHECK = 50
BATCH_KEYS = tuple(f"bronze/{name}.csv" for name in validator.EXPECTED_HEADERS)


class GlueJob:
    """The only code that talks to Glue, so tests can replace it."""

    def __init__(self, client, job_name: str):
        self.client, self.job_name = client, job_name

    def find_run(self, batch_id: str) -> str | None:
        """Id of a recent run started for this batch, in any state, or None.

        Failed runs count too: a failed batch is rerun by hand, so a bug cannot
        spend credits again and again.
        """
        runs = self.client.get_job_runs(JobName=self.job_name, MaxResults=RUNS_TO_CHECK)["JobRuns"]
        return next((r["Id"] for r in runs if r.get("Arguments", {}).get("--batch_id") == batch_id), None)

    def start(self, batch_id: str) -> str:
        return self.client.start_job_run(JobName=self.job_name, Arguments={"--batch_id": batch_id})["JobRunId"]


def read_batch(s3, bucket: str) -> dict | None:
    """Metadata of the three Bronze files, or None if any of them is missing."""
    batch = {}
    for key in BATCH_KEYS:
        try:
            batch[key] = s3.head_object(Bucket=bucket, Key=key)
        except ClientError as err:
            if err.response["Error"]["Code"] in validator.NOT_FOUND:
                return None
            raise
    return batch


def make_batch_id(batch: dict) -> str:
    """Same three uploads give the same id; uploading any of them again changes it."""
    text = "|".join(f"{key}:{head['ETag']}:{head['LastModified'].isoformat()}" for key, head in sorted(batch.items()))
    return hashlib.sha256(text.encode()).hexdigest()[:32]


def rejected_batch_files(s3, bucket: str, batch: dict) -> dict[str, list[str]]:
    """Run the Phase 3 validator on all three files; return {key: error codes} for bad ones."""
    rejected = {}
    for key, head in batch.items():
        record = {
            "eventName": "ObjectCreated:Put",
            "s3": {"bucket": {"name": bucket},
                   "object": {"key": key, "size": head["ContentLength"], "eTag": head["ETag"].strip('"')}},
        }
        errors = validator.validate_record(record, s3=s3)["errors"]
        if errors:
            rejected[key] = errors
    return rejected


def handle_file(s3, glue: GlueJob | None, result: dict) -> dict:
    """Decide what one validated file means for its batch."""
    outcome = {"key": result.get("key")}
    if result["status"] != "VALID":
        return {**outcome, "outcome": "INVALID_FILE"}

    bucket = result["bucket"]
    batch = read_batch(s3, bucket) if result["batch"] == "BATCH_COMPLETE" else None
    if batch is None:
        return {**outcome, "outcome": "WAITING_FOR_FILES"}

    window = int(os.environ.get("BATCH_WINDOW_SECONDS") or DEFAULT_BATCH_WINDOW_SECONDS)
    times = [head["LastModified"] for head in batch.values()]
    if (max(times) - min(times)).total_seconds() > window:
        return {**outcome, "outcome": "STALE_BATCH"}

    if result["etag"] and result["etag"] != batch[result["key"]]["ETag"].strip('"'):
        return {**outcome, "outcome": "SUPERSEDED"}

    rejected = rejected_batch_files(s3, bucket, batch)
    if rejected:
        return {**outcome, "outcome": "BATCH_REJECTED", "rejected_files": rejected}

    outcome["batch_id"] = batch_id = make_batch_id(batch)
    if glue is None:
        return {**outcome, "outcome": "GLUE_DISABLED"}

    run_id = glue.find_run(batch_id)
    if run_id:
        return {**outcome, "outcome": "ALREADY_STARTED", "job_run_id": run_id}
    try:
        run_id = glue.start(batch_id)
    except ClientError as err:
        logger.warning(json.dumps({"status": "GLUE_START_FAILED", "batch_id": batch_id,
                                   "error": err.response["Error"]["Code"]}))
        raise  # Lambda retries the whole event; the lookup above keeps that safe
    return {**outcome, "outcome": "STARTED", "job_run_id": run_id}


def lambda_handler(event, context, s3=None, glue=None):
    """Lambda entry point. ``s3`` and ``glue`` are boto3 clients, replaced in tests."""
    records = event.get("Records") if isinstance(event, dict) else None
    records = records if isinstance(records, list) else []
    s3_records = [r for r in records if isinstance(r, dict) and "s3" in r]
    if len(s3_records) != len(records) or not records:
        logger.warning(json.dumps({"status": "IGNORED", "reason": "not_an_s3_event_record"}))

    job = None
    job_name = os.environ.get("GLUE_JOB_NAME")
    if job_name and s3_records:
        if glue is None:
            import boto3

            glue = boto3.client("glue")
        job = GlueJob(glue, job_name)

    results, outcomes = [], []
    for record in s3_records:
        s3 = s3 or validator.get_s3_client()
        result = validator.validate_record(record, s3=s3)
        log = logger.error if result["status"] == "REJECTED" else logger.info
        log(json.dumps(result))
        results.append(result)
        outcomes.append(handle_file(s3, job, result))
        logger.info(json.dumps(outcomes[-1]))

    summary = {
        "records": len(records),
        "valid": sum(r["status"] == "VALID" for r in results),
        "rejected": sum(r["status"] == "REJECTED" for r in results),
        "outcomes": outcomes,
    }
    logger.info(json.dumps({"summary": summary}))
    return summary
