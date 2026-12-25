"""
Durable record of every batch, and the queue that feeds Glue one batch at a time.

The record is one JSON object, pipeline-state/ledger.json. Every change is a
conditional S3 write (IfMatch / IfNoneMatch), so two Lambdas can never both
claim the same batch: the loser re-reads and sees the winner's change.

Batch states
------------
PENDING    validated, waiting for Glue (the queue, oldest first)
STARTING   claimed by one Lambda, Glue run being requested
RUNNING    Glue run id recorded
SUCCEEDED  done; never run again
FAILED     all attempts used, or stopped by hand; rerun with {"retry_batch": id}
REJECTED   files do not pass validation; a corrected upload re-checks them
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timezone

from botocore.exceptions import ClientError

logger = logging.getLogger()

LEDGER_KEY = "pipeline-state/ledger.json"
ACTIVE = ("STARTING", "RUNNING")
CONFLICTS = ("PreconditionFailed", "ConditionalRequestConflict")
DEFAULT_MAX_ATTEMPTS = 2  # one automatic retry, so a bug cannot spend credits repeatedly
STARTING_TIMEOUT_SECONDS = 600  # far longer than the Lambda timeout


def now() -> datetime:
    return datetime.now(timezone.utc)


def max_attempts() -> int:
    return int(os.environ.get("MAX_ATTEMPTS") or DEFAULT_MAX_ATTEMPTS)


class Ledger:
    def __init__(self, s3, bucket: str):
        self.s3, self.bucket = s3, bucket

    def load(self) -> tuple[dict, str]:
        """Return ({batch_id: record}, version tag), creating an empty ledger first if needed."""
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=LEDGER_KEY)
        except ClientError as err:
            # Lambda may not list pipeline-state/, so a missing object reads as AccessDenied.
            if err.response["Error"]["Code"] not in ("NoSuchKey", "AccessDenied"):
                raise
            if not self.save({}, None):
                raise  # the ledger exists, so this really is a permission problem
            response = self.s3.get_object(Bucket=self.bucket, Key=LEDGER_KEY)
        return json.loads(response["Body"].read())["batches"], response["ETag"]

    def save(self, batches: dict, tag: str | None) -> bool:
        """Write only if nobody else has written since ``tag`` was read."""
        condition = {"IfMatch": tag} if tag else {"IfNoneMatch": "*"}
        body = json.dumps({"batches": batches}, sort_keys=True).encode()
        try:
            self.s3.put_object(Bucket=self.bucket, Key=LEDGER_KEY, Body=body, **condition)
        except ClientError as err:
            if err.response["Error"]["Code"] in CONFLICTS:
                return False
            raise
        return True

    def update(self, change):
        """Apply ``change(batches)`` atomically; it returns (changed, result)."""
        for _ in range(20):
            batches, tag = self.load()
            changed, result = change(batches)
            if not changed or self.save(batches, tag):
                return result
        raise RuntimeError("ledger is busy; Lambda will retry")


def find_run(glue, job_name: str, token: str) -> str | None:
    """Search the whole run history for the run started with this token."""
    request = {"JobName": job_name}
    while True:
        page = glue.get_job_runs(**request)
        for run in page["JobRuns"]:
            if run.get("Arguments", {}).get("--run_token") == token:
                return run["Id"]
        if not page.get("NextToken"):
            return None
        request["NextToken"] = page["NextToken"]


def _fail_or_requeue(record: dict, reason: str, retry: bool = True) -> None:
    record["status"] = "PENDING" if retry and record["attempts"] < max_attempts() else "FAILED"
    record["error"] = reason


def _settle(glue, job_name: str, record: dict) -> bool:
    """Bring one STARTING/RUNNING record up to date. False if nothing changed."""
    if record["status"] == "STARTING":
        run_id = find_run(glue, job_name, record["token"])
        if run_id:
            record.update(status="RUNNING", job_run_id=run_id)
            return True
        age = (now() - datetime.fromisoformat(record["claimed_at"])).total_seconds()
        if age < STARTING_TIMEOUT_SECONDS:
            return False
        _fail_or_requeue(record, "start was not confirmed by Glue")
        return True
    try:
        state = glue.get_job_run(JobName=job_name, RunId=record["job_run_id"])["JobRun"]["JobRunState"]
    except ClientError as err:
        if err.response["Error"]["Code"] != "EntityNotFoundException":
            raise
        state = "NOT_FOUND"
    if state in ("STARTING", "RUNNING", "STOPPING", "WAITING"):
        return False
    if state == "SUCCEEDED":
        record["status"] = "SUCCEEDED"
        record.pop("error", None)
    else:
        _fail_or_requeue(record, f"Glue run ended {state}", retry=state != "STOPPED")
    return True


def dispatch(ledger: Ledger, glue, job_name: str, bucket: str, verify) -> list[dict]:
    """Record finished runs, then start the oldest PENDING batch if Glue is free.

    ``verify(batch_id, record)`` re-checks the files just before the start and
    returns the problems found. Returns the status changes made.
    """
    changes: list[dict] = []

    def report(batch_id, record):
        entry = {"batch_id": batch_id, "status": record["status"], "error": record.get("error")}
        changes.append(entry)
        (logger.error if record["status"] in ("FAILED", "REJECTED") else logger.info)(json.dumps(entry))

    for _ in range(100):
        batches, tag = ledger.load()
        active = next((i for i, r in batches.items() if r["status"] in ACTIVE), None)
        if active:
            if not _settle(glue, job_name, batches[active]):
                return changes
            if ledger.save(batches, tag):
                report(active, batches[active])
            continue

        pending = sorted((r["submitted_at"], i) for i, r in batches.items() if r["status"] == "PENDING")
        if not pending:
            return changes
        batch_id = pending[0][1]
        record = batches[batch_id]
        problems = verify(batch_id, record)
        if problems:
            record.update(status="REJECTED", error=problems)
            if ledger.save(batches, tag):
                report(batch_id, record)
            continue

        token = uuid.uuid4().hex
        record.update(status="STARTING", token=token, claimed_at=now().isoformat(), attempts=record["attempts"] + 1)
        record.pop("job_run_id", None)
        if not ledger.save(batches, tag):
            continue  # someone else changed the ledger; look again

        arguments = {
            "--batch_id": batch_id,
            "--run_token": token,
            "--bronze_path": f"s3://{bucket}/bronze/batches/{batch_id}/",
            "--file_sha256": ",".join(f"{name[:-4]}={digest}" for name, digest in sorted(record["files"].items())),
        }
        try:
            run_id = glue.start_job_run(JobName=job_name, Arguments=arguments)["JobRunId"]
        except ClientError as err:
            code = err.response["Error"]["Code"]
            busy = code == "ConcurrentRunsExceededException"

            def undo(batches, busy=busy, code=code):
                current = batches[batch_id]
                if busy:  # another run holds the slot: stay queued, no attempt used
                    current.update(status="PENDING", attempts=current["attempts"] - 1)
                else:
                    _fail_or_requeue(current, f"StartJobRun: {code}")
                return True, current

            report(batch_id, ledger.update(undo))
            if busy:
                return changes
            raise
        # Any other exception leaves STARTING; _settle finds the run by its token.

        def running(batches):
            batches[batch_id].update(status="RUNNING", job_run_id=run_id)
            return True, batches[batch_id]

        report(batch_id, ledger.update(running))
        return changes
    return changes
