# Phase 4 deployment files

Nothing here has been applied to AWS. Each step needs its own approval (Phase 4 plan, tasks 5 to 8).

| File | Used by |
| --- | --- |
| `glue-trust.json`, `glue-policy.json` | role `ecommerce-glue-etl-role` |
| `lambda-trust.json`, `lambda-policy.json` | role `ecommerce-bronze-validator-role` |
| `glue-job.json` | `aws glue create-job --cli-input-json` |
| `glue-test-args.json` | test run that writes to `_glue_test/` folders only |
| `s3-notification.json` | sends `bronze/` CSV and manifest uploads to Lambda |
| `eventbridge-glue-state.json` | event pattern: tells Lambda when a Glue run ends |

Also needed in Task 8: an EventBridge rule with that pattern, a second rule with the schedule
`rate(15 minutes)`, both targeting the Lambda, and a Lambda permission for `events.amazonaws.com`.

Before Task 8, replace `ACCOUNT_ID` in `s3-notification.json` with your 12-digit account number.
It **replaces** the bucket's whole notification configuration, so check the bucket has none first.
The other policies use `*` for the account, so they need no editing.

Build the packages (local only):

    .\.venv\Scripts\python.exe aws/build_assets.py

Lambda handler: `aws.lambda_pipeline_trigger.lambda_handler`.

| Lambda environment variable | Meaning |
| --- | --- |
| `GLUE_JOB_NAME` | unset: validate only; `ecommerce-medallion-etl`: queue and run batches |
| `MAX_ATTEMPTS` | Glue attempts per batch (default 2) |
| `EXPECTED_BUCKET`, `MAX_BYTES` | validator settings |

## Uploading a batch

A batch is complete when `bronze/batches/<batch_id>/` holds `customers.csv`, `inventory.csv`,
`orders.csv` and a `manifest.json` whose SHA-256 hashes match them, and all three pass validation.
Use a new `batch_id` every time:

    .\.venv\Scripts\python.exe aws/make_manifest.py data/raw 2026-12-25-01

It writes the manifest and prints the four upload commands. Files uploaded directly to `bronze/`
are checked but never start Glue.

## Batch states (`pipeline-state/ledger.json`)

| State | Meaning |
| --- | --- |
| `PENDING` | queued; the oldest starts when Glue is free |
| `STARTING`, `RUNNING` | a Glue run is being started or is running |
| `SUCCEEDED` | done, never run again |
| `FAILED` | attempts used up, or stopped by hand; retry with the event `{"retry_batch": "<id>"}` |
| `REJECTED` | files failed validation; a corrected upload is checked again |

Do not edit or delete the ledger. Retrying an old batch after a newer one succeeded puts the old
data back into Silver and Gold.
