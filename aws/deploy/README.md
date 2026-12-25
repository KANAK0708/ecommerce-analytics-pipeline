# Phase 4 deployment files

Nothing here has been applied to AWS. Each step needs its own approval (Phase 4 plan, tasks 5 to 8).

| File | Used by |
| --- | --- |
| `glue-trust.json`, `glue-policy.json` | role `ecommerce-glue-etl-role` |
| `lambda-trust.json`, `lambda-policy.json` | role `ecommerce-bronze-validator-role` |
| `glue-job.json` | `aws glue create-job --cli-input-json` |
| `glue-test-args.json` | test run that writes to `_glue_test/` folders only |
| `s3-notification.json` | connects `bronze/*.csv` uploads to Lambda |

Before Task 8, replace `ACCOUNT_ID` in `s3-notification.json` with your 12-digit account number.
It **replaces** the bucket's whole notification configuration, so check the bucket has none first.
The other policies use `*` for the account, so they need no editing.

Build the packages (local only):

    .\.venv\Scripts\python.exe aws/build_assets.py

Lambda handler: `aws.lambda_pipeline_trigger.lambda_handler`.

| Lambda environment variable | Meaning |
| --- | --- |
| `GLUE_JOB_NAME` | unset: validate only; `ecommerce-medallion-etl`: start the ETL |
| `BATCH_WINDOW_SECONDS` | how close the three uploads must be (default 900) |
| `EXPECTED_BUCKET`, `MAX_BYTES` | validator settings |
