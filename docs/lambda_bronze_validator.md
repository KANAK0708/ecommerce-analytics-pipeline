# Lambda Bronze Validator (Phase 3, local development)

**Code:** `aws/lambda_bronze_validator.py` · **Tests:** `tests/test_lambda_bronze_validator.py`
**Status:** built and tested locally only. Not deployed and not connected to S3. Those steps need separate approval.

## What it does

When a CSV lands in `s3://kanak-ecommerce-analytics-2026-693121/bronze/`, S3 can send an
event to this function. The function decides whether the file is safe for the PySpark pipeline to use.
It only **reads** data. It never writes, moves or deletes S3 objects, so it cannot damage
Bronze or trigger itself in a loop.

Checks, in order (cheap checks first, so a bad file name never costs an S3 read):

| # | Check | How | Error code |
|---|---|---|---|
| 0 | Event record shape | `eventName` matches `ObjectCreated:*`; record has `s3.bucket.name` and `s3.object.key` as non-empty strings and a non-negative integer `size` | `invalid_event` (+ `detail`) |
| 1 | Bucket | must equal `EXPECTED_BUCKET` | `unexpected_bucket` |
| 2 | File extension | key must end in `.csv` (any other type, e.g. `.json`, `.xlsx`, `.txt`) | `unsupported_file_type` |
| 3 | Filename | URL-decoded key must match `^bronze/(customers\|inventory\|orders)\.csv$` (lower-case, no sub-folders) | `invalid_key` |
| 4 | Size | `0 < size <= MAX_BYTES` (50 MB) | `empty_file`, `file_too_large` |
| 5 | Encoding | first 4 KB must decode as UTF-8 (BOM allowed). A renamed `.xlsx` or a UTF-16 file fails here | `not_utf8` |
| 6 | Header / required columns | first line must equal the contract header exactly (CRLF/LF both fine) | `header_mismatch` (+ `found_header`, `missing_columns`, `unexpected_columns`) |
| 7 | Data rows | at least one data row after the header (blank lines ignored) | `no_data_rows` |
| 8 | Well-formed CSV | sampled rows parse with Python's `csv` module (strict) and have the contract's field count | `malformed_csv` (+ `bad_lines`, `expected_fields` or `csv_error`) |
| 9 | Object exists | file deleted between upload and check | `object_missing` |
| 10 | Completeness | `HeadObject` on all 3 Bronze files | `batch`: `BATCH_COMPLETE` or `BATCH_WAITING` + `batch_missing` |

**Sampling:** checks 5 to 8 use only the first 4 KB of the file (one cheap ranged read, about the first
95 orders rows). A partly-read last line is skipped. A problem further down a large file is caught
by Silver cleaning (Phase 2), which also stops on rows with the wrong field count.
`bad_lines` are physical line numbers (line 1 = header), at most 5 are reported.

Contract headers (from `coordination/API_AND_DATA_CONTRACTS.md`):

| File | Header |
|---|---|
| `customers.csv` | `customer_id,signup_date,country` |
| `inventory.csv` | `product_id,product_name,category,current_stock,reorder_threshold` |
| `orders.csv` | `order_id,customer_id,order_date,product_id,quantity,unit_price` |

Row-level checks (types, duplicates, anomalies) are **not** done here. Silver cleaning (Phase 2)
already handles them, and repeating them would duplicate business rules.

## Expected S3 event format

S3 sends an `ObjectCreated:*` event. Full example: `aws/sample_events/s3_put_bronze_orders.json`.
The function only uses these fields:

```json
{
  "Records": [{
    "eventName": "ObjectCreated:Put",
    "s3": {
      "bucket": { "name": "kanak-ecommerce-analytics-2026-693121" },
      "object": {
        "key": "bronze/orders.csv",
        "size": 517320,
        "eTag": "0123456789abcdef0123456789abcdef",
        "sequencer": "0A1B2C3D4E5F678901"
      }
    }
  }]
}
```

- `key` is URL-encoded by S3 (a space arrives as `+`), so the function decodes it first.
- One event can hold several records, and each one is validated separately.
- The raw event is **not** logged, because it contains the uploader's IP address and principal ID.

### Malformed events

A real S3 notification always has the shape above, but a hand-written test event, a different
trigger or a future AWS change might not. The function never crashes on a bad shape, because a crash
would make Lambda retry an event that can never succeed:

| Input | What happens | Logged as |
|---|---|---|
| Event is not a JSON object, or `Records` is missing / not a list | treated as 0 records | WARNING `{"status": "IGNORED", "reason": "no_records_list"}` |
| A record that is not an object, or has no `s3` block (e.g. an SQS record) | skipped, still counted in `records` | WARNING `{"status": "IGNORED", "reason": "not_an_s3_record"}` |
| An `s3` record whose `eventName` is not `ObjectCreated:*`, missing bucket name or key, key/bucket not a non-empty string, or size not a non-negative integer (floats, strings and booleans are rejected, not converted) | `REJECTED`, no S3 call is made | ERROR, `errors: ["invalid_event"]`, `detail` says which field was wrong |

`invalid_event` result example:

```json
{"event": null, "errors": ["invalid_event"], "detail": "malformed S3 record: KeyError: 'bucket'",
 "status": "REJECTED",
 "messages": ["S3 event record is not a valid ObjectCreated event (eventName, bucket name, object key or non-negative integer size is missing or wrong)."]}
```

### Duplicate and repeated events

S3 delivers notifications *at least once*, so the same upload can arrive twice, and re-uploading a
file sends a new event. This is safe here because the function **only reads**: running it twice on the
same file gives the same result and changes nothing. Duplicates are not suppressed (that would need
extra storage such as a DynamoDB table, which is outside the approved stack). They are just logged
twice, and the identical `sequencer` and `etag` values show that it is a repeat. If the 3 files are
uploaded together, each event runs the batch check, so `BATCH_COMPLETE` can appear more than once.
That is harmless for logging, but it must be guarded against before any future Glue trigger is added.

## Return value and logs (CloudWatch-ready)

Each file produces **one JSON log line**. VALID files are logged at INFO and REJECTED files at ERROR.
Every result has `status` (`VALID` / `REJECTED`), `errors` (codes for code to check) and `messages`
(plain English, same order). Example of a valid file:

```json
{"event": "ObjectCreated:Put", "bucket": "kanak-ecommerce-analytics-2026-693121", "key": "bronze/orders.csv",
 "size": 517320, "etag": "...", "sequencer": "...", "errors": [], "sampled_rows": 96, "status": "VALID", "messages": [],
 "batch": "BATCH_WAITING", "batch_missing": ["customers"]}
```

Example of a rejected file:

```json
{"event": "ObjectCreated:Put", "bucket": "kanak-ecommerce-analytics-2026-693121", "key": "bronze/orders.csv",
 "size": 140, "etag": "...", "sequencer": "...", "errors": ["malformed_csv"], "expected_fields": 6,
 "bad_lines": [3], "status": "REJECTED",
 "messages": ["File is not well-formed CSV (wrong number of fields or an unclosed quote)."]}
```

followed by a summary line, which is also the handler's return value:

```json
{"summary": {"records": 1, "valid": 1, "rejected": 0, "batch_complete": false}}
```

Because each line is JSON, it is easy to search in CloudWatch Logs Insights, for example
`filter @message like /REJECTED/`. The `sequencer` field makes duplicate S3 deliveries easy to spot.

### Errors and retries

Lambda automatically retries an S3-triggered (asynchronous) invocation if the function raises an
exception (2 retries by default). So the function separates the two kinds of failure:

| Failure | Examples | Behaviour | Retried? |
|---|---|---|---|
| Bad file or bad event | any error code in the tables above, incl. `invalid_event` | returned as `REJECTED` and logged at ERROR | **No** (retrying would give the same answer) |
| File gone | `NoSuchKey` / `404` from S3 | `object_missing` (or listed in `batch_missing`) | No |
| Infrastructure | `AccessDenied`, throttling, network errors on `GetObject` or `HeadObject` | exception re-raised | **Yes**, by Lambda (the plan sets retries to 1 when deployed) |

## Configuration (environment variables)

| Variable | Default | Purpose |
|---|---|---|
| `EXPECTED_BUCKET` | `kanak-ecommerce-analytics-2026-693121` | reject events from any other bucket |
| `MAX_BYTES` | `52428800` (50 MB) | upper size limit |

No credentials appear in code. In AWS the function would use its execution role.

## Run and test locally

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_lambda_bronze_validator.py -v
```

- S3 is faked with `botocore.stub.Stubber` (part of boto3), so there are no AWS calls and no keys.
- Sample files: `tests/fixtures/lambda_bronze/valid/` and `tests/fixtures/lambda_bronze/invalid/`
  (missing column, swapped file, no header, header only, wrong field count, unclosed quote,
  UTF-16, renamed Excel, empty).
- If `data/raw/*.csv` exists (Phase 1 generator output), the tests also check that the real files pass.

### Test results (2026-12-06, local, no AWS)

| Run | Result |
|---|---|
| Full suite `pytest tests/ --cov=src --cov=aws` | **188 / 188 passed** (90 Phase 2 + 98 validator), 0 failed, 0 skipped |
| Validator only `pytest tests/test_lambda_bronze_validator.py` | **98 / 98 passed** |
| Phase 2 regression (inside the full run) | **90 / 90 passed**, Phase 2 source unchanged since `2305bcc` |
| Coverage of `aws/lambda_bronze_validator.py` | **97%** (2026-12-03 run; the only missed lines are `get_s3_client()`) |

The validator tests cover: valid files for all 3 datasets, wrong filenames, wrong and missing headers,
empty and header-only files, malformed CSV, unsupported extensions, wrong bucket, malformed S3 events,
logging levels and JSON structure, duplicate and repeated events, and error/retry behaviour.

**Not covered on purpose:** the 4 missed lines are the body of `get_s3_client()`, which creates a real
boto3 S3 client. Tests deliberately never create a real client, so they can never reach AWS. Every test
passes a stubbed client (`s3=...`) instead. That function will run for the first time in AWS, during
the manual Lambda test (plan Step 7).

Project-wide coverage in the full run was 91%. That figure includes the old, unused
`aws/lambda_trigger.py` draft at 0%, which is intentionally left untouched.

## Common errors

| Symptom | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: No module named 'aws'` | pytest started outside the repo root | `cd D:\E-commerce` first |
| `StubResponseError` / `UnStubbedResponseError` | code made an S3 call the test did not queue | the message names the call; queue it or fix the code |
| A real file is rejected with `header_mismatch` | header edited, extra column, or saved by Excel with `;` separators | compare `found_header` in the log with the table above |
| A file is rejected with `malformed_csv` | a row has too few/many fields, or a quote is never closed | open the file at the `bad_lines` reported; `csv_error` names the parse problem |
| A record is rejected with `invalid_event` | the event was hand-written or is not an S3 ObjectCreated event | read `detail`; compare with `aws/sample_events/s3_put_bronze_orders.json` |
| A file is rejected with `not_utf8` | saved as UTF-16 (PowerShell 5 `Out-File`) or not a CSV at all | re-save as UTF-8 (`-Encoding utf8`) |
