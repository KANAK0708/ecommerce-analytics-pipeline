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
- Records without an `s3` block are logged as `IGNORED`.
- The raw event is **not** logged, because it contains the uploader's IP address and principal ID.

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

**Errors vs retries:** a bad file is a *result*, not an exception, so Lambda does not retry it.
Infrastructure errors (AccessDenied, throttling) are re-raised so Lambda's built-in retry can recover.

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

## Common errors

| Symptom | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: No module named 'aws'` | pytest started outside the repo root | `cd D:\E-commerce` first |
| `StubResponseError` / `UnStubbedResponseError` | code made an S3 call the test did not queue | the message names the call; queue it or fix the code |
| A real file is rejected with `header_mismatch` | header edited, extra column, or saved by Excel with `;` separators | compare `found_header` in the log with the table above |
| A file is rejected with `malformed_csv` | a row has too few/many fields, or a quote is never closed | open the file at the `bad_lines` reported; `csv_error` names the parse problem |
| A file is rejected with `not_utf8` | saved as UTF-16 (PowerShell 5 `Out-File`) or not a CSV at all | re-save as UTF-8 (`-Encoding utf8`) |
