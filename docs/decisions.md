# Architectural Decisions & Guardrails

## 1. Storage Architecture (Medallion Pattern)
- **Bronze (`s3://.../bronze/`)**: Preserves raw source CSV/JSON inputs untouched.
- **Silver (`s3://.../silver/`)**: Cleaned, deduplicated, and schema-validated Parquet format (Snappy compression).
- **Gold (`s3://.../gold/`)**: Aggregated business KPIs for direct SQL querying and reporting.

## 2. Anti-Recursion Trigger Policy
- **Decision**: S3 Event Notifications are strictly filtered to the prefix `bronze/` and suffix `.csv`.
- **Reason**: Prevents infinite Lambda execution loops when Glue writes Silver and Gold Parquet outputs back to S3.

## 3. Customer Lifetime Value (CLV) Tiers
- **High Tier**: Total spend $\ge \$1,000$
- **Medium Tier**: $\$300 \le \text{Total spend} < \$1,000$
- **Low Tier**: $\text{Total spend} < \$300$

## 4. Inventory Reorder Flag
- **Rule**: `reorder_flag = 1` if `current_stock <= reorder_threshold`, else `0`.

## 5. Security & IAM
- Dedicated IAM roles for Lambda (`LambdaETLTriggerRole`) and Glue (`GlueETLExecutionRole`) adhering to least privilege. No credentials stored in repository.

## 6. Phase 1 Data Generation & Quality Decisions
- **Approved Dataset Volumes**:
  - Exactly 1,000 unique customer identities (1,010 raw CSV data rows inclusive of 10 duplicate replays).
  - Exactly 300 unique inventory products.
  - Exactly 10,000 order line-item records (inclusive of multi-item orders and 100 duplicate replays).
- **Environment**: Python 3.11 is the approved runtime to maintain local and AWS Glue PySpark 3.5 compatibility.
- **Canonical Product Catalog**: Decoupled pricing interface `get_canonical_product_catalog(seed=42)` enables independent testing of product pricing consistency without altering the TRD schema for `inventory.csv`.
- **Reference Date Parameter**: `reference_date: str` enables calendar-independent, deterministic date generation across environments and test runs.
- **Strict File Deletion Policy**: The `--clean` CLI flag deletes *only* the three confirmed generated output CSV files (`data/raw/customers.csv`, `data/raw/inventory.csv`, `data/raw/orders.csv`). No wildcard deletions are permitted.
- **Orthogonal Anomaly Injection**: Anomaly categories are injected into mutually exclusive rows to eliminate cross-category inflation and ensure deterministic assertion counts.
- **Quality Assurance & Review Roles**: `Codex` performs independent code review and test authoring; `Antigravity` coordinates integration, clean-slate dry-runs, and coordination logging.

## 7. Phase 2 Silver Cleaning & Gold KPI Decisions (approved by Project Owner 2026-11-28)
- **Rejected rows are quarantined, never dropped**: `silver/quarantine/<table>/` keeps the original raw columns plus `rejection_reason` and `rejected_at` (one UTC timestamp per run). One reason per row; the first matching rule wins.
- **Customers**: quarantine blank `country`, future `signup_date` (relative to `reference_date`, default `2026-11-19`, not the wall clock), and duplicate `customer_id` replays.
- **Inventory**: quarantine negative `current_stock` and blank `product_name`.
- **Orders**: quarantine blank `customer_id`, negative `quantity`, zero `unit_price`, and duplicate `(order_id, product_id)` replays. Orders are never rejected because of their relationship with customer signup dates.
- **Schema-conformance checks** (`invalid_<field>`): values that cannot be cast to their contract type, or blank non-nullable keys, are quarantined. They do not fire on the approved Phase 1 data.
- **Deterministic deduplication**: the contract has no timestamp/version column, so the first occurrence in source-file order is kept.
- **Reconciliation** (enforced: raw = silver + quarantine): customers 1,010 = 985 + 25; inventory 300 = 294 + 6; orders 10,000 = 9,700 + 300.
- **Financial precision**: `unit_price` DECIMAL(10,2), line revenue DECIMAL(12,2), aggregates DECIMAL(14,2); Gold money columns are cast to DOUBLE on write to match `aws/athena_ddl.sql`. The Athena DDL is not changed.
- **Revenue** = quantity x unit_price (no tax, discount, shipping or returns). `total_orders` = distinct `order_id`. `aov` = revenue / orders, rounded half-up to 2 decimals.
- **gold_inventory_health** follows the Athena DDL column list (includes `reorder_threshold`).
- **gold_customer_metrics base (Option A)**: only Silver customers (985), left-joined to their orders; zero-order customers are kept with 0.00 spend, 0 orders, tier Low. Known, explained difference: the 15 quarantined customers have 175 valid Silver order lines (132 orders, $88,016.53), which count in `gold_daily_sales` ($5,016,285.01 total) but not in `gold_customer_metrics` ($4,928,268.48 total).
- **Idempotency**: all Silver/Gold outputs are written with overwrite mode; no partitioning at the current data volume.

### 7.1 Phase 2 QA fixes (Codex review, approved by Project Owner 2026-11-28)
- Orders: `quantity <= 0` and `unit_price <= 0` are quarantined (`negative_quantity`, `zero_quantity`, `negative_unit_price`, `zero_unit_price`); prices with more than two decimal places are quarantined as `excess_unit_price_precision` before casting (no silent rounding).
- CSV rows with extra or missing fields cannot be mapped safely onto contract columns, so they abort the batch before any Silver or Gold output is written. Bronze files are only read.
- Raw and output paths are canonicalized (absolute, `..` and symlinks resolved, case-normalized); Silver/Gold write folders that equal, contain or sit inside the raw folder are rejected before any write. Gold may not overlap Silver.
- `rejected_at` is a timezone-aware UTC instant passed to Spark as epoch microseconds, so the stored value does not depend on the machine's local timezone.

## 8. Phase 3 Lambda Bronze Validator (Option A, approved by Project Owner 2026-12-02)
- New read-only handler `aws/lambda_bronze_validator.py` (tests: `tests/test_lambda_bronze_validator.py`, full detail in `docs/lambda_bronze_validator.md`). It never writes/moves/deletes S3 objects; no Glue trigger, no SNS. The older `aws/lambda_trigger.py` draft is left untouched and is not deployed.
- Checks per S3 record: event shape (`invalid_event`), bucket (`unexpected_bucket`), `.csv` extension (`unsupported_file_type`), key `bronze/{customers|inventory|orders}.csv` (`invalid_key`), size (`empty_file`, `file_too_large`), UTF-8 (`not_utf8`), exact contract header with missing/unexpected columns listed (`header_mismatch`), at least one data row (`no_data_rows`), sampled rows well-formed with the contract field count (`malformed_csv`), object still present (`object_missing`); then 3-file batch completeness (`BATCH_COMPLETE` / `BATCH_WAITING`).
- Content checks use only the first 4 KB (one ranged read). Full row-level validation stays in Silver cleaning (Phase 2); data contracts are unchanged.
- One JSON log line per file (VALID at INFO, REJECTED at ERROR, IGNORED at WARNING) plus a summary line; every result has `status`, `errors` and plain-English `messages`. The raw event is not logged (uploader IP / principal ID).
- Retries: bad files and malformed events are results, not exceptions, so Lambda does not retry them. Infrastructure errors (AccessDenied, throttling) are re-raised so Lambda can retry.
- Duplicates: S3 delivers at least once; because the function is read-only, a repeat is harmless and is recognizable by identical `sequencer`/`etag`. No de-duplication store is added (outside the approved stack). A future Glue trigger must guard against repeated `BATCH_COMPLETE`.

## 9. Phase 4 AWS Runtime Decisions (Phase 4 plan, Task 1 approved by Project Owner 2026-12-25)
Only Task 1 (S3-capable ETL code and local tests) is approved for implementation. Lambda changes, AWS resources, the S3 notification and GitHub Actions changes each still need their own approval.

- **Target flow** (replaces "validate only, ETL stays local, no Glue" from 2026-12-02): S3 `bronze/` upload -> Lambda validation -> AWS Glue PySpark job -> Silver and Gold Parquet -> Glue Data Catalog -> Athena. The local pipeline stays for development. The validator in section 8 is unchanged until Task 2.
- **Runtime** (replaces "Python 3.11 ... PySpark 3.5 compatibility" in section 6 for the ETL): AWS Glue 6.0 (Spark 4.1.1, Python 3.13). `requirements.txt` pins `pyspark==4.1.1`. Local development and CI stay on Python 3.11.
- **Admin access**: `kanak-admin` is narrowed in Task 9, after the two service roles exist, instead of before the Lambda work, because creating roles needs admin-level IAM rights.
- **Glue entry point**: `src/glue_job.py` takes `--bronze_path`, `--silver_path`, `--gold_path`, `--reference_date` and `--batch_id`. It reuses the Silver cleaning and Gold functions, so there is one copy of the business rules. No data contract, rule or output schema changes.
- **Write safety**: Silver output must be under `silver/` and Gold output under `gold/`, and no output may overlap Bronze. All three files are validated before the first write. S3 overwrites are not atomic, so a failure during a write is repaired by rerunning.
- **No crawler**: the three Athena tables already point at the Gold folders.

### 9.1 Task 2: Lambda to Glue orchestration (built 2026-12-25, awaiting Project Owner review)
- **Handler**: `aws/lambda_pipeline_trigger.py` calls the section 8 validator unchanged. Glue is called only when `GLUE_JOB_NAME` is set.
- **Batch**: the three fixed files, uploaded within `BATCH_WINDOW_SECONDS` (900) of each other. `batch_id` is a hash of their keys, ETags and upload times.
- **One run per batch**: a run with the same `batch_id` in any state blocks another, and the job allows one concurrent run. A failed batch is rerun by hand.
- **Changed from the written plan**: any event that sees a complete batch may start it, not only the newest file's event. The newest-file rule could leave a batch never started when events arrived early or upload times tied.
- **Changed from the written plan**: the Lambda role's `s3:ListBucket` has no prefix condition, so that a missing file is reported as missing rather than access denied.
- **Known limits**: wait 15 minutes between batches, or old and new files can be mixed. A batch arriving while a run is active is dropped if the run outlasts Lambda's two retries.
