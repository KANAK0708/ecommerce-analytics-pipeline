"""
AWS Glue 6.0 entry point: Bronze CSV on S3 -> Silver Parquet -> Gold Parquet.

Why this exists
---------------
src/pipeline.py is the local runner. It uses ``pathlib`` and ``local[*]`` Spark,
neither of which works on Glue: ``Path`` turns ``s3://bucket/x`` into
``s3:/bucket/x``, and Glue supplies its own cluster. This script is the same
pipeline with S3-safe paths. All cleaning rules and KPI calculations are imported
from src/etl, so there is one copy of the business logic.

Job parameters
--------------
    --bronze_path     folder holding customers.csv, inventory.csv, orders.csv
    --silver_path     output folder under silver/
    --gold_path       output folder under gold/
    --reference_date  YYYY-MM-DD, must match the data generator run
    --batch_id        label for this run, printed in the job output
    --file_sha256     optional, customers=<hash>,inventory=<hash>,orders=<hash>;
                      set by the Lambda so a file changed after validation is not loaded

Glue adds its own arguments (--JOB_NAME and so on); they are ignored.

Run locally (same code path, local folders):
    .\\.venv\\Scripts\\python.exe -m src.glue_job --bronze_path data/raw --silver_path data/silver --gold_path data/gold
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.etl.gold_aggregate import build_gold, gold_write_destinations
from src.etl.silver_clean import (
    CUSTOMER_COLUMNS,
    DEFAULT_REFERENCE_DATE,
    INVENTORY_COLUMNS,
    ORDER_COLUMNS,
    clean_customers,
    clean_inventory,
    clean_orders,
    read_validated_csv,
    silver_write_destinations,
    write_parquet,
)
from src.pipeline import PipelineSummary
from src.utils.paths import ensure_no_overlap, validate_write_destinations

logger = logging.getLogger("glue_job")

S3_PREFIX = "s3://"
SHUFFLE_PARTITIONS = 8  # same as the local pipeline; the data is well under 1 MB


def _s3_parts(path: str) -> list[str]:
    """Split s3://bucket/a/b into [bucket, a, b], rejecting empty, "." and ".." parts."""
    parts = path[len(S3_PREFIX) :].rstrip("/").split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"Unsafe S3 path: {path!r}")
    return parts


def check_paths(bronze_path: str, silver_path: str, gold_path: str) -> tuple[str, str, str]:
    """Check the three folders before anything is read or written.

    Spark's overwrite mode deletes the target folder first, so a wrong output path
    could erase Bronze. The rules:
      * all three are s3:// URIs, or all three are local folders;
      * Silver output is inside a "silver" folder and Gold inside a "gold" folder
        (on S3 it must be the first folder in the bucket, matching the IAM role);
      * no output equals, contains or sits inside Bronze, or the other output.

    Returns the three paths without trailing slashes.

    Raises:
        ValueError: on the first rule that is broken.
    """
    paths = (bronze_path, silver_path, gold_path)
    if not all(p and p.strip() for p in paths):
        raise ValueError("bronze_path, silver_path and gold_path must all be non-empty")
    on_s3 = [p.startswith(S3_PREFIX) for p in paths]
    if any("://" in p and not s3 for p, s3 in zip(paths, on_s3)):
        raise ValueError(f"Only s3:// URIs or local folders are supported: {paths}")
    if any(on_s3) and not all(on_s3):
        raise ValueError(f"Do not mix S3 and local paths: {paths}")

    if all(on_s3):
        bronze, silver, gold = (_s3_parts(p) for p in paths)
        for name, parts in (("silver", silver), ("gold", gold)):
            if parts[1:2] != [name]:
                raise ValueError(f"{name}_path must be inside s3://<bucket>/{name}/, got {'/'.join(parts)!r}")
        for name, parts in (("silver", silver), ("gold", gold)):
            shared = min(len(bronze), len(parts))
            if bronze[:shared] == parts[:shared]:
                raise ValueError(f"Unsafe output path: {name}_path overlaps bronze_path")
    else:
        for name, path in (("silver", silver_path), ("gold", gold_path)):
            if name not in Path(os.path.abspath(path)).parts:
                raise ValueError(f"{name}_path must be inside a folder named '{name}', got {path!r}")
            ensure_no_overlap(bronze_path, path, "Bronze directory", f"{name} directory")
        ensure_no_overlap(silver_path, gold_path, "Silver directory", "Gold directory")
        # The same junction/symlink protection the local pipeline has.
        validate_write_destinations(
            bronze_path, silver_path, silver_write_destinations(silver_path), "Bronze directory"
        )
        validate_write_destinations(bronze_path, gold_path, gold_write_destinations(gold_path), "Bronze directory")

    return tuple(p.rstrip("/\\") for p in paths)


def get_glue_spark_session() -> SparkSession:
    """Start (or reuse) Spark the Glue way: Glue provides the master and cluster settings.

    Only the settings that affect results are set here, matching src/utils/spark_session.py.
    """
    return (
        SparkSession.builder.appName("EcommerceMedallionETL")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .getOrCreate()
    )


def verify_hashes(spark: SparkSession, bronze_path: str, file_sha256: str) -> None:
    """Raise ValueError unless each Bronze file still has the SHA-256 the Lambda recorded."""
    for item in file_sha256.split(","):
        table, expected = item.split("=")
        files = spark.read.format("binaryFile").load(f"{bronze_path}/{table}.csv")
        actual = files.select(F.sha2(F.col("content"), 256)).first()[0]
        if actual != expected:
            raise ValueError(f"{table}.csv changed after the batch was validated; nothing was written")


def run_etl(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    gold_path: str,
    reference_date: str = DEFAULT_REFERENCE_DATE,
    file_sha256: Optional[str] = None,
) -> PipelineSummary:
    """Run Silver then Gold. Paths must already have passed ``check_paths``.

    All three Bronze files are read, validated and reconciled before the first write,
    so a bad batch leaves the existing Silver and Gold data untouched.
    """
    run_ts = datetime.now(timezone.utc).replace(microsecond=0)
    summary = PipelineSummary()

    def read(table, columns):
        return read_validated_csv(spark, f"{bronze_path}/{table}.csv", columns)

    results = {
        "customers": clean_customers(
            read("customers", CUSTOMER_COLUMNS), reference_date=reference_date, rejected_at=run_ts
        ),
        "inventory": clean_inventory(read("inventory", INVENTORY_COLUMNS), rejected_at=run_ts),
        "orders": clean_orders(read("orders", ORDER_COLUMNS), rejected_at=run_ts),
    }
    if file_sha256:  # after the reads, before the first write
        verify_hashes(spark, bronze_path, file_sha256)
    for name, result in results.items():
        write_parquet(result.silver, f"{silver_path}/{name}")
        write_parquet(result.quarantine, f"{silver_path}/quarantine/{name}")
        summary.silver[name] = {
            "raw": result.raw_count,
            "silver": result.silver_count,
            "quarantine": result.quarantine_count,
        }
        summary.quarantine_reasons[name] = result.reason_counts()
        result.silver.unpersist()
        result.quarantine.unpersist()

    # Gold is built from the Silver files just written, as in the local pipeline.
    silver = {name: spark.read.parquet(f"{silver_path}/{name}") for name in results}
    for name, df in build_gold(**silver).items():
        write_parquet(df, f"{gold_path}/{name}")
        summary.gold[name] = spark.read.parquet(f"{gold_path}/{name}").count()
    return summary


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Read the job parameters. Unknown arguments are ignored because Glue adds its own."""
    parser = argparse.ArgumentParser(description="Glue Bronze -> Silver -> Gold job.", allow_abbrev=False)
    parser.add_argument("--bronze_path", required=True)
    parser.add_argument("--silver_path", required=True)
    parser.add_argument("--gold_path", required=True)
    parser.add_argument("--reference_date", default=DEFAULT_REFERENCE_DATE)
    parser.add_argument("--batch_id", default="manual")
    parser.add_argument("--file_sha256")
    return parser.parse_known_args(argv)[0]


def main(argv: Optional[Sequence[str]] = None) -> PipelineSummary:
    """Job entry point. Any failure raises, which Glue records as a FAILED run.

    It deliberately does not call ``sys.exit`` or stop Spark: Glue owns the session
    and can report a ``SystemExit`` as a failure even when the code is 0.
    """
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    bronze, silver, gold = check_paths(args.bronze_path, args.silver_path, args.gold_path)
    logger.info("batch_id=%s bronze=%s silver=%s gold=%s", args.batch_id, bronze, silver, gold)
    summary = run_etl(
        get_glue_spark_session(), bronze, silver, gold, args.reference_date, args.file_sha256
    )
    print("\n".join([f"batch_id: {args.batch_id}"] + summary.lines()))
    return summary


if __name__ == "__main__":
    main()
