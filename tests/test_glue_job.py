"""Tests for src/glue_job.py (the AWS Glue entry point), run entirely on the local machine.

No AWS is used. For s3:// arguments, a small fixture redirects Spark's own read and
write calls to a temporary folder, so the job runs its real S3 code path.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.readwriter import DataFrameReader, DataFrameWriter

from src import glue_job, pipeline

RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"
BUCKET_URI = "s3://test-bucket"

BRONZE_FILES = {
    "customers.csv": [
        "customer_id,signup_date,country",
        "CUST_10001,2025-01-01,US",
        "CUST_10002,2025-02-01,IN",
        "CUST_10003,2025-03-01,",  # blank country -> quarantine
    ],
    "inventory.csv": [
        "product_id,product_name,category,current_stock,reorder_threshold",
        "PROD_1001,Mug,Home & Kitchen,5,10",
        "PROD_1002,Lamp,Home & Kitchen,50,10",
        "PROD_1003,Desk,Home & Kitchen,-1,10",  # negative stock -> quarantine
    ],
    "orders.csv": [
        "order_id,customer_id,order_date,product_id,quantity,unit_price",
        "ORD_100001,CUST_10001,2026-05-01,PROD_1001,2,600.00",
        "ORD_100001,CUST_10001,2026-05-01,PROD_1002,1,0.50",
        "ORD_100002,CUST_10002,2026-05-02,PROD_1002,1,300.00",
        "ORD_100003,,2026-05-02,PROD_1002,1,9.99",  # no customer -> quarantine
    ],
}


def _write_bronze(folder: Path, files: dict = BRONZE_FILES) -> Path:
    folder.mkdir(parents=True)
    for name, lines in files.items():
        (folder / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return folder


def _argv(bronze, silver, gold) -> list[str]:
    return ["--bronze_path", str(bronze), "--silver_path", str(silver), "--gold_path", str(gold)]


def _rows(spark, path: Path) -> tuple[str, list]:
    """Schema and sorted rows of one Parquet folder (rejected_at differs per run, so drop it)."""
    df = spark.read.parquet(str(path)).drop("rejected_at")
    return df.schema.simpleString(), sorted((tuple(r) for r in df.collect()), key=repr)


@pytest.fixture
def fake_s3(monkeypatch, tmp_path):
    """Send s3://test-bucket/... to tmp_path/bucket and record every URI Spark was given."""
    root = tmp_path / "bucket"
    seen: list[str] = []

    def redirect(original):
        def wrapper(self, path, *args, **kwargs):
            if isinstance(path, str) and path.startswith(BUCKET_URI + "/"):
                seen.append(path)
                path = str(root / path[len(BUCKET_URI) + 1 :])
            return original(self, path, *args, **kwargs)

        return wrapper

    monkeypatch.setattr(DataFrameReader, "csv", redirect(DataFrameReader.csv))
    monkeypatch.setattr(DataFrameReader, "parquet", redirect(DataFrameReader.parquet))
    monkeypatch.setattr(DataFrameWriter, "parquet", redirect(DataFrameWriter.parquet))
    return root, seen


def test_s3_run_passes_uris_to_spark_unchanged(spark, fake_s3):
    root, seen = fake_s3
    _write_bronze(root / "bronze")

    summary = glue_job.main(_argv(f"{BUCKET_URI}/bronze/", f"{BUCKET_URI}/silver/", f"{BUCKET_URI}/gold/"))

    assert summary.gold == {"gold_daily_sales": 2, "gold_inventory_health": 2, "gold_customer_metrics": 2}
    for expected in (
        "bronze/customers.csv",
        "bronze/inventory.csv",
        "bronze/orders.csv",
        "silver/orders",
        "silver/quarantine/orders",
        "gold/gold_daily_sales",
    ):
        assert f"{BUCKET_URI}/{expected}" in seen


def test_output_matches_local_pipeline(spark, tmp_path):
    raw = _write_bronze(tmp_path / "bronze")
    pipeline.run_pipeline(raw, tmp_path / "local")
    glue_job.main(_argv(raw, tmp_path / "silver", tmp_path / "gold"))

    for table in ("customers", "inventory", "orders"):
        for sub in (table, f"quarantine/{table}"):
            assert _rows(spark, tmp_path / "silver" / sub) == _rows(spark, tmp_path / "local" / "silver" / sub), sub
    for table in ("gold_daily_sales", "gold_inventory_health", "gold_customer_metrics"):
        assert _rows(spark, tmp_path / "gold" / table) == _rows(spark, tmp_path / "local" / "gold" / table), table


def test_extra_glue_arguments_are_ignored_and_rerun_does_not_double_count(spark, tmp_path):
    raw = _write_bronze(tmp_path / "bronze")
    argv = _argv(raw, tmp_path / "silver", tmp_path / "gold") + [
        "--JOB_NAME", "ecommerce-medallion-etl",
        "--JOB_RUN_ID", "jr_123",
        "--enable-glue-datacatalog",
        "--batch_id", "batch-1",
    ]
    first = glue_job.main(argv)
    second = glue_job.main(argv)

    assert first.silver == second.silver == {
        "customers": {"raw": 3, "silver": 2, "quarantine": 1},
        "inventory": {"raw": 3, "silver": 2, "quarantine": 1},
        "orders": {"raw": 4, "silver": 3, "quarantine": 1},
    }
    assert first.gold == second.gold
    assert spark.read.parquet(str(tmp_path / "silver" / "orders")).count() == 3


@pytest.mark.parametrize(
    "files, error, message",
    [
        (
            {**BRONZE_FILES, "orders.csv": ["order_id,customer_id", "ORD_100001,CUST_10001"]},
            ValueError,
            "Header mismatch in orders.csv",
        ),
        (
            {**BRONZE_FILES, "orders.csv": BRONZE_FILES["orders.csv"] + ["ORD_100009,CUST_10001"]},
            ValueError,
            "wrong number of fields",
        ),
        (
            {k: v for k, v in BRONZE_FILES.items() if k != "orders.csv"},
            FileNotFoundError,
            "orders.csv",
        ),
    ],
    ids=["wrong-header", "short-row", "missing-file"],
)
def test_bad_batch_fails_before_any_output(spark, tmp_path, files, error, message):
    raw = _write_bronze(tmp_path / "bronze", files)
    with pytest.raises(error, match=message):
        glue_job.main(_argv(raw, tmp_path / "silver", tmp_path / "gold"))
    assert not (tmp_path / "silver").exists()
    assert not (tmp_path / "gold").exists()


@pytest.mark.parametrize("prefix", ["", "_glue_test/"])
def test_planned_s3_paths_are_accepted(prefix):
    paths = glue_job.check_paths(f"{BUCKET_URI}/bronze/", f"{BUCKET_URI}/silver/{prefix}", f"{BUCKET_URI}/gold/{prefix}")
    assert paths == (
        f"{BUCKET_URI}/bronze",
        f"{BUCKET_URI}/silver/{prefix}".rstrip("/"),
        f"{BUCKET_URI}/gold/{prefix}".rstrip("/"),
    )


@pytest.mark.parametrize(
    "bronze, silver, gold",
    [
        ("s3://b/bronze/", "s3://b/bronze/", "s3://b/gold/"),  # would overwrite Bronze
        ("s3://b/bronze/", "s3://b/silver/", "s3://b/silver/"),  # Gold inside Silver
        ("s3://b/bronze/", "s3://b/", "s3://b/gold/"),  # whole bucket
        ("s3://b/bronze/", "s3://b/silver/../bronze/", "s3://b/gold/"),
        ("s3://b/", "s3://b/silver/", "s3://b/gold/"),  # Bronze path contains the outputs
        ("s3://b/bronze/", "s3://b/silver/", "s3://b/athena-results/"),
        ("s3://b/bronze/", "data/silver", "s3://b/gold/"),  # mixed local and S3
        ("s3://b/bronze/", "s3a://b/silver/", "s3://b/gold/"),  # other schemes
        ("s3://b/bronze/", "", "s3://b/gold/"),
        ("data/raw", "data/raw", "data/gold"),
        ("data/raw", "data/raw/silver", "data/gold"),
        ("data/raw", "data/other", "data/gold"),  # not a silver folder
    ],
)
def test_unsafe_paths_are_rejected(bronze, silver, gold):
    with pytest.raises(ValueError):
        glue_job.check_paths(bronze, silver, gold)


@pytest.mark.skipif(not (RAW_DIR / "orders.csv").is_file(), reason="Phase 1 raw data not generated")
def test_phase1_data_matches_verified_baseline(spark, tmp_path):
    summary = glue_job.main(_argv(RAW_DIR, tmp_path / "silver", tmp_path / "gold"))

    assert summary.silver == {
        "customers": {"raw": 1010, "silver": 985, "quarantine": 25},
        "inventory": {"raw": 300, "silver": 294, "quarantine": 6},
        "orders": {"raw": 10000, "silver": 9700, "quarantine": 300},
    }
    assert summary.gold == {"gold_daily_sales": 181, "gold_inventory_health": 294, "gold_customer_metrics": 985}
    daily = spark.read.parquet(str(tmp_path / "gold" / "gold_daily_sales"))
    assert daily.agg(F.round(F.sum("total_revenue"), 2)).first()[0] == 5016285.01


@pytest.mark.parametrize("tampered", [False, True])
def test_file_hashes_from_the_lambda_are_checked_before_any_write(spark, tmp_path, tampered):
    raw = _write_bronze(tmp_path / "bronze")
    hashes = {name: hashlib.sha256((raw / f"{name}.csv").read_bytes()).hexdigest()
              for name in ("customers", "inventory", "orders")}
    if tampered:
        hashes["orders"] = "0" * 64
    argv = _argv(raw, tmp_path / "silver", tmp_path / "gold") + [
        "--file_sha256", ",".join(f"{k}={v}" for k, v in hashes.items())]

    if tampered:
        with pytest.raises(ValueError, match="orders.csv changed"):
            glue_job.main(argv)
        assert not (tmp_path / "silver").exists() and not (tmp_path / "gold").exists()
    else:
        assert glue_job.main(argv).gold["gold_daily_sales"] == 2
