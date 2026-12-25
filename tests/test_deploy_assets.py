"""Checks on the deployment files in aws/deploy/ and the packages built from them.

Nothing here talks to AWS; these catch a wrong setting before it is ever applied.
"""

from __future__ import annotations

import json
import subprocess
import sys
import zipfile
from pathlib import Path

import botocore.session
import pytest
from botocore.validate import validate_parameters

from aws import build_assets

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "aws" / "deploy"
BUCKET = "arn:aws:s3:::kanak-ecommerce-analytics-2026-693121"
WRITE_ACTIONS = {"s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"}


def load(name: str) -> dict:
    return json.loads((DEPLOY / name).read_text(encoding="utf-8"))


def grants(name: str) -> list[tuple[str, str]]:
    """Every (action, resource) pair a policy allows."""
    pairs = []
    for statement in load(name)["Statement"]:
        assert statement["Effect"] == "Allow"
        actions, resources = statement["Action"], statement["Resource"]
        for action in [actions] if isinstance(actions, str) else actions:
            pairs += [(action, r) for r in ([resources] if isinstance(resources, str) else resources)]
    return pairs


def test_lambda_permissions_are_narrow():
    pairs = grants("lambda-policy.json")
    assert {a for a, _ in pairs} == {
        "s3:GetObject", "s3:PutObject", "s3:ListBucket", "glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns",
        "logs:CreateLogStream", "logs:PutLogEvents",
    }
    ledger = f"{BUCKET}/pipeline-state/ledger.json"
    assert [r for a, r in pairs if a == "s3:PutObject"] == [ledger]
    assert [r for a, r in pairs if a == "s3:GetObject"] == [f"{BUCKET}/bronze/*", ledger]
    [listing] = [s for s in load("lambda-policy.json")["Statement"] if s["Action"] == "s3:ListBucket"]
    assert listing["Condition"] == {"StringLike": {"s3:prefix": ["bronze/*"]}}
    for action, resource in pairs:
        if action.startswith("glue:"):
            assert resource.endswith(":job/ecommerce-medallion-etl")


def test_glue_can_write_only_silver_and_gold():
    written = {r for a, r in grants("glue-policy.json") if a in WRITE_ACTIONS}
    assert written == {f"{BUCKET}/silver/*", f"{BUCKET}/gold/*"}
    assert all("*" != a.split(":")[1] for a, _ in grants("glue-policy.json"))


@pytest.mark.parametrize("name, service", [("lambda-trust.json", "lambda"), ("glue-trust.json", "glue")])
def test_trust_policies(name, service):
    [statement] = load(name)["Statement"]
    assert statement["Principal"] == {"Service": f"{service}.amazonaws.com"}
    assert statement["Action"] == "sts:AssumeRole"


def test_notification_cannot_recurse():
    configs = load("s3-notification.json")["LambdaFunctionConfigurations"]
    rules = [{r["Name"]: r["Value"] for r in c["Filter"]["Key"]["FilterRules"]} for c in configs]
    assert rules == [{"prefix": "bronze/", "suffix": ".csv"}, {"prefix": "bronze/", "suffix": "manifest.json"}]


def test_glue_state_events_are_limited_to_this_job():
    pattern = load("eventbridge-glue-state.json")
    assert pattern["detail"]["jobName"] == ["ecommerce-medallion-etl"]
    assert set(pattern["detail"]["state"]) == {"SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED"}


def test_glue_job_settings_match_the_plan_and_the_api():
    job = load("glue-job.json")
    model = botocore.session.get_session().get_service_model("glue")
    validate_parameters(job, model.operation_model("CreateJob").input_shape)
    assert (job["GlueVersion"], job["WorkerType"], job["NumberOfWorkers"]) == ("6.0", "G.1X", 2)
    assert (job["Timeout"], job["MaxRetries"], job["ExecutionProperty"]["MaxConcurrentRuns"]) == (10, 0, 1)


def test_job_arguments_pass_the_entry_script_path_checks():
    from src import glue_job

    defaults = load("glue-job.json")["DefaultArguments"]
    for arguments in (defaults, {**defaults, **load("glue-test-args.json")}):
        argv = [item for pair in arguments.items() for item in pair]
        args = glue_job.parse_args(argv)
        glue_job.check_paths(args.bronze_path, args.silver_path, args.gold_path)
        assert args.reference_date == "2026-11-19"


def test_built_packages_import_without_the_repository(tmp_path):
    build_assets.build(tmp_path)
    assert (tmp_path / "glue_job.py").read_bytes() == (ROOT / "src" / "glue_job.py").read_bytes()
    with zipfile.ZipFile(tmp_path / "lambda.zip") as z:
        assert sorted(z.namelist()) == [
            "aws/__init__.py", "aws/batch_ledger.py", "aws/lambda_bronze_validator.py", "aws/lambda_pipeline_trigger.py",
        ]
    for archive, module in (("lambda.zip", "aws.lambda_pipeline_trigger"), ("src.zip", "src.glue_job")):
        code = f"import sys; sys.path.insert(0, {str(tmp_path / archive)!r}); import {module} as m; print(m.__file__)"
        done = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
        assert archive in done.stdout
