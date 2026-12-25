"""
Build the files that are later uploaded to AWS. Builds locally only: no AWS calls.

    .\\.venv\\Scripts\\python.exe aws/build_assets.py

Output in build/ (ignored by Git):
    glue_job.py  the Glue script
    src.zip      the src package, passed to Glue as --extra-py-files
    lambda.zip   the Lambda code (boto3 is already part of the Lambda runtime)
"""

from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAMBDA_FILES = ("aws/batch_ledger.py", "aws/lambda_bronze_validator.py", "aws/lambda_pipeline_trigger.py")


def build(out_dir: str | Path = ROOT / "build") -> Path:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ROOT / "src" / "glue_job.py", out / "glue_job.py")
    with zipfile.ZipFile(out / "src.zip", "w", zipfile.ZIP_DEFLATED) as z:
        for path in sorted((ROOT / "src").rglob("*.py")):
            z.write(path, path.relative_to(ROOT).as_posix())
    with zipfile.ZipFile(out / "lambda.zip", "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("aws/__init__.py", "")  # makes "aws" an ordinary package inside the zip
        for name in LAMBDA_FILES:
            z.write(ROOT / name, name)
    return out


if __name__ == "__main__":
    print(f"Built deployment packages in {build()}")
