"""
Write manifest.json for one batch and print the upload commands. Local only: no AWS calls.

    .\\.venv\\Scripts\\python.exe aws/make_manifest.py data/raw 2026-12-25-01
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

FILES = ("customers.csv", "inventory.csv", "orders.csv")
BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
BUCKET = "kanak-ecommerce-analytics-2026-693121"


def write_manifest(folder: str | Path, batch_id: str) -> Path:
    if not BATCH_ID.match(batch_id):
        raise ValueError(f"batch_id must be letters, digits, - or _ (max 64), got {batch_id!r}")
    folder = Path(folder)
    hashes = {name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in FILES}
    path = folder / "manifest.json"
    path.write_text(json.dumps({"batch_id": batch_id, "files": hashes}, indent=2) + "\n", encoding="utf-8")
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description="Write manifest.json for a batch.")
    parser.add_argument("folder")
    parser.add_argument("batch_id", help="new for every batch, for example 2026-12-25-01")
    args = parser.parse_args()
    write_manifest(args.folder, args.batch_id)
    print("Upload with (manifest last):")
    for name in (*FILES, "manifest.json"):
        source = (Path(args.folder) / name).as_posix()
        print(f'aws s3 cp "{source}" "s3://{BUCKET}/bronze/batches/{args.batch_id}/{name}"')


if __name__ == "__main__":
    main()
