import json
import logging
from pathlib import Path

import pandas as pd

from src.storage.s3_client import S3Storage

ROOT = Path(__file__).resolve().parents[1]
BRONZE_DIR = ROOT / "data" / "bronze"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


def main():
    manifests = list(
        BRONZE_DIR.glob("batch_id=*/manifest.json")
    )

    if not manifests:
        raise RuntimeError(
            "No completed Bronze batches found"
        )

    latest = max(
        manifests,
        key=lambda path: path.stat().st_mtime
    )

    manifest = json.loads(latest.read_text())

    if manifest["status"] != "success":
        raise RuntimeError("Bronze ingestion failed")

    storage = S3Storage()
    storage.ensure_bucket()

    uploaded = []
    total_records = 0

    for item in manifest["datasets"]:
        path = ROOT / item["file"]

        df = pd.read_parquet(path)

        if len(df) != item["records"]:
            raise RuntimeError(
                f"Record count mismatch: {item['dataset']}"
            )

        key = "bronze/" + path.relative_to(
            BRONZE_DIR
        ).as_posix()

        result = storage.upload_file(path, key)

        uploaded.append(result)
        total_records += len(df)

    if total_records != manifest["total_records"]:
        raise RuntimeError("Total record count mismatch")

    # Publish the manifest only after all data files
    # have been uploaded and verified.

    manifest_key = "bronze/" + latest.relative_to(
        BRONZE_DIR
    ).as_posix()

    uploaded.append(
        storage.upload_file(latest, manifest_key)
    )

    prefix = f"bronze/{latest.parent.name}/"

    objects = storage.list_objects(prefix)

    expected_keys = {item["key"] for item in uploaded}
    actual_keys = {item["Key"] for item in objects}

    if expected_keys != actual_keys:
        raise RuntimeError("Remote object listing mismatch")

    print("\n" + "=" * 55)
    print("NEXUSLAKE - BRONZE STORAGE REPORT")
    print("=" * 55)

    for item in uploaded:
        print(f"Object: {item['key']}")
        print(f"Size: {item['size_bytes']:,} bytes")
        print(f"SHA256: {item['sha256']}")
        print("Integrity: PASS")
        print("-" * 55)

    print(f"Batch ID: {manifest['batch_id']}")
    print(f"Objects uploaded: {len(uploaded)}")
    print(f"Records verified: {total_records:,}")
    print("BRONZE OBJECT STORAGE UPLOAD SUCCESSFUL")
    print("=" * 55)


if __name__ == "__main__":
    main()
