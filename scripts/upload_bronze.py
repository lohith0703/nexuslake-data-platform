import argparse
import json
import logging
import os
import time
from pathlib import Path
from urllib.parse import urlparse

import pyarrow.parquet as pq

from src.storage.s3_client import S3Storage

ROOT = Path(__file__).resolve().parents[1]
BRONZE_DIR = ROOT / "data" / "bronze"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


def latest_manifest(bronze_dir):
    manifests = list(bronze_dir.glob("batch_id=*/manifest.json"))

    if not manifests:
        raise RuntimeError("No completed Bronze batches found")

    return max(
        manifests,
        key=lambda path: path.stat().st_mtime,
    )


def verify_dataset(item, bronze_dir):
    path = (ROOT / item["file"]).resolve()

    if not path.is_relative_to(bronze_dir):
        raise RuntimeError(f"Invalid dataset path: {path}")

    if not path.is_file():
        raise FileNotFoundError(path)

    records = pq.ParquetFile(path).metadata.num_rows

    if records != item["records"]:
        raise RuntimeError(f"Record count mismatch: {item['dataset']}")

    if path.stat().st_size != item["size_bytes"]:
        raise RuntimeError(f"File size mismatch: {item['dataset']}")

    return path, records


def run_upload(bronze_dir=BRONZE_DIR, bucket=None):
    bronze_dir = Path(bronze_dir).resolve()

    if bronze_dir != BRONZE_DIR and not bucket:
        raise ValueError("An isolated bucket is required for benchmark uploads")

    if bucket:
        if bucket == os.environ.get("S3_BUCKET"):
            raise ValueError("Benchmark bucket must differ from the default bucket")

        if not bucket.startswith("nexuslake-benchmark-"):
            raise ValueError("Benchmark bucket must start with nexuslake-benchmark-")

    endpoint = urlparse(os.environ["S3_ENDPOINT_URL"])

    if endpoint.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise RuntimeError("Only local object storage is enabled for this upload")

    start = time.perf_counter()

    manifest_path = latest_manifest(bronze_dir)
    manifest = json.loads(manifest_path.read_text())

    if manifest["status"] != "success":
        raise RuntimeError("Bronze ingestion failed")

    verified = []
    total_records = 0

    for item in manifest["datasets"]:
        path, records = verify_dataset(item, bronze_dir)

        key = "bronze/" + path.relative_to(bronze_dir).as_posix()

        verified.append((path, key))
        total_records += records

    if total_records != manifest["total_records"]:
        raise RuntimeError("Total record count mismatch")

    storage = S3Storage()

    if bucket:
        storage.bucket = bucket

    storage.ensure_bucket()

    uploaded = []

    for path, key in verified:
        uploaded.append(storage.upload_file(path, key))

    prefix = f"bronze/{manifest_path.parent.name}/"

    expected_keys = {item["key"] for item in uploaded}

    actual_keys = {item["Key"] for item in storage.list_objects(prefix)}

    manifest_key = "bronze/" + manifest_path.relative_to(bronze_dir).as_posix()

    if actual_keys - {manifest_key} != expected_keys:
        raise RuntimeError("Remote object listing mismatch")

    uploaded.append(storage.upload_file(manifest_path, manifest_key))

    actual_keys = {item["Key"] for item in storage.list_objects(prefix)}

    expected_keys = {item["key"] for item in uploaded}

    if actual_keys != expected_keys:
        raise RuntimeError("Final object listing mismatch")

    duration = time.perf_counter() - start

    total_bytes = sum(item["size_bytes"] for item in uploaded)

    print("\n" + "=" * 55)
    print("NEXUSLAKE - BRONZE STORAGE REPORT")
    print("=" * 55)

    for item in uploaded:
        print(f"Object: {item['key']}")
        print(f"Size: {item['size_bytes']:,} bytes")
        print(f"SHA256: {item['sha256']}")
        print("Integrity: PASS")
        print("-" * 55)

    print(f"Bucket: {storage.bucket}")
    print(f"Batch ID: {manifest['batch_id']}")
    print(f"Objects uploaded: {len(uploaded)}")
    print(f"Records verified: {total_records:,}")
    print(f"Storage size: {total_bytes / 1024**2:.2f} MiB")
    print(f"Upload and verification time: {duration:.3f} sec")
    print(f"Effective throughput: {total_bytes / 1024**2 / duration:.2f} MiB/sec")
    print("BRONZE OBJECT STORAGE UPLOAD SUCCESSFUL")
    print("=" * 55)

    return {
        "bucket": storage.bucket,
        "batch_id": manifest["batch_id"],
        "records": total_records,
        "objects": len(uploaded),
        "size_bytes": total_bytes,
        "duration_seconds": round(duration, 3),
    }


def main():
    parser = argparse.ArgumentParser(
        description="Upload verified Bronze datasets to object storage"
    )

    parser.add_argument(
        "--bronze-dir",
        type=Path,
        default=BRONZE_DIR,
    )

    parser.add_argument("--bucket")

    args = parser.parse_args()

    run_upload(
        bronze_dir=args.bronze_dir,
        bucket=args.bucket,
    )


if __name__ == "__main__":
    main()
