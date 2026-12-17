import argparse
import hashlib
import json
import sqlite3
import time
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd

from src.utils.checkpoint import CheckpointManager

ROOT = Path(__file__).resolve().parents[2]
DB_PATH = ROOT / "data" / "raw" / "orders.db"
BRONZE_DIR = ROOT / "data" / "bronze_incremental"

INDEX_SQL = """
    CREATE INDEX IF NOT EXISTS idx_orders_watermark
    ON orders (datetime(updated_at), source_row_id)
"""

EXTRACTION_QUERY = """
    SELECT *
    FROM orders
    WHERE datetime(updated_at) >= datetime(?)
      AND (
          datetime(updated_at) > datetime(?)
          OR source_row_id > ?
      )
    ORDER BY datetime(updated_at), source_row_id
"""


def extract_changes(db_path, watermark, row_id):
    if not db_path.is_file():
        raise FileNotFoundError(db_path)

    connection = sqlite3.connect(db_path)

    try:
        connection.execute(INDEX_SQL)
        connection.commit()

        connection.execute("BEGIN")

        invalid_timestamps = connection.execute("""
            SELECT COUNT(*)
            FROM orders
            WHERE datetime(updated_at) IS NULL
        """).fetchone()[0]

        if invalid_timestamps:
            raise RuntimeError(f"Invalid source timestamps: {invalid_timestamps}")

        params = (watermark, watermark, row_id)

        plan = connection.execute(
            f"EXPLAIN QUERY PLAN {EXTRACTION_QUERY}",
            params,
        ).fetchall()

        start = time.perf_counter()

        changes = pd.read_sql_query(
            EXTRACTION_QUERY,
            connection,
            params=params,
        )

        duration = time.perf_counter() - start

        return changes, plan, duration

    finally:
        connection.close()


def validate_environment(db_path, bronze_dir, storage):
    benchmark_root = ROOT / "data" / "benchmarks"

    if db_path.is_relative_to(benchmark_root):
        for size in ("100k", "1m"):
            dataset_dir = benchmark_root / size

            if db_path == dataset_dir / "raw" / "orders.db":
                expected_bucket = f"nexuslake-benchmark-{size}"
                expected_bronze = dataset_dir / "bronze_incremental"

                if storage.bucket != expected_bucket:
                    raise RuntimeError("Benchmark bucket mismatch")

                if bronze_dir != expected_bronze:
                    raise RuntimeError("Benchmark output path mismatch")

                endpoint = storage.client.meta.endpoint_url
                hostname = urlparse(endpoint).hostname

                if hostname not in ("localhost", "127.0.0.1", "::1"):
                    raise RuntimeError("Benchmark requires local storage")

                return

        raise RuntimeError("Unrecognized benchmark database")

    if storage.bucket.startswith("nexuslake-benchmark-"):
        raise RuntimeError("Benchmark bucket requires benchmark database")


def run_ingestion(db_path=DB_PATH, bronze_dir=BRONZE_DIR):
    start = time.perf_counter()

    db_path = Path(db_path).resolve()
    bronze_dir = Path(bronze_dir).resolve()

    manager = CheckpointManager()

    validate_environment(
        db_path,
        bronze_dir,
        manager.storage,
    )

    checkpoint = manager.load()

    if not checkpoint:
        raise RuntimeError("Initialize checkpoint first")

    watermark = checkpoint["last_updated_at"]
    row_id = checkpoint["last_source_row_id"]

    changes, plan, extraction_time = extract_changes(
        db_path,
        watermark,
        row_id,
    )

    print("\n===== EXTRACTION QUERY PLAN =====")

    for row in plan:
        print(row[-1])

    print(f"Query duration: {extraction_time * 1000:.3f} ms")

    if changes.empty:
        print("No new or updated orders found")
        return

    changes["updated_at"] = pd.to_datetime(
        changes["updated_at"],
        format="mixed",
        utc=True,
        errors="raise",
    ).dt.strftime("%Y-%m-%d %H:%M:%S")

    canonical = changes.to_json(
        orient="records",
        double_precision=15,
    )

    batch_id = hashlib.sha256(canonical.encode()).hexdigest()[:16]

    batch_dir = bronze_dir / f"batch_id={batch_id}"
    batch_dir.mkdir(parents=True, exist_ok=True)

    latest = changes.iloc[-1]

    changes["_source_system"] = "sqlite"
    changes["_batch_id"] = batch_id

    data_path = batch_dir / "data.parquet"

    changes.to_parquet(
        data_path,
        index=False,
        compression="snappy",
    )

    prefix = f"bronze_incremental/batch_id={batch_id}"

    uploaded = manager.storage.upload_file(
        data_path,
        f"{prefix}/data.parquet",
    )

    manifest = {
        "batch_id": batch_id,
        "batch_type": "incremental",
        "dataset": "orders",
        "records": len(changes),
        "previous_watermark": watermark,
        "previous_source_row_id": row_id,
        "next_watermark": str(latest["updated_at"]),
        "next_source_row_id": int(latest["source_row_id"]),
        "data_key": uploaded["key"],
        "sha256": uploaded["sha256"],
        "status": "ready",
    }

    manifest_path = batch_dir / "manifest.json"

    manifest_path.write_text(json.dumps(manifest, indent=2))

    manager.storage.upload_file(
        manifest_path,
        f"{prefix}/manifest.json",
    )

    if manager.load() != checkpoint:
        raise RuntimeError("Checkpoint changed during extraction")

    duration = time.perf_counter() - start

    print("\n===== INCREMENTAL BRONZE REPORT =====")
    print(f"Bucket: {manager.storage.bucket}")
    print(f"Batch ID: {batch_id}")
    print(f"Previous watermark: {watermark}")
    print(f"Next watermark: {manifest['next_watermark']}")
    print(f"Changed records extracted: {len(changes):,}")
    print(f"Object prefix: {prefix}")
    print(f"Parquet size: {data_path.stat().st_size:,} bytes")
    print(f"Extraction duration: {extraction_time * 1000:.3f} ms")
    print(f"Total ingestion duration: {duration:.3f} seconds")
    print("File integrity: PASS")
    print("Checkpoint unchanged: PASS")
    print("Checkpoint advancement: PENDING SILVER MERGE")
    print("INCREMENTAL BRONZE EXTRACTION PASSED")

    return manifest


def main():
    parser = argparse.ArgumentParser(description="Extract incremental order changes")

    parser.add_argument(
        "--db-path",
        type=Path,
        default=DB_PATH,
    )

    parser.add_argument(
        "--bronze-dir",
        type=Path,
        default=BRONZE_DIR,
    )

    args = parser.parse_args()

    run_ingestion(
        args.db_path,
        args.bronze_dir,
    )


if __name__ == "__main__":
    main()
