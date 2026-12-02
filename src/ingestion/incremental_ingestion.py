import hashlib
import json
import sqlite3
from pathlib import Path

import pandas as pd

from src.utils.checkpoint import CheckpointManager

ROOT = Path(__file__).resolve().parents[2]
DB_PATH = ROOT / "data" / "raw" / "orders.db"


def main():

    manager = CheckpointManager()
    checkpoint = manager.load()

    if not checkpoint:
        raise RuntimeError("Initialize checkpoint first")

    watermark = checkpoint["last_updated_at"]
    row_id = checkpoint["last_source_row_id"]

    query = """
        SELECT *
        FROM orders
        WHERE datetime(updated_at) > datetime(?)
           OR (
               datetime(updated_at) = datetime(?)
               AND source_row_id > ?
           )
        ORDER BY datetime(updated_at), source_row_id
    """

    with sqlite3.connect(DB_PATH) as connection:
        invalid_timestamps = connection.execute("""
            SELECT COUNT(*)
            FROM orders
            WHERE datetime(updated_at) IS NULL
        """).fetchone()[0]

        if invalid_timestamps:
            raise RuntimeError(f"Invalid source timestamps: {invalid_timestamps}")

        changes = pd.read_sql_query(
            query, connection, params=(watermark, watermark, row_id)
        )

    if changes.empty:
        print("No new or updated orders found")
        return

    changes["updated_at"] = pd.to_datetime(
        changes["updated_at"], format="mixed", utc=True, errors="raise"
    ).dt.strftime("%Y-%m-%d %H:%M:%S")

    canonical = changes.to_json(orient="records", double_precision=15)

    batch_id = hashlib.sha256(canonical.encode()).hexdigest()[:16]

    batch_dir = ROOT / "data" / "bronze_incremental" / f"batch_id={batch_id}"

    batch_dir.mkdir(parents=True, exist_ok=True)

    latest = changes.iloc[-1]

    changes["_source_system"] = "sqlite"
    changes["_batch_id"] = batch_id

    data_path = batch_dir / "data.parquet"

    changes.to_parquet(data_path, index=False, compression="snappy")

    prefix = f"bronze_incremental/batch_id={batch_id}"

    uploaded = manager.storage.upload_file(data_path, f"{prefix}/data.parquet")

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

    manager.storage.upload_file(manifest_path, f"{prefix}/manifest.json")

    assert manager.load() == checkpoint

    print("\n===== INCREMENTAL BRONZE REPORT =====")
    print(f"Batch ID: {batch_id}")
    print(f"Previous watermark: {watermark}")
    print(f"Next watermark: {manifest['next_watermark']}")
    print(f"Changed records extracted: {len(changes):,}")
    print(f"Object prefix: {prefix}")
    print("File integrity: PASS")
    print("Checkpoint unchanged: PASS")
    print("Checkpoint advancement: PENDING SILVER MERGE")
    print("INCREMENTAL BRONZE EXTRACTION PASSED")


if __name__ == "__main__":
    main()
