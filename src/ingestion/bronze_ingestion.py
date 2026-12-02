import json
import logging
import sqlite3
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"
BRONZE_DIR = ROOT / "data" / "bronze"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("nexuslake.ingestion")


def extract_customers():
    logger.info("Extracting customers from CSV")

    return pd.read_csv(
        RAW_DIR / "customers.csv"
    )


def extract_products():
    logger.info("Extracting products from JSON")

    return pd.read_json(
        RAW_DIR / "products.json"
    )


def extract_orders():
    logger.info("Extracting orders from SQLite")

    connection = sqlite3.connect(
        RAW_DIR / "orders.db"
    )

    try:
        return pd.read_sql_query(
            "SELECT * FROM orders",
            connection
        )
    finally:
        connection.close()


def add_metadata(df, source, batch_id, timestamp):
    df = df.copy()

    df["_source_system"] = source
    df["_batch_id"] = batch_id
    df["_ingested_at"] = timestamp

    return df


def write_bronze(df, dataset, batch_dir):
    output_dir = batch_dir / dataset
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / "data.parquet"

    df.to_parquet(
        output_path,
        engine="pyarrow",
        compression="snappy",
        index=False
    )

    logger.info(
        "%s: %s records written to Bronze",
        dataset,
        f"{len(df):,}"
    )

    return {
        "dataset": dataset,
        "records": len(df),
        "file": str(output_path.relative_to(ROOT)),
        "size_bytes": output_path.stat().st_size
    }


def run_ingestion():
    start_time = time.perf_counter()

    batch_id = uuid.uuid4().hex[:12]

    timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    batch_dir = BRONZE_DIR / f"batch_id={batch_id}"
    batch_dir.mkdir(parents=True, exist_ok=False)

    logger.info("Starting ingestion batch: %s", batch_id)

    sources = [
        ("customers", "csv", extract_customers),
        ("products", "json", extract_products),
        ("orders", "sqlite", extract_orders)
    ]

    results = []

    try:
        for dataset, source, extractor in sources:
            df = extractor()

            df = add_metadata(
                df, source, batch_id, timestamp
            )

            result = write_bronze(
                df, dataset, batch_dir
            )

            results.append(result)

    except Exception:
        logger.exception("Ingestion batch failed")
        raise

    duration = round(
        time.perf_counter() - start_time, 3
    )

    manifest = {
        "batch_id": batch_id,
        "ingested_at": timestamp,
        "status": "success",
        "datasets": results,
        "total_records": sum(
            item["records"] for item in results
        ),
        "duration_seconds": duration
    }

    manifest_path = batch_dir / "manifest.json"

    with manifest_path.open("w") as file:
        json.dump(manifest, file, indent=2)

    logger.info(
        "Ingestion completed: %s records in %.3f seconds",
        f"{manifest['total_records']:,}",
        duration
    )

    return manifest


if __name__ == "__main__":
    run_ingestion()
