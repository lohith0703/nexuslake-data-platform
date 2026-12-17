import argparse
import json
import logging
import sqlite3
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"
BRONZE_DIR = ROOT / "data" / "bronze"
CHUNK_SIZE = 50_000

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("nexuslake.ingestion")


def extract_customers(raw_dir=RAW_DIR):
    logger.info("Extracting customers from CSV")
    return pd.read_csv(raw_dir / "customers.csv")


def extract_products(raw_dir=RAW_DIR):
    logger.info("Extracting products from JSON")
    return pd.read_json(raw_dir / "products.json")


def extract_orders(raw_dir=RAW_DIR):
    path = raw_dir / "orders.db"

    with sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True) as connection:
        return pd.read_sql_query("SELECT * FROM orders", connection)


def add_metadata(df, source, batch_id, timestamp):
    df = df.copy()
    df["_source_system"] = source
    df["_batch_id"] = batch_id
    df["_ingested_at"] = timestamp

    return df


def dataset_result(dataset, records, output_path):
    return {
        "dataset": dataset,
        "records": records,
        "file": str(output_path.relative_to(ROOT)),
        "size_bytes": output_path.stat().st_size,
    }


def write_bronze(df, dataset, batch_dir):
    output_dir = batch_dir / dataset
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / "data.parquet"

    df.to_parquet(
        output_path,
        engine="pyarrow",
        compression="snappy",
        index=False,
    )

    logger.info(
        "%s: %s records written to Bronze",
        dataset,
        f"{len(df):,}",
    )

    return dataset_result(dataset, len(df), output_path)


def write_orders(raw_dir, batch_dir, batch_id, timestamp, chunk_size):
    output_dir = batch_dir / "orders"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / "data.parquet"
    source_path = raw_dir / "orders.db"

    connection = sqlite3.connect(
        f"{source_path.as_uri()}?mode=ro",
        uri=True,
    )

    writer = None
    total_records = 0
    chunk_count = 0

    try:
        connection.execute("BEGIN")

        expected_records = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[
            0
        ]

        chunks = pd.read_sql_query(
            "SELECT * FROM orders ORDER BY source_row_id",
            connection,
            chunksize=chunk_size,
        )

        for chunk in chunks:
            chunk["customer_id"] = chunk["customer_id"].astype("float64")

            chunk = add_metadata(
                chunk,
                "sqlite",
                batch_id,
                timestamp,
            )

            table = pa.Table.from_pandas(
                chunk,
                preserve_index=False,
            )

            if writer is None:
                writer = pq.ParquetWriter(
                    output_path,
                    table.schema,
                    compression="snappy",
                )

            writer.write_table(table)

            total_records += len(chunk)
            chunk_count += 1

            logger.info(
                "Orders chunk %s: %s/%s records",
                chunk_count,
                f"{total_records:,}",
                f"{expected_records:,}",
            )

        if total_records != expected_records:
            raise RuntimeError(
                f"Order count mismatch: "
                f"expected {expected_records}, got {total_records}"
            )

    finally:
        if writer is not None:
            writer.close()

        connection.close()

    if not output_path.exists():
        raise RuntimeError("No orders Parquet file was created")

    parquet_records = pq.ParquetFile(output_path).metadata.num_rows

    if parquet_records != total_records:
        raise RuntimeError("Parquet record count mismatch")

    logger.info(
        "orders: %s records written across %s chunks",
        f"{total_records:,}",
        chunk_count,
    )

    return dataset_result("orders", total_records, output_path)


def run_ingestion(
    raw_dir=RAW_DIR,
    bronze_dir=BRONZE_DIR,
    chunk_size=CHUNK_SIZE,
):
    raw_dir = Path(raw_dir).resolve()
    bronze_dir = Path(bronze_dir).resolve()

    if chunk_size < 1:
        raise ValueError("Chunk size must be positive")

    if not bronze_dir.is_relative_to(ROOT):
        raise ValueError("Bronze directory must be inside the project")

    for name in ("customers.csv", "products.json", "orders.db"):
        if not (raw_dir / name).is_file():
            raise FileNotFoundError(raw_dir / name)

    start_time = time.perf_counter()
    batch_id = uuid.uuid4().hex[:12]
    timestamp = datetime.now(UTC).isoformat()

    batch_dir = bronze_dir / f"batch_id={batch_id}"
    batch_dir.mkdir(parents=True, exist_ok=False)

    logger.info("Starting ingestion batch: %s", batch_id)

    results = []

    try:
        customers = add_metadata(
            extract_customers(raw_dir),
            "csv",
            batch_id,
            timestamp,
        )

        results.append(write_bronze(customers, "customers", batch_dir))

        products = add_metadata(
            extract_products(raw_dir),
            "json",
            batch_id,
            timestamp,
        )

        results.append(write_bronze(products, "products", batch_dir))

        results.append(
            write_orders(
                raw_dir,
                batch_dir,
                batch_id,
                timestamp,
                chunk_size,
            )
        )

    except Exception:
        logger.exception("Ingestion batch failed")
        raise

    duration = round(time.perf_counter() - start_time, 3)

    manifest = {
        "batch_id": batch_id,
        "ingested_at": timestamp,
        "status": "success",
        "datasets": results,
        "total_records": sum(item["records"] for item in results),
        "duration_seconds": duration,
    }

    manifest_path = batch_dir / "manifest.json"

    with manifest_path.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, indent=2)

    logger.info(
        "Ingestion completed: %s records in %.3f seconds",
        f"{manifest['total_records']:,}",
        duration,
    )

    return manifest


def main():
    parser = argparse.ArgumentParser(
        description="Extract source datasets into Bronze Parquet"
    )

    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--chunk-size", type=int, default=CHUNK_SIZE)

    args = parser.parse_args()

    if args.chunk_size < 1:
        parser.error("--chunk-size must be positive")

    run_ingestion(
        raw_dir=args.raw_dir,
        bronze_dir=args.bronze_dir,
        chunk_size=args.chunk_size,
    )


if __name__ == "__main__":
    main()
