import argparse
import sqlite3
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import functions as F

from src.utils.checkpoint import CheckpointManager
from src.utils.spark_session import create_spark_session

ROOT = Path(__file__).resolve().parents[1]

DATASETS = {
    "100k": {
        "orders": 100_000,
        "batch_id": "bdb82b597e15e740",
    },
    "1m": {
        "orders": 1_000_000,
        "batch_id": "72bde8093803ad57",
    },
}


def verify_count(name, dataframe, expected):
    actual = dataframe.count()

    if actual != expected:
        raise RuntimeError(f"{name}: expected {expected:,}, got {actual:,}")

    print(f"{name}: {actual:,} - PASS")


def verify(dataset):
    config = DATASETS[dataset]
    baseline = config["orders"]
    batch_id = config["batch_id"]

    manager = CheckpointManager()
    storage = manager.storage

    if storage.bucket != f"nexuslake-benchmark-{dataset}":
        raise RuntimeError("Benchmark bucket mismatch")

    hostname = urlparse(storage.client.meta.endpoint_url).hostname

    if hostname not in ("localhost", "127.0.0.1", "::1"):
        raise RuntimeError("Benchmark requires local storage")

    checkpoint = manager.load()

    assert checkpoint is not None
    assert checkpoint["last_batch_id"] == batch_id
    assert checkpoint["status"] == "success"

    db_path = ROOT / "data" / "benchmarks" / dataset / "raw" / "orders.db"

    with sqlite3.connect(
        f"{db_path.as_uri()}?mode=ro",
        uri=True,
    ) as connection:
        source_count = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        changed_rows = connection.execute(
            """
            SELECT
                order_id,
                customer_id,
                product_id,
                quantity,
                unit_price,
                total_amount,
                order_status,
                payment_method,
                order_date,
                updated_at
            FROM orders
            WHERE source_row_id BETWEEN 5001 AND 5500
               OR order_id > ?
            """,
            (baseline,),
        ).fetchall()

        pending = connection.execute(
            """
            SELECT COUNT(*)
            FROM orders
            WHERE datetime(updated_at) >= datetime(?)
              AND (
                  datetime(updated_at) > datetime(?)
                  OR source_row_id > ?
              )
            """,
            (
                checkpoint["last_updated_at"],
                checkpoint["last_updated_at"],
                checkpoint["last_source_row_id"],
            ),
        ).fetchone()[0]

    assert source_count == baseline + 1_500
    assert len(changed_rows) == 1_500
    assert pending == 0

    spark = create_spark_session("NexusLake-Incremental-Benchmark-Verification")

    try:
        orders = spark.table("nexuslake.silver.orders")
        customers = spark.table("nexuslake.silver.customers")
        products = spark.table("nexuslake.silver.products")
        quarantine = spark.table("nexuslake.quarantine.orders")

        print(f"\n===== {dataset.upper()} FINAL VERIFICATION =====")

        verify_count("Customers", customers, 10_000)
        verify_count("Products", products, 1_000)
        verify_count("Silver orders", orders, baseline + 600)
        verify_count("Quarantined orders", quarantine, 900)

        print("\n===== SOURCE RECONCILIATION =====")

        assert orders.count() + quarantine.count() == source_count

        print(f"Source orders: {source_count:,}")
        print("Source-to-lakehouse reconciliation: PASS")

        print("\n===== INCREMENTAL BUSINESS VALUES =====")

        columns = [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
            "order_status",
            "payment_method",
            "order_date",
            "updated_at",
        ]

        expected = spark.createDataFrame(changed_rows, columns)

        expected = expected.select(
            *[
                F.col(column).cast(orders.schema[column].dataType).alias(column)
                for column in columns
            ]
        )

        actual = orders.filter(F.col("_batch_id") == batch_id).select(*columns)

        verify_count("Changed Silver orders", actual, 1_500)

        assert expected.exceptAll(actual).count() == 0
        assert actual.exceptAll(expected).count() == 0

        verify_count(
            "Inserted orders",
            actual.filter(F.col("order_id") > baseline),
            1_000,
        )

        verify_count(
            "Updated orders",
            actual.filter(F.col("order_id") <= baseline),
            500,
        )

        print("Source and Silver business values: MATCH")

        print("\n===== DATA INTEGRITY =====")

        duplicate_count = orders.count() - orders.select("order_id").distinct().count()

        invalid_customers = orders.join(customers, "customer_id", "left_anti").count()

        invalid_products = orders.join(products, "product_id", "left_anti").count()

        assert duplicate_count == 0
        assert invalid_customers == 0
        assert invalid_products == 0

        print(f"Duplicate order IDs: {duplicate_count}")
        print(f"Invalid customer references: {invalid_customers}")
        print(f"Invalid product references: {invalid_products}")

        print("\n===== CHECKPOINT VERIFICATION =====")
        print(f"Committed batch: {batch_id}")
        print(f"Pending source records: {pending}")
        print("Checkpoint verification: PASS")

        print("\n===== ICEBERG SNAPSHOT HISTORY =====")

        snapshots = spark.sql("""
            SELECT
                committed_at,
                snapshot_id,
                operation
            FROM nexuslake.silver.orders.snapshots
            ORDER BY committed_at
        """)

        snapshots.show(truncate=False)

        snapshot_count = snapshots.count()

        assert snapshot_count == 2, f"Expected 2 snapshots, found {snapshot_count}"

        print(f"Snapshot count: {snapshot_count}")
        print("No additional replay snapshots: PASS")

        print("\nALL INCREMENTAL VERIFICATION CHECKS PASSED")

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(
        description="Verify incremental benchmark datasets"
    )

    parser.add_argument(
        "--dataset",
        choices=DATASETS,
        required=True,
    )

    args = parser.parse_args()
    verify(args.dataset)


if __name__ == "__main__":
    main()
