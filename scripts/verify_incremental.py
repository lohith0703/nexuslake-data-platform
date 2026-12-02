import sqlite3
from pathlib import Path

from pyspark.sql import functions as F

from src.utils.checkpoint import CheckpointManager
from src.utils.spark_session import create_spark_session

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "raw" / "orders.db"

BATCH_ID = "4a9f1b512f8dfc00"


def main():

    spark = create_spark_session("NexusLake-Incremental-Verification")

    try:
        orders = spark.table("nexuslake.silver.orders")

        quarantine = spark.table("nexuslake.quarantine.orders")

        customers = spark.table("nexuslake.silver.customers")

        products = spark.table("nexuslake.silver.products")

        print("\n===== FINAL TABLE COUNTS =====")

        expected = {
            "Customers": (customers, 10000),
            "Products": (products, 1000),
            "Silver orders": (orders, 100600),
            "Quarantined orders": (quarantine, 900),
        }

        for name, (df, count) in expected.items():
            actual = df.count()

            assert actual == count, f"{name}: expected {count}, got {actual}"

            print(f"{name}: {actual:,} - PASS")

        print("\n===== SOURCE RECONCILIATION =====")

        with sqlite3.connect(DB_PATH) as conn:
            source_count = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

            expected_updates = conn.execute("""
                SELECT order_id, order_status, updated_at
                FROM orders
                WHERE source_row_id BETWEEN 5001 AND 5500
            """).fetchall()

        assert source_count == 101500

        assert orders.count() + quarantine.count() == source_count

        print(f"Source orders: {source_count:,}")
        print("Source-to-lakehouse reconciliation: PASS")

        print("\n===== NEW ORDER VERIFICATION =====")

        new_orders = orders.filter(F.col("order_id") > 100000)

        assert new_orders.count() == 1000

        assert new_orders.filter(F.col("_batch_id") == BATCH_ID).count() == 1000

        print("New orders inserted: 1,000 - PASS")

        print("\n===== UPDATED ORDER VERIFICATION =====")

        source_updates = spark.createDataFrame(
            expected_updates, ["order_id", "order_status", "updated_at"]
        ).withColumn("updated_at", F.to_timestamp("updated_at"))

        silver_updates = orders.filter(
            F.col("source_row_id").between(5001, 5500)
        ).select("order_id", "order_status", "updated_at")

        assert silver_updates.count() == 500

        assert source_updates.exceptAll(silver_updates).count() == 0

        assert silver_updates.exceptAll(source_updates).count() == 0

        print("Existing orders updated: 500 - PASS")
        print("Updated source values match Silver: PASS")

        print("\n===== BATCH VERIFICATION =====")

        batch_count = orders.filter(F.col("_batch_id") == BATCH_ID).count()

        assert batch_count == 1500

        print(f"Incremental batch records: {batch_count:,}")

        print("\n===== DATA INTEGRITY =====")

        duplicate_count = orders.count() - orders.select("order_id").distinct().count()

        invalid_customers = orders.join(customers, "customer_id", "left_anti").count()

        invalid_products = orders.join(products, "product_id", "left_anti").count()

        assert duplicate_count == 0
        assert invalid_customers == 0
        assert invalid_products == 0

        print("Duplicate order IDs: 0")
        print("Invalid customer references: 0")
        print("Invalid product references: 0")

        print("\n===== CHECKPOINT VERIFICATION =====")

        checkpoint = CheckpointManager().load()

        assert checkpoint["last_batch_id"] == BATCH_ID
        assert checkpoint["status"] == "success"

        with sqlite3.connect(DB_PATH) as conn:
            pending = conn.execute(
                """
                SELECT COUNT(*)
                FROM orders
                WHERE datetime(updated_at) > datetime(?)
                OR (
                    datetime(updated_at) = datetime(?)
                    AND source_row_id > ?
                )
            """,
                (
                    checkpoint["last_updated_at"],
                    checkpoint["last_updated_at"],
                    checkpoint["last_source_row_id"],
                ),
            ).fetchone()[0]

        assert pending == 0

        print("Committed batch checkpoint: PASS")
        print("Pending source records: 0")

        print("\n===== ICEBERG SNAPSHOT HISTORY =====")

        spark.sql("""
            SELECT
                committed_at,
                snapshot_id,
                operation
            FROM nexuslake.silver.orders.snapshots
            ORDER BY committed_at
        """).show(truncate=False)

        print("\n===== MONTHLY ORDER DISTRIBUTION =====")

        orders.groupBy("order_month").count().orderBy("order_month").show(
            30, truncate=False
        )

        print("\n" + "=" * 55)
        print("ALL INCREMENTAL VERIFICATION CHECKS PASSED")
        print("=" * 55)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
