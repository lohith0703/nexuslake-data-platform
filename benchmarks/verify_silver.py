import argparse
import os
from urllib.parse import urlparse

from pyspark.sql import functions as F

from src.utils.spark_session import create_spark_session

EXPECTED_REJECTIONS = {
    "DUPLICATE_ORDER": 500,
    "MISSING_CUSTOMER_ID": 200,
    "INVALID_TOTAL_AMOUNT": 100,
    "INVALID_PRODUCT_ID": 100,
}


def verify_count(spark, table, expected):
    actual = spark.table(table).count()

    if actual != expected:
        raise RuntimeError(f"{table}: expected {expected:,}, got {actual:,}")

    print(f"{table}: {actual:,} - PASS")


def verify_lakehouse(spark, order_count):
    raw_count = order_count + 500
    rejected_count = sum(EXPECTED_REJECTIONS.values())
    clean_count = raw_count - rejected_count

    expected_tables = {
        "nexuslake.silver.customers": 10_000,
        "nexuslake.silver.products": 1_000,
        "nexuslake.silver.orders": clean_count,
        "nexuslake.quarantine.orders": rejected_count,
    }

    print("\nTable verification")

    for table, expected in expected_tables.items():
        verify_count(spark, table, expected)

    clean = spark.table("nexuslake.silver.orders")
    rejected = spark.table("nexuslake.quarantine.orders")
    customers = spark.table("nexuslake.silver.customers")
    products = spark.table("nexuslake.silver.products")

    stats = clean.agg(
        F.count("*").alias("records"),
        F.countDistinct("order_id").alias("unique_orders"),
    ).first()

    duplicate_count = stats["records"] - stats["unique_orders"]

    invalid_customers = clean.join(
        customers.select("customer_id"),
        "customer_id",
        "left_anti",
    ).count()

    invalid_products = clean.join(
        products.select("product_id"),
        "product_id",
        "left_anti",
    ).count()

    actual_rejected = rejected.count()

    if stats["records"] + actual_rejected != raw_count:
        raise RuntimeError("Order reconciliation failed")

    if duplicate_count:
        raise RuntimeError("Duplicate Silver order IDs found")

    if invalid_customers or invalid_products:
        raise RuntimeError("Referential integrity check failed")

    reasons = {
        row["_rejection_reason"]: row["count"]
        for row in rejected.groupBy("_rejection_reason").count().collect()
    }

    if reasons != EXPECTED_REJECTIONS:
        raise RuntimeError(f"Unexpected quarantine counts: {reasons}")

    print("\nQuarantine verification")

    for reason, count in sorted(reasons.items()):
        print(f"{reason}: {count:,} - PASS")

    print("\nIceberg snapshot verification")

    for table in expected_tables:
        snapshots = spark.sql(
            f"SELECT COUNT(*) AS snapshots FROM {table}.snapshots"
        ).first()["snapshots"]

        if snapshots < 1:
            raise RuntimeError(f"No Iceberg snapshots: {table}")

        print(f"{table}: {snapshots} snapshot(s) - PASS")

    print("\nMonthly order distribution")

    clean.groupBy("order_month").count().orderBy("order_month").show(12, truncate=False)

    quality_rate = clean_count / raw_count * 100

    print("\nBenchmark verification summary")
    print(f"Bucket: {os.environ['S3_BUCKET']}")
    print(f"Raw orders: {raw_count:,}")
    print(f"Clean orders: {clean_count:,}")
    print(f"Quarantined orders: {actual_rejected:,}")
    print(f"Duplicate Silver orders: {duplicate_count}")
    print(f"Invalid customer references: {invalid_customers}")
    print(f"Invalid product references: {invalid_products}")
    print(f"Quality pass rate: {quality_rate:.4f}%")
    print("Record reconciliation: PASS")
    print("Injected anomaly reconciliation: PASS")
    print("ALL BENCHMARK VERIFICATION CHECKS PASSED")


def main():
    parser = argparse.ArgumentParser(description="Verify NexusLake benchmark tables")

    parser.add_argument(
        "--orders",
        type=int,
        choices=[100_000, 1_000_000],
        required=True,
    )

    args = parser.parse_args()

    expected_bucket = {
        100_000: "nexuslake-benchmark-100k",
        1_000_000: "nexuslake-benchmark-1m",
    }[args.orders]

    if os.getenv("S3_BUCKET") != expected_bucket:
        parser.error(f"S3_BUCKET must be {expected_bucket}")

    endpoint = urlparse(os.environ["S3_ENDPOINT_URL"])

    if endpoint.hostname not in ("localhost", "127.0.0.1", "::1"):
        parser.error("Benchmark requires local object storage")

    spark = create_spark_session("NexusLake-Benchmark-Verification")

    try:
        verify_lakehouse(spark, args.orders)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
