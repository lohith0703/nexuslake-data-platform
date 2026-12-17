from urllib.parse import urlparse

from src.storage.s3_client import S3Storage
from src.utils.spark_session import create_spark_session

FULL_BUCKET = "nexuslake-benchmark-compare-full"
INCREMENTAL_BUCKET = "nexuslake-benchmark-compare-incremental"

BUSINESS_COLUMNS = [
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
    "order_month",
]


def compare(name, full, incremental, expected_count):
    full_count = full.count()
    incremental_count = incremental.count()

    missing = full.exceptAll(incremental).count()
    unexpected = incremental.exceptAll(full).count()

    print(f"\n===== {name.upper()} =====")
    print(f"Full refresh records: {full_count:,}")
    print(f"Incremental records: {incremental_count:,}")
    print(f"Missing records: {missing:,}")
    print(f"Unexpected records: {unexpected:,}")

    assert full_count == expected_count
    assert incremental_count == expected_count
    assert missing == 0
    assert unexpected == 0

    print("Business data equivalence: PASS")


def main():
    storage = S3Storage()

    if storage.bucket != INCREMENTAL_BUCKET:
        raise RuntimeError("Unexpected benchmark bucket")

    hostname = urlparse(storage.client.meta.endpoint_url).hostname

    if hostname not in ("localhost", "127.0.0.1", "::1"):
        raise RuntimeError("Only local storage is permitted")

    spark = create_spark_session("NexusLake-Benchmark-Comparison")

    try:
        spark.conf.set(
            "spark.sql.catalog.full_refresh",
            "org.apache.iceberg.spark.SparkCatalog",
        )

        spark.conf.set(
            "spark.sql.catalog.full_refresh.type",
            "hadoop",
        )

        spark.conf.set(
            "spark.sql.catalog.full_refresh.warehouse",
            f"s3a://{FULL_BUCKET}/warehouse",
        )

        full_orders = spark.table("full_refresh.silver.orders").select(
            *BUSINESS_COLUMNS
        )

        incremental_orders = spark.table("nexuslake.silver.orders").select(
            *BUSINESS_COLUMNS
        )

        compare(
            "Silver orders",
            full_orders,
            incremental_orders,
            1_000_600,
        )

        for table, count in (
            ("customers", 10_000),
            ("products", 1_000),
        ):
            full = spark.table(f"full_refresh.silver.{table}")

            incremental = spark.table(f"nexuslake.silver.{table}")

            columns = [column for column in full.columns if not column.startswith("_")]

            compare(
                table,
                full.select(*columns),
                incremental.select(*columns),
                count,
            )

        quarantine_columns = [
            "source_row_id",
            "order_id",
            "_rejection_reason",
        ]

        compare(
            "Quarantine records",
            spark.table("full_refresh.quarantine.orders").select(*quarantine_columns),
            spark.table("nexuslake.quarantine.orders").select(*quarantine_columns),
            900,
        )

        print("\nALL COMPARISON CHECKS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
