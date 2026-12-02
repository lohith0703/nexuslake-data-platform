import json
import time
import logging

from pyspark.sql import functions as F

from src.storage.s3_client import S3Storage
from src.utils.spark_session import create_spark_session
from src.quality.order_quality import validate_orders


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("nexuslake.silver")


def get_latest_bronze_batch(storage):

    objects = storage.list_objects("bronze/")

    manifests = [
        obj for obj in objects
        if obj["Key"].endswith("/manifest.json")
    ]

    if not manifests:
        raise RuntimeError(
            "No completed Bronze batches found in S3"
        )

    latest = max(
        manifests,
        key=lambda obj: obj["LastModified"]
    )

    response = storage.client.get_object(
        Bucket=storage.bucket,
        Key=latest["Key"]
    )

    try:
        manifest = json.loads(response["Body"].read())
    finally:
        response["Body"].close()

    if manifest["status"] != "success":
        raise RuntimeError("Bronze batch is not successful")

    return manifest


def write_iceberg(df, table, partition_column=None):

    writer = (
        df.writeTo(table)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
    )

    if partition_column:
        writer = writer.partitionedBy(
            F.col(partition_column)
        )

    writer.createOrReplace()

    logger.info("Iceberg table written: %s", table)


def main():

    start = time.perf_counter()

    storage = S3Storage()
    manifest = get_latest_bronze_batch(storage)

    batch_id = manifest["batch_id"]
    bucket = storage.bucket

    prefix = f"s3a://{bucket}/bronze/batch_id={batch_id}"

    spark = create_spark_session(
        "NexusLake-Silver-Pipeline"
    )

    try:
        logger.info("Processing batch: %s", batch_id)

        customers = spark.read.parquet(
            f"{prefix}/customers/data.parquet"
        )

        products = spark.read.parquet(
            f"{prefix}/products/data.parquet"
        )

        orders = spark.read.parquet(
            f"{prefix}/orders/data.parquet"
        )

        customers = (
            customers
            .withColumn(
                "customer_id",
                F.col("customer_id").cast("long")
            )
            .withColumn(
                "created_at",
                F.to_date("created_at")
            )
        )

        products = (
            products
            .withColumn(
                "product_id",
                F.col("product_id").cast("long")
            )
            .withColumn(
                "price",
                F.col("price").cast("decimal(12,2)")
            )
        )

        orders = (
            orders
            .withColumn(
                "customer_id",
                F.col("customer_id").cast("long")
            )
            .withColumn(
                "product_id",
                F.col("product_id").cast("long")
            )
            .withColumn(
                "order_date",
                F.to_timestamp("order_date")
            )
            .withColumn(
                "updated_at",
                F.to_timestamp("updated_at")
            )
        )

        customer_count = customers.count()
        product_count = products.count()
        raw_order_count = orders.count()

        validated = validate_orders(
            orders, customers, products
        ).cache()

        clean_orders = (
            validated
            .filter(F.col("_quality_status") == "PASS")
            .drop("_rejection_reason")
            .withColumn(
                "unit_price",
                F.col("unit_price").cast("decimal(12,2)")
            )
            .withColumn(
                "total_amount",
                F.col("total_amount").cast("decimal(14,2)")
            )
            .withColumn(
                "order_month",
                F.date_format("order_date", "yyyy-MM")
            )
        )

        rejected_orders = validated.filter(
            F.col("_quality_status") == "FAIL"
        )

        clean_count = clean_orders.count()
        rejected_count = rejected_orders.count()

        assert raw_order_count == clean_count + rejected_count

        assert (
            clean_orders.select("order_id").distinct().count()
            == clean_count
        )

        spark.sql(
            "CREATE NAMESPACE IF NOT EXISTS nexuslake.silver"
        )

        spark.sql(
            "CREATE NAMESPACE IF NOT EXISTS nexuslake.quarantine"
        )

        write_iceberg(
            customers,
            "nexuslake.silver.customers"
        )

        write_iceberg(
            products,
            "nexuslake.silver.products"
        )

        write_iceberg(
            clean_orders,
            "nexuslake.silver.orders",
            "order_month"
        )

        write_iceberg(
            rejected_orders,
            "nexuslake.quarantine.orders"
        )

        quality_summary = (
            rejected_orders
            .groupBy("_rejection_reason")
            .count()
            .orderBy(F.desc("count"))
        )

        print("\n===== DATA QUALITY REPORT =====")
        quality_summary.show(truncate=False)

        expected_tables = {
            "nexuslake.silver.customers": customer_count,
            "nexuslake.silver.products": product_count,
            "nexuslake.silver.orders": clean_count,
            "nexuslake.quarantine.orders": rejected_count
        }

        for table, expected in expected_tables.items():
            actual = spark.table(table).count()
            assert actual == expected, f"Count mismatch: {table}"
            print(f"{table}: {actual:,} - PASS")

        duration = round(
            time.perf_counter() - start, 2
        )

        quality_rate = (
            clean_count / raw_order_count * 100
            if raw_order_count else 0
        )

        print("\n" + "=" * 55)
        print("NEXUSLAKE - SILVER PIPELINE REPORT")
        print("=" * 55)
        print(f"Batch ID: {batch_id}")
        print(f"Customers: {customer_count:,}")
        print(f"Products: {product_count:,}")
        print(f"Raw orders: {raw_order_count:,}")
        print(f"Clean orders: {clean_count:,}")
        print(f"Quarantined orders: {rejected_count:,}")
        print(f"Order quality pass rate: {quality_rate:.2f}%")
        print(f"Processing time: {duration} seconds")
        print("SILVER PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 55)

        validated.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
