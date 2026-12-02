import argparse
import hashlib
import json
import time

from pyspark.sql import functions as F

from src.quality.order_quality import validate_orders
from src.utils.checkpoint import CheckpointManager
from src.utils.spark_session import create_spark_session

TARGET = "nexuslake.silver.orders"


def read_object(storage, key):

    response = storage.client.get_object(Bucket=storage.bucket, Key=key)

    try:
        return response["Body"].read()
    finally:
        response["Body"].close()


def main(batch_id, fail_after_merge=False):

    start = time.perf_counter()

    manager = CheckpointManager()
    storage = manager.storage
    checkpoint = manager.load()

    if not checkpoint:
        raise RuntimeError("Checkpoint not initialized")

    prefix = f"bronze_incremental/batch_id={batch_id}"

    manifest = json.loads(read_object(storage, f"{prefix}/manifest.json"))

    assert manifest["batch_id"] == batch_id
    assert manifest["status"] == "ready"
    assert manifest["dataset"] == "orders"
    assert manifest["data_key"] == f"{prefix}/data.parquet"

    if checkpoint["last_batch_id"] == batch_id:
        print("Batch already committed")
        print("Replay skipped successfully")
        return

    current_boundary = (checkpoint["last_updated_at"], checkpoint["last_source_row_id"])

    expected_boundary = (
        manifest["previous_watermark"],
        manifest["previous_source_row_id"],
    )

    if current_boundary != expected_boundary:
        raise RuntimeError("Batch does not match current checkpoint")

    payload = read_object(storage, manifest["data_key"])

    checksum = hashlib.sha256(payload).hexdigest()

    assert checksum == manifest["sha256"]

    print("Bronze checksum verification: PASS")

    spark = create_spark_session("NexusLake-Incremental-Silver")

    try:
        changes = spark.read.parquet(f"s3a://{storage.bucket}/{manifest['data_key']}")

        changes = (
            changes.withColumn("customer_id", F.col("customer_id").cast("long"))
            .withColumn("product_id", F.col("product_id").cast("long"))
            .withColumn("order_date", F.to_timestamp("order_date"))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
            .withColumn("_ingested_at", F.lit(manifest["next_watermark"]))
        )

        assert changes.count() == manifest["records"]

        customers = spark.table("nexuslake.silver.customers")

        products = spark.table("nexuslake.silver.products")

        validated = validate_orders(changes, customers, products).cache()

        rejected_count = validated.filter(F.col("_quality_status") == "FAIL").count()

        if rejected_count:
            validated.filter(F.col("_quality_status") == "FAIL").show(
                10, truncate=False
            )

            raise RuntimeError(
                f"Incremental quality gate failed: {rejected_count} invalid records"
            )

        clean = (
            validated.drop("_rejection_reason")
            .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
            .withColumn("total_amount", F.col("total_amount").cast("decimal(14,2)"))
            .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        )

        target = spark.table(TARGET)

        before_count = target.count()

        # Align incoming columns with the target schema.
        clean = clean.select(*target.columns).cache()

        assert clean.count() == manifest["records"]

        assert clean.select("order_id").distinct().count() == clean.count()

        incoming_ids = clean.select("order_id")

        new_count = incoming_ids.join(
            target.select("order_id"), "order_id", "left_anti"
        ).count()

        newer_count = (
            clean.alias("s")
            .join(target.alias("t"), F.col("s.order_id") == F.col("t.order_id"))
            .filter(F.col("s.updated_at") > F.col("t.updated_at"))
            .count()
        )

        clean.createOrReplaceTempView("incoming_orders")

        update_columns = [column for column in target.columns if column != "order_id"]

        assignments = ",\n".join(
            f"t.`{column}` = s.`{column}`" for column in update_columns
        )

        insert_columns = ", ".join(f"`{column}`" for column in target.columns)

        insert_values = ", ".join(f"s.`{column}`" for column in target.columns)

        if new_count or newer_count:
            spark.sql(f"""
                MERGE INTO {TARGET} AS t
                USING incoming_orders AS s
                ON t.order_id = s.order_id

                WHEN MATCHED
                    AND s.updated_at > t.updated_at
                THEN UPDATE SET
                    {assignments}

                WHEN NOT MATCHED
                THEN INSERT ({insert_columns})
                VALUES ({insert_values})
            """)

            print("Iceberg MERGE executed successfully")

        else:
            print("No new or newer rows to merge")

        spark.catalog.refreshTable(TARGET)

        result = spark.table(TARGET)

        after_count = result.count()

        assert after_count == before_count + new_count

        assert result.select("order_id").distinct().count() == after_count

        # Verify incoming business values against Silver.
        business_columns = [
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

        affected = result.join(incoming_ids, "order_id", "inner").select(
            *business_columns
        )

        expected = clean.select(*business_columns)

        assert expected.exceptAll(affected).count() == 0
        assert affected.exceptAll(expected).count() == 0

        print("Silver reconciliation: PASS")
        print("Duplicate order IDs: 0")
        print("Incoming business values verified: PASS")

        if fail_after_merge:
            raise RuntimeError("SIMULATED FAILURE AFTER MERGE BEFORE CHECKPOINT")

        manager.save(
            {
                "pipeline": "orders_incremental",
                "last_updated_at": manifest["next_watermark"],
                "last_source_row_id": manifest["next_source_row_id"],
                "last_batch_id": batch_id,
                "status": "success",
            }
        )

        duration = round(time.perf_counter() - start, 2)

        print("\n" + "=" * 55)
        print("NEXUSLAKE - INCREMENTAL SILVER REPORT")
        print("=" * 55)
        print(f"Batch ID: {batch_id}")
        print(f"Incoming records: {manifest['records']:,}")
        print(f"Silver rows before: {before_count:,}")
        print(f"Inserted orders: {new_count:,}")
        print(f"Updated orders: {newer_count:,}")
        print(f"Silver rows after: {after_count:,}")
        print(f"Rejected records: {rejected_count:,}")
        print("Duplicate order IDs: 0")
        print(f"Processing time: {duration} seconds")
        print("Checkpoint advancement: SUCCESS")
        print("INCREMENTAL SILVER MERGE PASSED")
        print("=" * 55)

        clean.unpersist()
        validated.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--batch-id", required=True)

    parser.add_argument("--fail-after-merge", action="store_true")

    args = parser.parse_args()

    main(args.batch_id, args.fail_after_merge)
