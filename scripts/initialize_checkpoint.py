import argparse
import os

from pyspark.sql import functions as F

from src.utils.checkpoint import CheckpointManager
from src.utils.spark_session import create_spark_session

BASELINE_BATCH = "34d008ba272b"


def main():
    parser = argparse.ArgumentParser(
        description="Initialize the incremental orders checkpoint"
    )
    parser.add_argument("--batch-id", default=BASELINE_BATCH)
    parser.add_argument("--expected-orders", type=int, default=100_500)
    args = parser.parse_args()

    manager = CheckpointManager()
    bucket = manager.storage.bucket

    benchmark_counts = {
        "nexuslake-benchmark-100k": 100_500,
        "nexuslake-benchmark-1m": 1_000_500,
    }

    if bucket in benchmark_counts:
        if args.expected_orders != benchmark_counts[bucket]:
            raise RuntimeError("Unexpected benchmark order count")

        if os.getenv("S3_BUCKET") != bucket:
            raise RuntimeError("Set the benchmark bucket explicitly")

    existing = manager.load()

    if existing:
        print("Checkpoint already exists:")
        print(existing)
        return

    spark = create_spark_session("NexusLake-Checkpoint-Initialization")

    try:
        path = f"s3a://{bucket}/bronze/batch_id={args.batch_id}/orders/data.parquet"

        orders = spark.read.parquet(path)
        actual_count = orders.count()

        if actual_count != args.expected_orders:
            raise RuntimeError(
                f"Expected {args.expected_orders:,} orders, found {actual_count:,}"
            )

        orders = orders.withColumn("updated_at", F.to_timestamp("updated_at"))

        if orders.filter(F.col("updated_at").isNull()).count():
            raise RuntimeError("Invalid source timestamps")

        latest = (
            orders.orderBy(
                F.desc("updated_at"),
                F.desc("source_row_id"),
            )
            .select(
                F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("watermark"),
                "source_row_id",
            )
            .first()
        )

        if latest is None:
            raise RuntimeError("Baseline dataset is empty")

        checkpoint = {
            "pipeline": "orders_incremental",
            "last_updated_at": latest["watermark"],
            "last_source_row_id": int(latest["source_row_id"]),
            "last_batch_id": args.batch_id,
            "status": "success",
        }

        manager.save(checkpoint)

        print("\n===== INITIAL CHECKPOINT =====")
        print(f"Bucket: {bucket}")
        print(f"Baseline orders: {actual_count:,}")

        for key, value in checkpoint.items():
            print(f"{key}: {value}")

        print("CHECKPOINT INITIALIZATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
