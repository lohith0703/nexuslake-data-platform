from pyspark.sql import functions as F

from src.utils.checkpoint import CheckpointManager
from src.utils.spark_session import create_spark_session

BASELINE_BATCH = "34d008ba272b"


def main():

    manager = CheckpointManager()

    existing = manager.load()

    if existing:
        print("Checkpoint already exists:")
        print(existing)
        return

    spark = create_spark_session("NexusLake-Checkpoint-Initialization")

    try:
        bucket = manager.storage.bucket

        orders = spark.read.parquet(
            f"s3a://{bucket}/bronze/batch_id={BASELINE_BATCH}/orders/data.parquet"
        )

        assert orders.count() == 100500

        latest = (
            orders.withColumn("updated_at", F.to_timestamp("updated_at"))
            .orderBy(F.desc("updated_at"), F.desc("source_row_id"))
            .select(
                F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("watermark"),
                "source_row_id",
            )
            .first()
        )

        checkpoint = {
            "pipeline": "orders_incremental",
            "last_updated_at": latest["watermark"],
            "last_source_row_id": int(latest["source_row_id"]),
            "last_batch_id": BASELINE_BATCH,
            "status": "success",
        }

        manager.save(checkpoint)

        print("\n===== INITIAL CHECKPOINT =====")

        for key, value in checkpoint.items():
            print(f"{key}: {value}")

        print("CHECKPOINT INITIALIZATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
