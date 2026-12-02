import json
from datetime import UTC, datetime
from pathlib import Path

from src.utils.spark_session import create_spark_session

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "data/reports"


def main():
    REPORTS.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session("NexusLakeQualityReport")

    try:
        orders = spark.table("nexuslake.silver.orders")
        quarantine = spark.table("nexuslake.quarantine.orders")

        accepted = orders.count()
        rejected = quarantine.count()
        total = accepted + rejected

        reasons = {
            row["_rejection_reason"]: row["count"]
            for row in quarantine.groupBy("_rejection_reason").count().collect()
        }

        report = {
            "generated_at": datetime.now(UTC).isoformat(),
            "total_orders": total,
            "accepted_orders": accepted,
            "rejected_orders": rejected,
            "quality_score": round(accepted / total * 100, 2) if total else 0,
            "duplicate_order_ids": (
                accepted - orders.select("order_id").distinct().count()
            ),
            "customers": spark.table("nexuslake.silver.customers").count(),
            "products": spark.table("nexuslake.silver.products").count(),
            "rejection_reasons": reasons,
        }

        quarantine.toPandas().to_parquet(
            REPORTS / "quarantine.parquet",
            index=False,
        )

        temporary = REPORTS / "quality_report.tmp"
        temporary.write_text(json.dumps(report, indent=2))
        temporary.replace(REPORTS / "quality_report.json")

        print(json.dumps(report, indent=2))
        print("Quality report exported successfully")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
