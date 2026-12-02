import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DEMO_DIR = ROOT / "dashboard" / "assets" / "demo"
REPORT_DIR = ROOT / "data" / "reports"
AIRFLOW_DB = Path.home() / "nexuslake-airflow" / "airflow.db"


def export_quality():
    report = json.loads((REPORT_DIR / "quality_report.json").read_text())

    quarantine = pd.read_parquet(REPORT_DIR / "quarantine.parquet")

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
        "_rejection_reason",
        "_quality_status",
    ]

    quarantine = quarantine[[col for col in columns if col in quarantine.columns]]

    quarantine.to_parquet(
        DEMO_DIR / "quarantine.parquet",
        index=False,
    )

    (DEMO_DIR / "quality_report.json").write_text(json.dumps(report, indent=2))

    print(f"Quarantined records exported: {len(quarantine):,}")


def export_pipeline():
    with closing(
        sqlite3.connect(
            f"file:{AIRFLOW_DB}?mode=ro",
            uri=True,
        )
    ) as connection:
        runs = pd.read_sql_query(
            """
            SELECT run_id, state, start_date,
                   end_date, run_type
            FROM dag_run
            WHERE dag_id = ?
            ORDER BY id DESC
            LIMIT 100
            """,
            connection,
            params=("nexuslake_pipeline",),
        )

        tasks = pd.read_sql_query(
            """
            SELECT run_id, task_id, state,
                   start_date, end_date,
                   duration, try_number
            FROM task_instance
            WHERE dag_id = ?
            ORDER BY start_date, task_id
            """,
            connection,
            params=("nexuslake_pipeline",),
        )

    tasks = tasks[tasks["run_id"].isin(runs["run_id"])]

    for frame in (runs, tasks):
        for column in ("start_date", "end_date"):
            frame[column] = pd.to_datetime(
                frame[column],
                utc=True,
                format="mixed",
                errors="coerce",
            )

    runs["duration_seconds"] = (
        runs["end_date"] - runs["start_date"]
    ).dt.total_seconds()

    runs.to_parquet(
        DEMO_DIR / "pipeline_runs.parquet",
        index=False,
    )

    tasks.to_parquet(
        DEMO_DIR / "pipeline_tasks.parquet",
        index=False,
    )

    print(f"Pipeline runs exported: {len(runs)}")
    print(f"Pipeline tasks exported: {len(tasks)}")


def main():
    DEMO_DIR.mkdir(parents=True, exist_ok=True)

    export_quality()
    export_pipeline()

    print("\nOPERATIONAL SNAPSHOT EXPORT COMPLETED")


if __name__ == "__main__":
    main()
