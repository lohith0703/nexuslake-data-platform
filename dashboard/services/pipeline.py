import os
import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard.services.settings import DEMO_DIR, IS_DEMO

DAG_ID = "nexuslake_pipeline"

DB_PATH = Path(
    os.getenv(
        "NEXUSLAKE_AIRFLOW_DB",
        str(Path.home() / "nexuslake-airflow/airflow.db"),
    )
).expanduser()


def read_metadata(sql, params=()):
    if not DB_PATH.is_file():
        raise FileNotFoundError("Airflow metadata database not found")

    uri = DB_PATH.resolve().as_uri() + "?mode=ro"

    with sqlite3.connect(uri, uri=True, timeout=5) as connection:
        return pd.read_sql_query(sql, connection, params=params)


@st.cache_data(ttl=15, show_spinner=False)
def get_runs():

    if IS_DEMO:
        return pd.read_parquet(DEMO_DIR / "pipeline_runs.parquet")

    runs = read_metadata(
        """
        SELECT
            run_id,
            state,
            start_date,
            end_date,
            run_type
        FROM dag_run
        WHERE dag_id = ?
        ORDER BY id DESC
        LIMIT 100
        """,
        (DAG_ID,),
    )

    for column in ("start_date", "end_date"):
        runs[column] = pd.to_datetime(runs[column], errors="coerce", utc=True)

    runs["duration_seconds"] = (
        runs["end_date"] - runs["start_date"]
    ).dt.total_seconds()

    return runs


@st.cache_data(ttl=15, show_spinner=False)
def get_tasks(run_id):

    if IS_DEMO:
        tasks = pd.read_parquet(DEMO_DIR / "pipeline_tasks.parquet")
        return (
            tasks.loc[tasks["run_id"] == run_id]
            .drop(columns=["run_id"])
            .reset_index(drop=True)
        )

    return read_metadata(
        """
        SELECT
            task_id,
            state,
            start_date,
            end_date,
            duration,
            try_number
        FROM task_instance
        WHERE dag_id = ?
          AND run_id = ?
        ORDER BY start_date, task_id
        """,
        (DAG_ID, run_id),
    )
