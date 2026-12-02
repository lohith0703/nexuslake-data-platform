import shlex
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = Path(__file__).resolve().parents[2]
ENVS = Path(sys.prefix).parent

PYTHON = ENVS / "nexuslake/bin/python"
DBT = ENVS / "nexuslake-dbt/bin/dbt"
DBT_PROJECT = ROOT / "warehouse/dbt"

SPARK_ENV = {
    "PYSPARK_PYTHON": str(PYTHON),
    "PYSPARK_DRIVER_PYTHON": str(PYTHON),
}

default_args = {
    "owner": "nexuslake",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}

with DAG(
    dag_id="nexuslake_pipeline",
    description="Incremental lakehouse and warehouse analytics pipeline",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["nexuslake", "data-engineering", "lakehouse"],
) as dag:
    process_incremental = BashOperator(
        task_id="process_incremental",
        cwd=str(ROOT),
        bash_command=f"{shlex.quote(str(PYTHON))} -m scripts.run_incremental",
        env=SPARK_ENV,
        append_env=True,
    )

    sync_warehouse = BashOperator(
        task_id="sync_snowflake",
        cwd=str(ROOT),
        bash_command=f"{shlex.quote(str(PYTHON))} -m src.storage.snowflake_loader",
        env=SPARK_ENV,
        append_env=True,
    )

    verify_warehouse = BashOperator(
        task_id="verify_warehouse",
        cwd=str(ROOT),
        bash_command=f"{shlex.quote(str(PYTHON))} -m scripts.verify_snowflake",
        env=SPARK_ENV,
        append_env=True,
    )

    build_analytics = BashOperator(
        task_id="build_dbt_analytics",
        cwd=str(ROOT),
        bash_command=(
            "set -a; source .env; set +a; "
            'export SNOWFLAKE_PRIVATE_KEY_PATH="$HOME/.snowflake/nexuslake_key.p8"; '
            "export DBT_ENGINE_MANAGE_STATE=false; "
            f"{shlex.quote(str(DBT))} build "
            f"--project-dir {shlex.quote(str(DBT_PROJECT))} "
            f"--profiles-dir {shlex.quote(str(DBT_PROJECT))}"
        ),
    )

    verify_analytics = BashOperator(
        task_id="verify_gold_analytics",
        cwd=str(ROOT),
        bash_command=f"{shlex.quote(str(PYTHON))} -m scripts.verify_gold",
    )

    export_quality = BashOperator(
        task_id="export_quality_report",
        cwd=str(ROOT),
        bash_command=(f"{shlex.quote(str(PYTHON))} -m scripts.export_quality_report"),
        env=SPARK_ENV,
        append_env=True,
    )

    (
        process_incremental
        >> sync_warehouse
        >> verify_warehouse
        >> build_analytics
        >> verify_analytics
        >> export_quality
    )
