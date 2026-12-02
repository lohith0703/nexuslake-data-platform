import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.services.pipeline import get_runs, get_tasks
from dashboard.services.settings import IS_DEMO

TASK_ORDER = [
    "process_incremental",
    "sync_snowflake",
    "verify_warehouse",
    "build_dbt_analytics",
    "verify_gold_analytics",
    "export_quality_report",
]

STATE_COLORS = {
    "success": "#22C55E",
    "failed": "#EF4444",
    "running": "#38BDF8",
    "queued": "#F59E0B",
    "up_for_retry": "#F97316",
    "upstream_failed": "#EF4444",
    "skipped": "#64748B",
}


def render():
    st.title("Pipeline Monitor")
    st.caption("Operational monitoring powered by Apache Airflow")

    if st.button("Refresh pipeline status"):
        get_runs.clear()
        get_tasks.clear()
        st.rerun()

    try:
        runs = get_runs()
    except (FileNotFoundError, OSError) as error:
        st.warning(str(error))
        return

    if runs.empty:
        st.info("No pipeline executions recorded yet.")
        return

    successful = runs["state"].eq("success").sum()
    failed = runs["state"].eq("failed").sum()
    completed = successful + failed

    success_rate = successful / completed * 100 if completed else 0

    average_duration = runs.loc[runs["state"].eq("success"), "duration_seconds"].mean()

    metrics = st.columns(4)

    metrics[0].metric("Recent runs", f"{len(runs):,}")
    metrics[1].metric("Successful runs", f"{successful:,}")
    metrics[2].metric("Success rate", f"{success_rate:.1f}%")
    metrics[3].metric(
        "Average successful duration",
        f"{average_duration:.1f}s" if successful else "N/A",
    )

    st.caption("Statistics cover the latest 100 recorded runs.")

    st.divider()

    st.subheader("Execution history")

    history = runs.dropna(subset=["duration_seconds"]).copy()

    if not history.empty:
        st.plotly_chart(
            px.bar(
                history.sort_values("start_date"),
                x="start_date",
                y="duration_seconds",
                color="state",
                color_discrete_map=STATE_COLORS,
                labels={
                    "start_date": "Execution time",
                    "duration_seconds": "Duration (seconds)",
                },
                title="Pipeline execution duration",
            ),
            use_container_width=True,
        )

    st.dataframe(
        runs,
        hide_index=True,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Task-level inspection")

    selected = st.selectbox(
        "Select pipeline execution",
        runs["run_id"].tolist(),
    )

    selected_run = runs.loc[runs["run_id"].eq(selected)].iloc[0]

    state = selected_run["state"]

    if state == "success":
        st.success("Selected pipeline completed successfully.")
    elif state == "failed":
        st.error("Selected pipeline execution failed.")
    else:
        st.info(f"Pipeline status: {state}")

    tasks = get_tasks(selected)

    if tasks.empty:
        st.info("No task instances available for this run.")
        return

    tasks["state"] = tasks["state"].fillna("pending")

    for task_id in TASK_ORDER:
        matching = tasks.loc[tasks["task_id"].eq(task_id)]

        if matching.empty:
            continue

        task = matching.iloc[0]

        left, middle, right = st.columns([3, 2, 1])

        left.write(task_id)

        if task["state"] == "success":
            middle.success("Success")
        elif task["state"] == "failed":
            middle.error("Failed")
        else:
            middle.info(task["state"])

        duration = task["duration"]

        right.write(f"{duration:.2f}s" if pd.notna(duration) else "N/A")

    timed = tasks.dropna(subset=["duration"])

    if not timed.empty:
        st.plotly_chart(
            px.bar(
                timed,
                x="duration",
                y="task_id",
                orientation="h",
                color="state",
                color_discrete_map=STATE_COLORS,
                title="Task execution duration",
                labels={
                    "duration": "Seconds",
                    "task_id": "Pipeline task",
                },
            ),
            use_container_width=True,
        )

    st.download_button(
        "Download execution report",
        tasks.to_csv(index=False).encode("utf-8"),
        file_name="nexuslake_pipeline_execution.csv",
        mime="text/csv",
    )

    if not IS_DEMO:
        st.link_button(
            "Open local Airflow dashboard",
            "http://localhost:8085",
        )
    else:
        st.caption("Historical Airflow execution snapshot.")
