import json

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.services.settings import DEMO_DIR

REPORT_PATH = DEMO_DIR / "benchmark_results.json"


def comparison_chart(frame, category, columns, labels):
    data = frame.melt(
        id_vars=[category],
        value_vars=columns,
        var_name="measurement",
        value_name="value",
    )

    data["measurement"] = data["measurement"].map(labels)

    chart = px.bar(
        data,
        x=category,
        y="value",
        color="measurement",
        barmode="group",
        text_auto=".2f",
        color_discrete_sequence=["#64748B", "#38BDF8"],
        labels={"measurement": "Measurement"},
    )

    chart.update_layout(
        template="plotly_dark",
        height=350,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend_title_text="",
    )

    return chart


def render():
    st.title("Engineering Benchmarks")

    if not REPORT_PATH.exists():
        st.warning("Benchmark results are not available.")
        return

    report = json.loads(REPORT_PATH.read_text())

    st.caption(f"Local synthetic-data benchmarks | {report['benchmark_date']}")

    scalability = pd.DataFrame(report["scalability"])
    queries = pd.DataFrame(report["queries"])
    incremental = report["incremental"]
    quality = report["quality"]
    testing = report["testing"]

    largest = scalability.loc[scalability["source_records"].idxmax()]

    storage_reduction = (
        1 - largest["bronze_storage_mib"] / largest["raw_storage_mib"]
    ) * 100

    metrics = st.columns(4)

    metrics[0].metric(
        "Source records",
        f"{int(largest['source_records']):,}",
    )

    metrics[1].metric(
        "Storage reduction",
        f"{storage_reduction:.2f}%",
    )

    metrics[2].metric(
        "Extraction speedup",
        f"{incremental['extraction_speedup']:.1f}x",
    )

    metrics[3].metric(
        "Peak query speedup",
        f"{queries['speedup'].max():.2f}x",
    )

    st.divider()

    st.subheader("Scalability and storage")

    chart = comparison_chart(
        scalability,
        "dataset",
        ["raw_storage_mib", "bronze_storage_mib"],
        {
            "raw_storage_mib": "Raw storage",
            "bronze_storage_mib": "Bronze Parquet",
        },
    )

    chart.update_yaxes(title="Storage (MiB)")
    st.plotly_chart(chart, use_container_width=True)

    st.dataframe(
        scalability,
        hide_index=True,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Incremental processing")

    metrics = st.columns(4)

    metrics[0].metric(
        "Changed records",
        f"{incremental['changed_records']:,}",
    )

    metrics[1].metric(
        "Extraction volume reduction",
        f"{incremental['extraction_volume_reduction']:.2f}%",
    )

    metrics[2].metric(
        "Failure recovery",
        f"{incremental['recovery_seconds']:.2f}s",
    )

    metrics[3].metric(
        "Replay wall time",
        f"{incremental['replay_wall_seconds']:.2f}s",
    )

    extraction = pd.DataFrame(
        {
            "method": ["Original query", "Indexed query"],
            "milliseconds": [
                incremental["original_extraction_ms"],
                incremental["indexed_extraction_ms"],
            ],
        }
    )

    st.plotly_chart(
        px.bar(
            extraction,
            x="method",
            y="milliseconds",
            text_auto=".3f",
            color_discrete_sequence=["#38BDF8"],
            labels={"milliseconds": "Median query time (ms)"},
        ),
        use_container_width=True,
    )

    full = incremental["full_refresh_silver_seconds"]
    changed = incremental["incremental_silver_seconds"]

    left, right = st.columns(2)

    left.metric("Full refresh Silver", f"{full:.2f}s")
    right.metric("Incremental Silver", f"{changed:.2f}s")

    st.caption(
        "Extraction acceleration does not represent "
        "the runtime improvement of the complete pipeline."
    )

    if incremental["business_data_equivalent"]:
        st.success("Full refresh and incremental business records match.")

    st.divider()

    st.subheader("Partition-aware analytical queries")

    chart = comparison_chart(
        queries,
        "month",
        ["original_ms", "optimized_ms"],
        {
            "original_ms": "Original query",
            "optimized_ms": "Partition-aware query",
        },
    )

    chart.update_yaxes(title="Median execution time (ms)")
    st.plotly_chart(chart, use_container_width=True)

    st.dataframe(
        queries,
        hide_index=True,
        use_container_width=True,
    )

    st.caption(
        "Five measured repetitions per query. Potential byte "
        "reduction is derived from Iceberg file metadata."
    )

    st.divider()

    st.subheader("Data integrity and testing")

    acceptance = quality["baseline_accepted_orders"] / quality["baseline_orders"] * 100

    metrics = st.columns(4)

    metrics[0].metric(
        "Order acceptance",
        f"{acceptance:.2f}%",
    )

    metrics[1].metric(
        "Quarantined records",
        f"{quality['quarantined_orders']:,}",
    )

    metrics[2].metric(
        "Duplicate orders",
        quality["duplicate_orders"],
    )

    metrics[3].metric(
        "Unit tests passed",
        f"{testing['passed_unit_tests']}/{testing['unit_tests']}",
    )

    reasons = pd.DataFrame(
        quality["rejection_reasons"].items(),
        columns=["reason", "records"],
    )

    st.plotly_chart(
        px.bar(
            reasons.sort_values("records"),
            x="records",
            y="reason",
            orientation="h",
            text_auto=True,
            color_discrete_sequence=["#F87171"],
        ),
        use_container_width=True,
    )

    with st.expander("Benchmark environment and limitations"):
        st.json(report["environment"])

        st.markdown("""
        - All benchmarks use synthetic data and local infrastructure.
        - AWS deployment has not been verified.
        - Iceberg uses a single-writer Hadoop catalog.
        - Business analytics use a separate warehouse snapshot.
        - Results are historical measurements, not live telemetry.
        """)

    st.download_button(
        "Download benchmark results",
        json.dumps(report, indent=2),
        file_name="nexuslake_benchmark_results.json",
        mime="application/json",
    )
