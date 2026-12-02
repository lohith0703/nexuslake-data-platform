import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.services.settings import DEMO_DIR, IS_DEMO

ROOT = Path(__file__).resolve().parents[2]
REPORTS = DEMO_DIR if IS_DEMO else ROOT / "data/reports"


def render():
    st.title("Data Quality Inspector")
    st.caption("Monitor validation results, rejected records and lakehouse integrity")

    report_path = REPORTS / "quality_report.json"
    quarantine_path = REPORTS / "quarantine.parquet"

    if not report_path.exists() or not quarantine_path.exists():
        st.warning("Quality report is not available. Run the reporting pipeline.")
        return

    report = json.loads(report_path.read_text())
    rejected = pd.read_parquet(quarantine_path)

    st.caption(f"Report generated: {report['generated_at']}")

    metrics = st.columns(4)

    metrics[0].metric("Processed orders", f"{report['total_orders']:,}")

    metrics[1].metric("Accepted orders", f"{report['accepted_orders']:,}")

    metrics[2].metric("Rejected orders", f"{report['rejected_orders']:,}")

    metrics[3].metric("Quality score", f"{report['quality_score']:.2f}%")

    st.progress(report["quality_score"] / 100)

    if report["duplicate_order_ids"] == 0:
        st.success("No duplicate order IDs detected in Silver.")
    else:
        st.error("Duplicate order IDs detected in Silver.")

    st.divider()

    reasons = pd.DataFrame(
        report["rejection_reasons"].items(),
        columns=["reason", "records"],
    )

    distribution = pd.DataFrame(
        {
            "status": ["Accepted", "Rejected"],
            "records": [
                report["accepted_orders"],
                report["rejected_orders"],
            ],
        }
    )

    left, right = st.columns(2)

    with left:
        st.plotly_chart(
            px.pie(
                distribution,
                names="status",
                values="records",
                hole=0.6,
                title="Data quality distribution",
                color="status",
                color_discrete_map={
                    "Accepted": "#22C55E",
                    "Rejected": "#EF4444",
                },
            ),
            use_container_width=True,
        )

    with right:
        if not reasons.empty:
            st.plotly_chart(
                px.bar(
                    reasons.sort_values("records"),
                    x="records",
                    y="reason",
                    orientation="h",
                    title="Rejection reasons",
                    color_discrete_sequence=["#F87171"],
                ),
                use_container_width=True,
            )

    st.subheader("Quarantine explorer")

    selected = st.multiselect(
        "Filter by rejection reason",
        sorted(report["rejection_reasons"]),
    )

    filtered = rejected.copy()

    if selected:
        filtered = filtered.loc[filtered["_rejection_reason"].isin(selected)]

    st.caption(f"{len(filtered):,} rejected records")

    st.dataframe(
        filtered,
        hide_index=True,
        use_container_width=True,
    )

    left, right = st.columns(2)

    with left:
        st.download_button(
            "Download quarantine records",
            filtered.to_csv(index=False).encode("utf-8"),
            file_name="nexuslake_quarantine.csv",
            mime="text/csv",
        )

    with right:
        st.download_button(
            "Download quality report",
            json.dumps(report, indent=2),
            file_name="nexuslake_quality_report.json",
            mime="application/json",
        )

    with st.expander("Validation rules"):
        st.markdown("""
        The Silver processing layer validates:

        - Order identifiers and duplicate records
        - Customer and product referential integrity
        - Quantities, unit prices and transaction amounts
        - Transaction amount reconciliation
        - Order status and payment method
        - Order dates and update timestamps

        Invalid records are quarantined instead of being silently discarded.
        """)
