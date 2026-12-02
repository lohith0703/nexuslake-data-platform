import time
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

import plotly.express as px
import streamlit as st

from dashboard.services.upload import (
    TEMPLATES,
    process_dataset,
    read_file,
)


def template_archive():
    buffer = BytesIO()

    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        for path in sorted(TEMPLATES.iterdir()):
            if path.is_file():
                archive.write(path, arcname=path.name)

    return buffer.getvalue()


def render_results(result):
    clean = result["clean"]
    rejected = result["rejected"]

    st.divider()
    st.subheader("Processing results")

    columns = st.columns(4)

    columns[0].metric("Uploaded orders", f"{result['total']:,}")
    columns[1].metric("Valid orders", f"{len(clean):,}")
    columns[2].metric("Rejected orders", f"{len(rejected):,}")
    columns[3].metric("Quality score", f"{result['quality_score']:.2f}%")

    st.progress(result["quality_score"] / 100)

    st.caption(
        f"{result['rules']} order validation rules | "
        f"Processing time: {result['duration']:.3f} seconds"
    )

    analytics, quality, records = st.tabs(
        ["Business Analytics", "Data Quality", "Processed Records"]
    )

    with analytics:
        if clean.empty:
            st.warning("No valid orders are available for analytics.")
        else:
            completed = clean.loc[clean["order_status"].eq("completed")]
            sales = completed["total_amount"].sum()

            average = completed["total_amount"].mean() if not completed.empty else 0

            metrics = st.columns(3)
            metrics[0].metric("Completed sales", f"${sales:,.2f}")
            metrics[1].metric("Active customers", f"{clean['customer_id'].nunique():,}")
            metrics[2].metric("Average completed order", f"${average:,.2f}")

            monthly = (
                clean.assign(month=clean["order_date"].dt.strftime("%Y-%m"))
                .groupby("month", as_index=False)
                .agg(total_sales=("completed_sales", "sum"))
            )

            st.plotly_chart(
                px.bar(
                    monthly,
                    x="month",
                    y="total_sales",
                    title="Monthly completed sales",
                    color_discrete_sequence=["#38BDF8"],
                ),
                use_container_width=True,
            )

            categories = clean.groupby("category", as_index=False)[
                "completed_sales"
            ].sum()

            regions = clean.groupby("region", as_index=False)["completed_sales"].sum()

            left, right = st.columns(2)

            with left:
                st.plotly_chart(
                    px.bar(
                        categories,
                        x="category",
                        y="completed_sales",
                        title="Sales by category",
                    ),
                    use_container_width=True,
                )

            with right:
                st.plotly_chart(
                    px.bar(
                        regions,
                        x="region",
                        y="completed_sales",
                        title="Regional performance",
                    ),
                    use_container_width=True,
                )

            statuses = (
                clean["order_status"]
                .value_counts()
                .rename_axis("status")
                .reset_index(name="orders")
            )

            st.plotly_chart(
                px.pie(
                    statuses,
                    names="status",
                    values="orders",
                    hole=0.5,
                    title="Order status distribution",
                ),
                use_container_width=True,
            )

    with quality:
        st.subheader("Data quality inspection")

        if rejected.empty:
            st.success("All uploaded orders passed validation.")
        else:
            reasons = (
                rejected["rejection_reason"]
                .value_counts()
                .rename_axis("reason")
                .reset_index(name="records")
            )

            st.plotly_chart(
                px.bar(
                    reasons,
                    x="records",
                    y="reason",
                    orientation="h",
                    title="Rejected records by reason",
                    color_discrete_sequence=["#F87171"],
                ),
                use_container_width=True,
            )

            st.dataframe(rejected, hide_index=True)

        st.download_button(
            "Download rejected records",
            rejected.to_csv(index=False).encode("utf-8"),
            file_name="nexuslake_rejected_orders.csv",
            mime="text/csv",
        )

    with records:
        st.subheader("Validated orders")
        st.dataframe(clean, hide_index=True)

        st.download_button(
            "Download cleaned dataset",
            clean.to_csv(index=False).encode("utf-8"),
            file_name="nexuslake_clean_orders.csv",
            mime="text/csv",
        )


def render():
    st.title("Your Data Workspace")
    st.caption("Upload, validate, transform and analyze your own datasets.")

    st.info(
        "This workspace processes compatible e-commerce files "
        "within your session without modifying the sample warehouse."
    )

    st.download_button(
        "Download sample dataset templates",
        template_archive(),
        file_name="nexuslake_sample_templates.zip",
        mime="application/zip",
    )

    st.subheader("Upload source files")

    columns = st.columns(3)

    with columns[0]:
        customers = st.file_uploader("Customers", type=["csv"], key="customers_upload")

    with columns[1]:
        products = st.file_uploader(
            "Products", type=["json", "csv"], key="products_upload"
        )

    with columns[2]:
        orders = st.file_uploader("Orders", type=["csv"], key="orders_upload")

    ready = all(file is not None for file in (customers, products, orders))

    if st.button(
        "Validate and process dataset",
        type="primary",
        disabled=not ready,
        use_container_width=True,
    ):
        st.session_state.pop("upload_result", None)

        try:
            with st.spinner("Validating and transforming records..."):
                start = time.perf_counter()

                result = process_dataset(
                    read_file(customers),
                    read_file(products),
                    read_file(orders),
                )

                result["duration"] = time.perf_counter() - start

                st.session_state["upload_result"] = result

            st.success("Dataset processing completed successfully.")

        except (ValueError, RuntimeError, OverflowError) as error:
            st.error(str(error))

    if "upload_result" in st.session_state:
        if st.button("Clear processed dataset"):
            st.session_state.pop("upload_result")
            st.rerun()

        st.caption("Showing the most recently processed dataset.")
        render_results(st.session_state["upload_result"])
