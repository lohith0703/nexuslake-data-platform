import plotly.express as px
import streamlit as st

from dashboard.services.warehouse import (
    get_category_performance,
    get_customer_segments,
    get_monthly_sales,
    get_overview,
)


def render():
    st.title("Executive Overview")
    st.caption("Business intelligence powered by the NexusLake data platform")

    with st.spinner("Loading warehouse analytics..."):
        overview = get_overview().iloc[0]
        monthly = get_monthly_sales()
        categories = get_category_performance()
        segments = get_customer_segments()

    columns = st.columns(4)

    columns[0].metric(
        "Total orders",
        f"{int(overview['total_orders']):,}",
    )
    columns[1].metric(
        "Completed sales",
        f"${float(overview['total_sales']) / 1_000_000:,.2f}M",
    )
    columns[2].metric(
        "Active customers",
        f"{int(overview['active_customers']):,}",
    )
    columns[3].metric(
        "Average order value",
        f"${float(overview['average_order_value']):,.2f}",
    )

    st.divider()

    st.subheader("Monthly sales performance")

    monthly["month"] = monthly["month"].astype(str).str[:7]
    sales_chart = px.bar(
        monthly,
        x="month",
        y="total_sales",
        labels={
            "month": "Month",
            "total_sales": "Completed sales ($)",
        },
        color_discrete_sequence=["#38BDF8"],
    )

    sales_chart.update_layout(
        template="plotly_dark",
        height=350,
        margin={"l": 10, "r": 10, "t": 20, "b": 10},
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )

    st.plotly_chart(sales_chart, use_container_width=True)

    left, right = st.columns(2)

    with left:
        st.subheader("Product categories")

        category_chart = px.bar(
            categories.sort_values("total_sales"),
            x="total_sales",
            y="category",
            orientation="h",
            labels={
                "total_sales": "Completed sales ($)",
                "category": "Category",
            },
            color_discrete_sequence=["#38BDF8"],
        )

        category_chart.update_layout(
            template="plotly_dark",
            height=350,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
        )

        st.plotly_chart(category_chart, use_container_width=True)

    with right:
        st.subheader("Customer segmentation")

        segment_chart = px.pie(
            segments,
            names="customer_segment",
            values="customers",
            hole=0.6,
            color_discrete_sequence=[
                "#38BDF8",
                "#2DD4BF",
                "#818CF8",
                "#F59E0B",
                "#64748B",
            ],
        )

        segment_chart.update_layout(
            template="plotly_dark",
            height=350,
            paper_bgcolor="rgba(0,0,0,0)",
        )

        st.plotly_chart(segment_chart, use_container_width=True)

    st.subheader("Monthly performance data")
    st.dataframe(monthly, use_container_width=True, hide_index=True)

    st.download_button(
        "Download monthly analytics",
        monthly.to_csv(index=False).encode("utf-8"),
        file_name="nexuslake_monthly_sales.csv",
        mime="text/csv",
    )
