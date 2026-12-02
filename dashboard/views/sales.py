import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.services.warehouse import query


def render():
    st.title("Sales Analytics")
    st.caption("Explore transaction performance across products and regions")

    orders = query("""
        SELECT
            f.order_id,
            f.order_day,
            f.order_status,
            f.payment_method,
            f.quantity,
            f.order_amount,
            f.completed_sales,
            p.product_name,
            p.category,
            c.region,
            c.state
        FROM NEXUSLAKE.GOLD.FACT_ORDERS f
        JOIN NEXUSLAKE.GOLD.DIM_PRODUCTS p
            ON f.product_id = p.product_id
        JOIN NEXUSLAKE.GOLD.DIM_CUSTOMERS c
            ON f.customer_id = c.customer_id
    """)

    orders["order_day"] = pd.to_datetime(orders["order_day"])

    minimum = orders["order_day"].min().date()
    maximum = orders["order_day"].max().date()

    st.subheader("Filters")

    first, second = st.columns(2)

    with first:
        dates = st.date_input(
            "Order date range",
            value=(minimum, maximum),
            min_value=minimum,
            max_value=maximum,
        )

        categories = st.multiselect(
            "Product categories",
            sorted(orders["category"].dropna().unique()),
        )

    with second:
        regions = st.multiselect(
            "Regions",
            sorted(orders["region"].dropna().unique()),
        )

        statuses = st.multiselect(
            "Order statuses",
            sorted(orders["order_status"].dropna().unique()),
        )

    if len(dates) != 2:
        st.info("Select both a start date and an end date.")
        return

    filtered = orders.loc[
        orders["order_day"].dt.date.between(dates[0], dates[1])
    ].copy()

    if categories:
        filtered = filtered.loc[filtered["category"].isin(categories)]

    if regions:
        filtered = filtered.loc[filtered["region"].isin(regions)]

    if statuses:
        filtered = filtered.loc[filtered["order_status"].isin(statuses)]

    if filtered.empty:
        st.warning("No orders match the selected filters.")
        return

    completed = filtered.loc[filtered["order_status"].eq("completed")]

    sales = completed["order_amount"].sum()

    average = completed["order_amount"].mean() if not completed.empty else 0

    metrics = st.columns(4)

    metrics[0].metric("Filtered orders", f"{len(filtered):,}")
    metrics[1].metric("Completed sales", f"${sales / 1e6:,.3f}M")
    metrics[2].metric("Units sold", f"{completed['quantity'].sum():,}")
    metrics[3].metric("Average order value", f"${average:,.2f}")

    st.divider()

    monthly = (
        filtered.assign(month=filtered["order_day"].dt.strftime("%Y-%m"))
        .groupby("month", as_index=False)
        .agg(
            sales=("completed_sales", "sum"),
            orders=("order_id", "count"),
        )
    )

    st.plotly_chart(
        px.bar(
            monthly,
            x="month",
            y="sales",
            title="Monthly completed sales",
            labels={"sales": "Sales ($)", "month": "Month"},
            color_discrete_sequence=["#38BDF8"],
        ),
        use_container_width=True,
    )

    category_sales = (
        filtered.groupby("category", as_index=False)["completed_sales"]
        .sum()
        .sort_values("completed_sales")
    )

    regional_sales = filtered.groupby("region", as_index=False)["completed_sales"].sum()

    left, right = st.columns(2)

    with left:
        st.plotly_chart(
            px.bar(
                category_sales,
                x="completed_sales",
                y="category",
                orientation="h",
                title="Sales by category",
                color_discrete_sequence=["#38BDF8"],
            ),
            use_container_width=True,
        )

    with right:
        st.plotly_chart(
            px.pie(
                regional_sales,
                names="region",
                values="completed_sales",
                hole=0.5,
                title="Regional sales distribution",
            ),
            use_container_width=True,
        )

    products = (
        filtered.groupby(["product_name", "category"], as_index=False)
        .agg(
            total_sales=("completed_sales", "sum"),
            total_orders=("order_id", "count"),
        )
        .nlargest(10, "total_sales")
    )

    st.plotly_chart(
        px.bar(
            products.sort_values("total_sales"),
            x="total_sales",
            y="product_name",
            color="category",
            orientation="h",
            title="Top 10 products by completed sales",
        ),
        use_container_width=True,
    )

    st.subheader("Filtered transactions")
    st.caption(f"{len(filtered):,} matching records")

    st.dataframe(
        filtered.head(1000),
        hide_index=True,
        use_container_width=True,
    )

    st.download_button(
        "Download all filtered transactions",
        filtered.to_csv(index=False).encode("utf-8"),
        file_name="nexuslake_filtered_sales.csv",
        mime="text/csv",
    )
