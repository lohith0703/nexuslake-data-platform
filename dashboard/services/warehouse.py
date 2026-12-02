import pandas as pd
import streamlit as st


@st.cache_data(ttl=300, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    from dashboard.services.settings import IS_DEMO

    if IS_DEMO:
        from dashboard.services.demo_warehouse import query_demo

        return query_demo(sql)

    from src.storage.snowflake_client import get_connection

    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute(sql)
        frame = cursor.fetch_pandas_all()

    frame.columns = frame.columns.str.lower()
    return frame


def get_overview():
    return query("""
        SELECT
            COUNT(*) AS total_orders,
            COUNT(DISTINCT customer_id) AS active_customers,
            COUNT(DISTINCT product_id) AS active_products,
            COALESCE(SUM(completed_sales), 0) AS total_sales,
            COALESCE(COUNT_IF(order_status = 'completed'), 0)
                AS completed_orders,
            COALESCE(
                ROUND(
                    SUM(completed_sales)
                    / NULLIF(COUNT_IF(order_status = 'completed'), 0),
                    2
                ),
                0
            ) AS average_order_value
        FROM NEXUSLAKE.GOLD.FACT_ORDERS
    """)


def get_monthly_sales():
    return query("""
        SELECT
            DATE_TRUNC('MONTH', order_day) AS month,
            SUM(total_orders) AS total_orders,
            SUM(total_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_DAILY_SALES
        GROUP BY 1
        ORDER BY 1
    """)


def get_category_performance():
    return query("""
        SELECT
            category,
            SUM(units_sold) AS units_sold,
            SUM(total_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_PRODUCT_PERFORMANCE
        GROUP BY category
        ORDER BY total_sales DESC
    """)


def get_customer_segments():
    return query("""
        SELECT
            customer_segment,
            COUNT(*) AS customers,
            SUM(lifetime_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_CUSTOMER_SEGMENTS
        GROUP BY customer_segment
        ORDER BY customers DESC
    """)
