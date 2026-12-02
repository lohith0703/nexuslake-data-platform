from src.storage.snowflake_client import get_connection

QUERIES = {
    "Business overview": """
        SELECT
            COUNT(*) AS total_orders,
            COUNT(DISTINCT customer_id) AS unique_customers,
            COALESCE(COUNT_IF(order_status = 'completed'), 0)
                AS completed_orders,
            SUM(completed_sales) AS total_sales,
            SUM(returned_amount) AS returned_value,
            ROUND(
                SUM(completed_sales)
                / NULLIF(COUNT_IF(order_status = 'completed'), 0),
                2
            ) AS average_order_value
        FROM NEXUSLAKE.GOLD.FACT_ORDERS
    """,
    "Top product categories": """
        SELECT
            category,
            SUM(units_sold) AS units_sold,
            SUM(total_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_PRODUCT_PERFORMANCE
        GROUP BY category
        ORDER BY total_sales DESC
        LIMIT 5
    """,
    "Customer segments": """
        SELECT
            customer_segment,
            COUNT(*) AS customers,
            SUM(lifetime_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_CUSTOMER_SEGMENTS
        GROUP BY customer_segment
        ORDER BY total_sales DESC
    """,
    "Regional performance": """
        SELECT
            region,
            SUM(total_orders) AS orders,
            SUM(total_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_REGIONAL_SALES
        GROUP BY region
        ORDER BY total_sales DESC
    """,
    "Monthly sales": """
        SELECT
            TO_CHAR(order_day, 'YYYY-MM') AS month,
            SUM(total_orders) AS orders,
            SUM(total_sales) AS total_sales
        FROM NEXUSLAKE.GOLD.MART_DAILY_SALES
        GROUP BY 1
        ORDER BY 1
    """,
}


def main():
    with get_connection() as connection, connection.cursor() as cursor:
        for name, query in QUERIES.items():
            cursor.execute(query)
            results = cursor.fetch_pandas_all()

            print(f"\n{name}")
            print(results.to_string(index=False))


if __name__ == "__main__":
    main()
