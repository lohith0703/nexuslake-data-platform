from pyspark.sql import functions as F

from src.storage.snowflake_client import get_connection
from src.utils.spark_session import create_spark_session

TABLES = {
    "customers": ("CUSTOMER_ID", 10000),
    "products": ("PRODUCT_ID", 1000),
    "orders": ("ORDER_ID", 100600),
}


def main():
    spark = create_spark_session("NexusLakeWarehouseVerification")

    try:
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute("USE SCHEMA NEXUSLAKE.RAW")

            for table, (key, expected) in TABLES.items():
                source_count = spark.table(f"nexuslake.silver.{table}").count()

                cursor.execute(f"SELECT COUNT(*), COUNT(DISTINCT {key}) FROM {table}")

                total, unique = cursor.fetchone()

                if total != source_count or total != expected:
                    raise RuntimeError(f"Count mismatch: {table}")

                if total != unique:
                    raise RuntimeError(f"Duplicate or null key: {table}")

                print(f"{table.upper()}: {total:,} records verified")

            orders = spark.table("nexuslake.silver.orders")

            source_amount = orders.agg(F.sum("total_amount")).first()[0]

            cursor.execute("SELECT SUM(TOTAL_AMOUNT) FROM ORDERS")
            warehouse_amount = cursor.fetchone()[0]

            if source_amount != warehouse_amount:
                raise RuntimeError("Financial reconciliation failed")

            print(f"Iceberg order amount: ${source_amount:,.2f}")
            print(f"Snowflake order amount: ${warehouse_amount:,.2f}")
            print("Financial reconciliation: PASS")

            checks = {
                "Invalid customer references": """
                    SELECT COUNT(*)
                    FROM ORDERS o
                    LEFT JOIN CUSTOMERS c
                        ON o.CUSTOMER_ID = c.CUSTOMER_ID
                    WHERE c.CUSTOMER_ID IS NULL
                """,
                "Invalid product references": """
                    SELECT COUNT(*)
                    FROM ORDERS o
                    LEFT JOIN PRODUCTS p
                        ON o.PRODUCT_ID = p.PRODUCT_ID
                    WHERE p.PRODUCT_ID IS NULL
                """,
                "Invalid transaction amounts": """
                    SELECT COUNT(*)
                    FROM ORDERS
                    WHERE TOTAL_AMOUNT IS NULL
                       OR TOTAL_AMOUNT <= 0
                """,
                "Invalid quality status": """
                    SELECT COUNT(*)
                    FROM ORDERS
                    WHERE _QUALITY_STATUS IS NULL
                       OR _QUALITY_STATUS <> 'PASS'
                """,
            }

            for name, query in checks.items():
                cursor.execute(query)
                count = cursor.fetchone()[0]

                if count:
                    raise RuntimeError(f"{name}: {count}")

                print(f"{name}: {count}")

            print("\nAll Snowflake verification checks passed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
