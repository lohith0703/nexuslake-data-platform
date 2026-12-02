import json
from datetime import UTC, datetime
from pathlib import Path

from src.storage.snowflake_client import get_connection

ROOT = Path(__file__).resolve().parents[1]
DEMO_DIR = ROOT / "dashboard" / "assets" / "demo"

QUERIES = {
    "fact_orders": """
        SELECT order_id, customer_id, product_id,
               order_day, order_status, payment_method,
               quantity, order_amount, completed_sales,
               returned_amount, cancelled_amount
        FROM NEXUSLAKE.GOLD.FACT_ORDERS
    """,
    "dim_customers": """
        SELECT customer_id, city, state, region
        FROM NEXUSLAKE.GOLD.DIM_CUSTOMERS
    """,
    "dim_products": """
        SELECT product_id, product_name, category,
               catalog_price, stock_quantity
        FROM NEXUSLAKE.GOLD.DIM_PRODUCTS
    """,
    "mart_daily_sales": """
        SELECT *
        FROM NEXUSLAKE.GOLD.MART_DAILY_SALES
    """,
    "mart_product_performance": """
        SELECT *
        FROM NEXUSLAKE.GOLD.MART_PRODUCT_PERFORMANCE
    """,
    "mart_customer_segments": """
        SELECT *
        FROM NEXUSLAKE.GOLD.MART_CUSTOMER_SEGMENTS
    """,
    "mart_regional_sales": """
        SELECT *
        FROM NEXUSLAKE.GOLD.MART_REGIONAL_SALES
    """,
}


def main():
    DEMO_DIR.mkdir(parents=True, exist_ok=True)

    manifest = {
        "exported_at": datetime.now(UTC).isoformat(),
        "source": "Snowflake GOLD",
        "dataset_type": "synthetic",
        "tables": {},
    }

    with get_connection() as connection, connection.cursor() as cursor:
        for name, sql in QUERIES.items():
            cursor.execute(sql)

            frame = cursor.fetch_pandas_all()
            frame.columns = frame.columns.str.lower()

            if frame.empty:
                raise RuntimeError(f"Empty dataset: {name}")

            path = DEMO_DIR / f"{name}.parquet"
            frame.to_parquet(path, index=False, compression="snappy")

            manifest["tables"][name] = {
                "records": len(frame),
                "size_bytes": path.stat().st_size,
            }

            print(
                f"{name}: {len(frame):,} records | {path.stat().st_size / 1024:,.1f} KB"
            )

    path = DEMO_DIR / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2))

    print("\nDemo snapshot export completed.")


if __name__ == "__main__":
    main()
