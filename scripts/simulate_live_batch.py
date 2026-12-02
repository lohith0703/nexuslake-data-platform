import sqlite3
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data/raw/orders.db"


def main():
    timestamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS demo_batches (
                batch_id TEXT PRIMARY KEY
            )
        """)

        existing = connection.execute("""
            SELECT batch_id
            FROM demo_batches
            WHERE batch_id = 'airflow_live_001'
        """).fetchone()

        if existing:
            print("Live demo batch already generated")
            return

        max_id = connection.execute("SELECT MAX(order_id) FROM orders").fetchone()[0]

        connection.execute(
            """
            INSERT INTO orders (
                order_id, customer_id, product_id,
                quantity, unit_price, total_amount,
                order_status, payment_method,
                order_date, updated_at
            )
            SELECT
                ? + ROW_NUMBER() OVER (ORDER BY source_row_id),
                customer_id, product_id,
                quantity, unit_price, total_amount,
                'completed', payment_method,
                ?, ?
            FROM orders
            WHERE source_row_id BETWEEN 6001 AND 6100
        """,
            (max_id, timestamp, timestamp),
        )

        connection.execute(
            """
            UPDATE orders
            SET order_status = CASE
                WHEN order_status = 'completed' THEN 'returned'
                ELSE 'completed'
            END,
            updated_at = ?
            WHERE source_row_id BETWEEN 7001 AND 7050
        """,
            (timestamp,),
        )

        connection.execute("""
            INSERT INTO demo_batches VALUES ('airflow_live_001')
        """)

        total = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

    print("New orders: 100")
    print("Updated orders: 50")
    print(f"Total source orders: {total:,}")


if __name__ == "__main__":
    main()
