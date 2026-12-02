import random
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "raw" / "orders.db"

random.seed(42)


def main():

    connection = sqlite3.connect(DB_PATH)

    try:
        cursor = connection.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS
            simulation_batches (
                batch_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            )
        """)

        batch_id = "incremental_001"

        existing = cursor.execute(
            """
            SELECT batch_id
            FROM simulation_batches
            WHERE batch_id = ?
        """,
            (batch_id,),
        ).fetchone()

        if existing:
            print("Incremental simulation already applied.")
            print("No additional source changes made.")
            return

        timestamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")

        before_count = cursor.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        max_order_id = cursor.execute("SELECT MAX(order_id) FROM orders").fetchone()[0]

        assert before_count == 100500
        assert max_order_id == 100000

        # Update 500 existing valid orders.

        cursor.execute(
            """
            UPDATE orders
            SET order_status = CASE
                WHEN order_status = 'completed'
                    THEN 'returned'
                ELSE 'completed'
            END,
            updated_at = ?
            WHERE source_row_id BETWEEN 5001 AND 5500
        """,
            (timestamp,),
        )

        updated_count = cursor.rowcount

        assert updated_count == 500

        # Insert 1,000 new valid orders.

        new_orders = []

        for offset in range(1, 1001):
            quantity = random.randint(1, 5)
            unit_price = round(random.uniform(10, 500), 2)

            total_amount = round(quantity * unit_price, 2)

            new_orders.append(
                (
                    max_order_id + offset,
                    random.randint(1, 10000),
                    random.randint(1, 1000),
                    quantity,
                    unit_price,
                    total_amount,
                    "completed",
                    "credit_card",
                    timestamp,
                    timestamp,
                )
            )

        cursor.executemany(
            """
            INSERT INTO orders (
                order_id,
                customer_id,
                product_id,
                quantity,
                unit_price,
                total_amount,
                order_status,
                payment_method,
                order_date,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
            new_orders,
        )

        cursor.execute(
            """
            INSERT INTO simulation_batches
            VALUES (?, ?)
        """,
            (batch_id, timestamp),
        )

        after_count = cursor.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        assert after_count == before_count + 1000

        connection.commit()

        print("\n===== INCREMENTAL SOURCE REPORT =====")
        print(f"Simulation batch: {batch_id}")
        print(f"Source rows before: {before_count:,}")
        print(f"Existing orders updated: {updated_count:,}")
        print(f"New orders inserted: {len(new_orders):,}")
        print(f"Source rows after: {after_count:,}")
        print(f"Total changed rows: {updated_count + len(new_orders):,}")
        print(f"Change timestamp: {timestamp}")
        print("INCREMENTAL SOURCE GENERATION PASSED")

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


if __name__ == "__main__":
    main()
