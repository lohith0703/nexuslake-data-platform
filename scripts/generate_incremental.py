import argparse
import random
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "raw" / "orders.db"

INSERT_COUNT = 1_000
UPDATE_COUNT = 500
BATCH_ID = "incremental_001"


def generate_changes(db_path, expected_orders):
    db_path = Path(db_path).resolve()
    rng = random.Random(42)

    if not db_path.is_file():
        raise FileNotFoundError(db_path)

    connection = sqlite3.connect(db_path)

    try:
        connection.execute("BEGIN IMMEDIATE")

        connection.execute("""
            CREATE TABLE IF NOT EXISTS simulation_batches (
                batch_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            )
        """)

        existing = connection.execute(
            """
            SELECT batch_id
            FROM simulation_batches
            WHERE batch_id = ?
            """,
            (BATCH_ID,),
        ).fetchone()

        if existing:
            print("Incremental simulation already applied.")
            print("No additional source changes made.")
            return

        before_count, max_order_id, latest_timestamp = connection.execute(
            """
            SELECT
                COUNT(*),
                MAX(order_id),
                MAX(datetime(updated_at))
            FROM orders
            """
        ).fetchone()

        if before_count != expected_orders + 500:
            raise RuntimeError(f"Unexpected source count: {before_count:,}")

        if max_order_id != expected_orders:
            raise RuntimeError(f"Unexpected maximum order ID: {max_order_id}")

        latest = datetime.fromisoformat(latest_timestamp).replace(tzinfo=UTC)

        timestamp = max(
            datetime.now(UTC),
            latest + timedelta(seconds=1),
        ).strftime("%Y-%m-%d %H:%M:%S")

        updated = connection.execute(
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
        ).rowcount

        if updated != UPDATE_COUNT:
            raise RuntimeError(f"Expected {UPDATE_COUNT} updates, got {updated}")

        new_orders = []

        for offset in range(1, INSERT_COUNT + 1):
            quantity = rng.randint(1, 5)
            unit_price = round(rng.uniform(10, 500), 2)

            new_orders.append(
                (
                    max_order_id + offset,
                    rng.randint(1, 10_000),
                    rng.randint(1, 1_000),
                    quantity,
                    unit_price,
                    round(quantity * unit_price, 2),
                    "completed",
                    "credit_card",
                    timestamp,
                    timestamp,
                )
            )

        connection.executemany(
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

        connection.execute(
            """
            INSERT INTO simulation_batches
            VALUES (?, ?)
            """,
            (BATCH_ID, timestamp),
        )

        after_count = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        if after_count != before_count + INSERT_COUNT:
            raise RuntimeError("Source reconciliation failed")

        connection.commit()

        print("\n===== INCREMENTAL SOURCE REPORT =====")
        print(f"Database: {db_path}")
        print(f"Simulation batch: {BATCH_ID}")
        print(f"Source rows before: {before_count:,}")
        print(f"Existing orders updated: {updated:,}")
        print(f"New orders inserted: {len(new_orders):,}")
        print(f"Source rows after: {after_count:,}")
        print(f"Total changed rows: {updated + len(new_orders):,}")
        print(f"Change timestamp: {timestamp}")
        print("INCREMENTAL SOURCE GENERATION PASSED")

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description="Simulate incremental order changes")

    parser.add_argument(
        "--db-path",
        type=Path,
        default=DB_PATH,
    )

    parser.add_argument(
        "--expected-orders",
        type=int,
        default=100_000,
    )

    args = parser.parse_args()

    if args.expected_orders < 5_500:
        parser.error("At least 5,500 baseline orders are required")

    generate_changes(
        args.db_path,
        args.expected_orders,
    )


if __name__ == "__main__":
    main()
