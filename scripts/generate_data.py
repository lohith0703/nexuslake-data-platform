import argparse
import csv
import json
import random
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

CUSTOMER_COUNT = 10_000
PRODUCT_COUNT = 1_000

CATEGORIES = [
    "Electronics",
    "Clothing",
    "Home",
    "Sports",
    "Beauty",
    "Books",
    "Groceries",
]

REGIONS = ["Midwest", "Northeast", "South", "West"]

ORDER_STATUSES = [
    "completed",
    "completed",
    "completed",
    "pending",
    "cancelled",
    "returned",
]

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal"]

fake = Faker("en_US")


def generate_customers(output_dir):
    path = output_dir / "customers.csv"

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)

        writer.writerow(
            [
                "customer_id",
                "first_name",
                "last_name",
                "email",
                "city",
                "state",
                "region",
                "created_at",
            ]
        )

        for customer_id in range(1, CUSTOMER_COUNT + 1):
            writer.writerow(
                [
                    customer_id,
                    fake.first_name(),
                    fake.last_name(),
                    f"customer{customer_id}@example.com",
                    fake.city(),
                    fake.state_abbr(),
                    random.choice(REGIONS),
                    fake.date_between(
                        start_date=datetime(2022, 1, 1).date(),
                        end_date=datetime(2024, 12, 31).date(),
                    ).isoformat(),
                ]
            )

    print(f"Customers generated: {CUSTOMER_COUNT:,}")


def generate_products(output_dir):
    products = []

    for product_id in range(1, PRODUCT_COUNT + 1):
        category = random.choice(CATEGORIES)

        products.append(
            {
                "product_id": product_id,
                "product_name": f"{category} Product {product_id}",
                "category": category,
                "price": round(random.uniform(5, 1500), 2),
                "stock_quantity": random.randint(0, 1000),
                "supplier_id": random.randint(1, 100),
            }
        )

    path = output_dir / "products.json"

    with path.open("w", encoding="utf-8") as file:
        json.dump(products, file, indent=2)

    print(f"Products generated: {PRODUCT_COUNT:,}")

    return products


def generate_orders(output_dir, products, order_count, batch_size):
    connection = sqlite3.connect(output_dir / "orders.db")

    try:
        cursor = connection.cursor()

        cursor.execute("""
            CREATE TABLE orders (
                source_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id INTEGER,
                customer_id INTEGER,
                product_id INTEGER,
                quantity INTEGER,
                unit_price REAL,
                total_amount REAL,
                order_status TEXT,
                payment_method TEXT,
                order_date TEXT,
                updated_at TEXT
            )
        """)

        insert_sql = """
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
        """

        start_date = datetime(2025, 1, 1)
        rows = []
        duplicates = []

        for order_id in range(1, order_count + 1):
            product = random.choice(products)
            quantity = random.randint(1, 5)
            unit_price = product["price"]

            order_date = start_date + timedelta(seconds=random.randint(0, 31_535_999))

            updated_at = order_date + timedelta(minutes=random.randint(0, 1440))

            row = (
                order_id,
                random.randint(1, CUSTOMER_COUNT),
                product["product_id"],
                quantity,
                unit_price,
                round(quantity * unit_price, 2),
                random.choice(ORDER_STATUSES),
                random.choice(PAYMENT_METHODS),
                order_date.isoformat(),
                updated_at.isoformat(),
            )

            rows.append(row)

            if order_id <= 500:
                duplicates.append(row)

            if len(rows) >= batch_size:
                cursor.executemany(insert_sql, rows)
                rows.clear()

            if order_id % 100_000 == 0:
                print(f"Orders generated: {order_id:,}/{order_count:,}")

        if rows:
            cursor.executemany(insert_sql, rows)

        cursor.executemany(insert_sql, duplicates)

        cursor.execute("""
            UPDATE orders
            SET customer_id = NULL
            WHERE source_row_id BETWEEN 1001 AND 1200
        """)

        cursor.execute("""
            UPDATE orders
            SET total_amount = -100
            WHERE source_row_id BETWEEN 2001 AND 2100
        """)

        cursor.execute("""
            UPDATE orders
            SET product_id = 999999
            WHERE source_row_id BETWEEN 3001 AND 3100
        """)

        connection.commit()

        total = cursor.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        print(f"Baseline orders generated: {order_count:,}")
        print("Duplicate orders injected: 500")
        print("Missing customer IDs injected: 200")
        print("Negative amounts injected: 100")
        print("Invalid product IDs injected: 100")
        print(f"Total order rows: {total:,}")

        return total

    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic NexusLake datasets"
    )

    parser.add_argument("--orders", type=int, default=100_000)
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=42)

    args = parser.parse_args()

    if args.orders < 3100:
        parser.error("--orders must be at least 3100")

    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    output_dir = args.output_dir.resolve()

    source_files = ("customers.csv", "products.json", "orders.db")

    if any((output_dir / name).exists() for name in source_files):
        parser.error("Output directory already contains source data")

    output_dir.mkdir(parents=True, exist_ok=True)

    Faker.seed(args.seed)
    random.seed(args.seed)

    start = time.perf_counter()

    generate_customers(output_dir)
    products = generate_products(output_dir)

    total_orders = generate_orders(
        output_dir,
        products,
        args.orders,
        args.batch_size,
    )

    elapsed = time.perf_counter() - start

    total_size = sum((output_dir / name).stat().st_size for name in source_files)

    print("\nDataset summary")
    print(f"Customers: {CUSTOMER_COUNT:,}")
    print(f"Products: {PRODUCT_COUNT:,}")
    print(f"Orders: {total_orders:,}")
    print(f"Total records: {CUSTOMER_COUNT + PRODUCT_COUNT + total_orders:,}")
    print(f"Batch size: {args.batch_size:,}")
    print(f"Random seed: {args.seed}")
    print(f"Generation time: {elapsed:.2f} seconds")
    print(f"Dataset size: {total_size / (1024**2):.2f} MiB")
    print(f"Output directory: {output_dir}")


if __name__ == "__main__":
    main()
