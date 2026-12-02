import csv
import json
import random
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"

CUSTOMER_COUNT = 10_000
PRODUCT_COUNT = 1_000
ORDER_COUNT = 100_000

fake = Faker("en_US")
Faker.seed(42)
random.seed(42)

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


def generate_customers():
    path = RAW_DIR / "customers.csv"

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


def generate_products():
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

    with (RAW_DIR / "products.json").open("w", encoding="utf-8") as file:
        json.dump(products, file, indent=2)

    print(f"Products generated: {PRODUCT_COUNT:,}")

    return products


def generate_orders(products):
    connection = sqlite3.connect(RAW_DIR / "orders.db")

    try:
        cursor = connection.cursor()

        cursor.execute("DROP TABLE IF EXISTS orders")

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

        start_date = datetime(2025, 1, 1)
        rows = []

        for order_id in range(1, ORDER_COUNT + 1):
            product = random.choice(products)
            quantity = random.randint(1, 5)
            unit_price = product["price"]

            order_date = start_date + timedelta(seconds=random.randint(0, 31_535_999))

            updated_at = order_date + timedelta(minutes=random.randint(0, 1440))

            rows.append(
                (
                    order_id,
                    random.randint(1, CUSTOMER_COUNT),
                    product["product_id"],
                    quantity,
                    unit_price,
                    round(quantity * unit_price, 2),
                    random.choice(
                        [
                            "completed",
                            "completed",
                            "completed",
                            "pending",
                            "cancelled",
                            "returned",
                        ]
                    ),
                    random.choice(["credit_card", "debit_card", "paypal"]),
                    order_date.isoformat(),
                    updated_at.isoformat(),
                )
            )

        insert_sql = """
            INSERT INTO orders (
                order_id, customer_id, product_id,
                quantity, unit_price, total_amount,
                order_status, payment_method,
                order_date, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """

        cursor.executemany(insert_sql, rows)

        # Inject intentional data quality problems.

        cursor.executemany(insert_sql, rows[:500])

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

        print(f"Baseline orders generated: {ORDER_COUNT:,}")
        print("Duplicate orders injected: 500")
        print("Missing customer IDs injected: 200")
        print("Negative amounts injected: 100")
        print("Invalid product IDs injected: 100")
        print(f"Total order rows: {total:,}")

    finally:
        connection.close()


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    print("=" * 50)
    print("NEXUSLAKE - SYNTHETIC DATA GENERATOR")
    print("=" * 50)

    generate_customers()
    products = generate_products()
    generate_orders(products)

    print("=" * 50)
    print("Data generation completed successfully.")
    print(f"Output directory: {RAW_DIR}")
    print("=" * 50)


if __name__ == "__main__":
    main()
