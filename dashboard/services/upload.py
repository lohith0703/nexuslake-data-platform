from pathlib import Path

import numpy as np
import pandas as pd

TEMPLATES = Path(__file__).resolve().parents[1] / "assets/templates"

REQUIRED_COLUMNS = {
    "customers": {
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "state",
        "region",
    },
    "products": {
        "product_id",
        "product_name",
        "category",
        "price",
    },
    "orders": {
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "order_status",
        "payment_method",
        "order_date",
        "updated_at",
    },
}

VALID_STATUSES = {"completed", "pending", "cancelled", "returned"}
VALID_PAYMENTS = {"credit_card", "debit_card", "paypal"}


def read_file(file):
    file.seek(0)

    if file.name.lower().endswith(".json"):
        frame = pd.read_json(file)
    else:
        frame = pd.read_csv(file)

    frame.columns = frame.columns.str.strip().str.lower()

    if frame.columns.duplicated().any():
        raise ValueError("Duplicate column names detected")

    if frame.empty:
        raise ValueError(f"{file.name} contains no records")

    if len(frame) > 250_000:
        raise ValueError("Maximum supported rows per file: 250,000")

    return frame


def validate_schema(frame, dataset):
    missing = REQUIRED_COLUMNS[dataset] - set(frame.columns)

    if missing:
        raise ValueError(f"{dataset}: missing columns: {', '.join(sorted(missing))}")


def numeric_column(series):
    return pd.to_numeric(series, errors="coerce").replace([np.inf, -np.inf], np.nan)


def validate_dimension(frame, key, name):
    frame = frame.copy()
    frame[key] = numeric_column(frame[key])

    invalid = frame[key].isna() | frame[key].le(0) | frame[key].mod(1).ne(0)

    if invalid.any():
        raise ValueError(f"{name}: invalid or missing primary keys")

    if frame[key].duplicated().any():
        raise ValueError(f"{name}: duplicate primary keys")

    frame[key] = frame[key].astype("int64")

    return frame


def process_dataset(customers, products, orders):
    for name, frame in (
        ("customers", customers),
        ("products", products),
        ("orders", orders),
    ):
        validate_schema(frame, name)

    customers = validate_dimension(customers, "customer_id", "Customers")

    products = validate_dimension(products, "product_id", "Products")

    products["price"] = numeric_column(products["price"])

    if products["price"].isna().any() or products["price"].le(0).any():
        raise ValueError("Products contain invalid catalog prices")

    orders = orders.copy().reset_index(drop=True)

    raw_orders = orders.copy()

    for column in (
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
    ):
        orders[column] = numeric_column(orders[column])

    for column in ("order_status", "payment_method"):
        orders[column] = orders[column].astype("string").str.strip().str.lower()

    for column in ("order_date", "updated_at"):
        orders[column] = pd.to_datetime(
            orders[column], errors="coerce", format="mixed", utc=True
        )

    ranked = orders.sort_values(
        "updated_at",
        ascending=False,
        na_position="last",
        kind="stable",
    )

    duplicates = ranked["order_id"].duplicated(keep="first")
    duplicates = duplicates.reindex(orders.index, fill_value=False)

    rules = [
        (
            "INVALID_ORDER_ID",
            orders["order_id"].isna()
            | orders["order_id"].le(0)
            | orders["order_id"].mod(1).ne(0),
        ),
        ("DUPLICATE_ORDER", duplicates),
        ("MISSING_CUSTOMER_ID", orders["customer_id"].isna()),
        (
            "INVALID_CUSTOMER_ID",
            ~orders["customer_id"].isin(customers["customer_id"]),
        ),
        ("MISSING_PRODUCT_ID", orders["product_id"].isna()),
        (
            "INVALID_PRODUCT_ID",
            ~orders["product_id"].isin(products["product_id"]),
        ),
        (
            "INVALID_QUANTITY",
            orders["quantity"].isna()
            | orders["quantity"].le(0)
            | orders["quantity"].mod(1).ne(0),
        ),
        (
            "INVALID_UNIT_PRICE",
            orders["unit_price"].isna() | orders["unit_price"].le(0),
        ),
        (
            "INVALID_TOTAL_AMOUNT",
            orders["total_amount"].isna() | orders["total_amount"].le(0),
        ),
        (
            "AMOUNT_MISMATCH",
            (orders["quantity"] * orders["unit_price"] - orders["total_amount"])
            .abs()
            .gt(0.01),
        ),
        (
            "INVALID_ORDER_STATUS",
            ~orders["order_status"].isin(VALID_STATUSES),
        ),
        (
            "INVALID_PAYMENT_METHOD",
            ~orders["payment_method"].isin(VALID_PAYMENTS),
        ),
        ("INVALID_ORDER_DATE", orders["order_date"].isna()),
        ("INVALID_UPDATE_TIMESTAMP", orders["updated_at"].isna()),
    ]

    reasons = pd.Series("", index=orders.index, dtype="string")

    for reason, condition in rules:
        reasons.loc[condition.fillna(False) & reasons.eq("")] = reason

    accepted = reasons.eq("")

    clean = orders.loc[accepted].copy()
    rejected = raw_orders.loc[~accepted].copy()

    rejected["rejection_reason"] = reasons.loc[~accepted]

    for column in ("order_id", "customer_id", "product_id", "quantity"):
        clean[column] = clean[column].astype("int64")

    clean["quality_status"] = "PASS"

    clean = clean.merge(
        customers[["customer_id", "region"]],
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    clean = clean.merge(
        products[["product_id", "product_name", "category"]],
        on="product_id",
        how="left",
        validate="many_to_one",
    )

    clean["completed_sales"] = clean["total_amount"].where(
        clean["order_status"].eq("completed"), 0
    )

    if len(clean) + len(rejected) != len(orders):
        raise RuntimeError("Record reconciliation failed")

    if clean["order_id"].duplicated().any():
        raise RuntimeError("Duplicate orders remain after validation")

    return {
        "customers": customers,
        "products": products,
        "clean": clean,
        "rejected": rejected,
        "total": len(orders),
        "quality_score": round(len(clean) / len(orders) * 100, 2),
        "rules": len(rules),
    }
