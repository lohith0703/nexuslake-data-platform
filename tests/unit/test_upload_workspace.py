import pandas as pd
import pytest

from dashboard.services.upload import (
    TEMPLATES,
    process_dataset,
    validate_schema,
)


@pytest.fixture
def datasets():
    return (
        pd.read_csv(TEMPLATES / "customers.csv"),
        pd.read_json(TEMPLATES / "products.json"),
        pd.read_csv(TEMPLATES / "orders.csv"),
    )


@pytest.fixture
def result(datasets):
    return process_dataset(*datasets)


def test_total_records(result):
    assert result["total"] == 8


def test_valid_records(result):
    assert len(result["clean"]) == 4


def test_quarantined_records(result):
    assert len(result["rejected"]) == 4


def test_record_reconciliation(result):
    assert len(result["clean"]) + len(result["rejected"]) == result["total"]


def test_quality_score(result):
    assert result["quality_score"] == 50.0


def test_duplicate_removal(result):
    assert result["clean"]["order_id"].is_unique


def test_duplicate_quarantine(result):
    assert result["rejected"]["rejection_reason"].eq("DUPLICATE_ORDER").sum() == 1


def test_missing_customer_quarantine(result):
    assert result["rejected"]["rejection_reason"].eq("MISSING_CUSTOMER_ID").sum() == 1


def test_invalid_product_quarantine(result):
    assert result["rejected"]["rejection_reason"].eq("INVALID_PRODUCT_ID").sum() == 1


def test_negative_amount_quarantine(result):
    assert result["rejected"]["rejection_reason"].eq("INVALID_TOTAL_AMOUNT").sum() == 1


def test_customer_referential_integrity(result):
    assert result["clean"]["customer_id"].isin(result["customers"]["customer_id"]).all()


def test_product_referential_integrity(result):
    assert result["clean"]["product_id"].isin(result["products"]["product_id"]).all()


def test_positive_transaction_amounts(result):
    assert result["clean"]["total_amount"].gt(0).all()


def test_completed_sales(result):
    assert result["clean"]["completed_sales"].sum() == 1750


def test_pending_orders_excluded_from_sales(result):
    pending = result["clean"].loc[result["clean"]["order_status"].eq("pending")]

    assert pending["completed_sales"].sum() == 0


def test_missing_required_column(datasets):
    customers, _, _ = datasets

    with pytest.raises(ValueError, match="missing columns"):
        validate_schema(
            customers.drop(columns=["customer_id"]),
            "customers",
        )


def test_duplicate_customer_primary_key(datasets):
    customers, products, orders = datasets

    customers = pd.concat(
        [customers, customers.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ValueError, match="duplicate primary keys"):
        process_dataset(customers, products, orders)


def test_invalid_product_primary_key(datasets):
    customers, products, orders = datasets

    products.loc[0, "product_id"] = -1

    with pytest.raises(ValueError, match="invalid or missing primary keys"):
        process_dataset(customers, products, orders)


def test_invalid_quantity(datasets):
    customers, products, orders = datasets

    orders = orders.loc[orders["order_id"].eq(1002)].copy()
    orders["quantity"] = 0

    result = process_dataset(customers, products, orders)

    assert result["clean"].empty
    assert result["rejected"].iloc[0]["rejection_reason"] == ("INVALID_QUANTITY")


def test_transaction_amount_mismatch(datasets):
    customers, products, orders = datasets

    orders = orders.loc[orders["order_id"].eq(1002)].copy()
    orders["total_amount"] = 999

    result = process_dataset(customers, products, orders)

    assert result["rejected"].iloc[0]["rejection_reason"] == ("AMOUNT_MISMATCH")


def test_invalid_order_status(datasets):
    customers, products, orders = datasets

    orders = orders.loc[orders["order_id"].eq(1002)].copy()
    orders["order_status"] = "unknown"

    result = process_dataset(customers, products, orders)

    assert result["rejected"].iloc[0]["rejection_reason"] == ("INVALID_ORDER_STATUS")


def test_invalid_payment_method(datasets):
    customers, products, orders = datasets

    orders = orders.loc[orders["order_id"].eq(1002)].copy()
    orders["payment_method"] = "unknown"

    result = process_dataset(customers, products, orders)

    assert result["rejected"].iloc[0]["rejection_reason"] == ("INVALID_PAYMENT_METHOD")


def test_invalid_order_date(datasets):
    customers, products, orders = datasets

    orders = orders.loc[orders["order_id"].eq(1002)].copy()
    orders["order_date"] = "invalid"

    result = process_dataset(customers, products, orders)

    assert result["rejected"].iloc[0]["rejection_reason"] == ("INVALID_ORDER_DATE")


def test_latest_order_version_retained(datasets):
    customers, products, orders = datasets

    original = orders.loc[orders["order_id"].eq(1002)].copy()

    updated = original.copy()
    updated["order_status"] = "returned"
    updated["updated_at"] = "2026-12-03 12:00:00"

    versions = pd.concat([original, updated], ignore_index=True)

    result = process_dataset(customers, products, versions)

    assert len(result["clean"]) == 1
    assert result["clean"].iloc[0]["order_status"] == "returned"
    assert len(result["rejected"]) == 1


def test_repeatable_processing(datasets):
    first = process_dataset(*datasets)
    second = process_dataset(*datasets)

    pd.testing.assert_frame_equal(
        first["clean"],
        second["clean"],
    )

    pd.testing.assert_frame_equal(
        first["rejected"],
        second["rejected"],
    )
