from pyspark.sql import functions as F
from pyspark.sql.window import Window


def validate_orders(orders, customers, products):

    customer_keys = (
        customers
        .select("customer_id")
        .distinct()
        .withColumn("_customer_exists", F.lit(True))
    )

    product_keys = (
        products
        .select("product_id")
        .distinct()
        .withColumn("_product_exists", F.lit(True))
    )

    window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("source_row_id").asc()
    )

    orders = orders.withColumn(
        "_row_number",
        F.row_number().over(window)
    )

    orders = (
        orders
        .join(customer_keys, "customer_id", "left")
        .join(product_keys, "product_id", "left")
    )

    rules = [
        (
            F.col("order_id").isNull(),
            "MISSING_ORDER_ID"
        ),
        (
            F.col("_row_number") > 1,
            "DUPLICATE_ORDER"
        ),
        (
            F.col("customer_id").isNull(),
            "MISSING_CUSTOMER_ID"
        ),
        (
            F.col("customer_id").isNotNull()
            & F.col("_customer_exists").isNull(),
            "INVALID_CUSTOMER_ID"
        ),
        (
            F.col("product_id").isNull(),
            "MISSING_PRODUCT_ID"
        ),
        (
            F.col("product_id").isNotNull()
            & F.col("_product_exists").isNull(),
            "INVALID_PRODUCT_ID"
        ),
        (
            F.col("quantity").isNull()
            | (F.col("quantity") <= 0),
            "INVALID_QUANTITY"
        ),
        (
            F.col("unit_price").isNull()
            | F.isnan("unit_price")
            | (F.col("unit_price") <= 0),
            "INVALID_UNIT_PRICE"
        ),
        (
            F.col("total_amount").isNull()
            | F.isnan("total_amount")
            | (F.col("total_amount") <= 0),
            "INVALID_TOTAL_AMOUNT"
        ),
        (
            F.abs(
                F.col("total_amount")
                - F.col("quantity") * F.col("unit_price")
            ) > 0.01,
            "AMOUNT_MISMATCH"
        ),
        (
            F.col("order_status").isNull()
            | ~F.col("order_status").isin(
                "completed",
                "pending",
                "cancelled",
                "returned"
            ),
            "INVALID_ORDER_STATUS"
        ),
        (
            F.col("payment_method").isNull()
            | ~F.col("payment_method").isin(
                "credit_card",
                "debit_card",
                "paypal"
            ),
            "INVALID_PAYMENT_METHOD"
        ),
        (
            F.col("order_date").isNull(),
            "MISSING_ORDER_DATE"
        ),
        (
            F.col("updated_at").isNull()
            | (F.col("updated_at") < F.col("order_date")),
            "INVALID_UPDATE_TIMESTAMP"
        )
    ]

    reason = F.lit(None).cast("string")

    for condition, label in reversed(rules):
        reason = F.when(
            condition, F.lit(label)
        ).otherwise(reason)

    validated = (
        orders
        .withColumn("_rejection_reason", reason)
        .withColumn(
            "_quality_status",
            F.when(
                F.col("_rejection_reason").isNull(),
                F.lit("PASS")
            ).otherwise(F.lit("FAIL"))
        )
        .withColumn(
            "_validated_at",
            F.current_timestamp()
        )
        .drop(
            "_row_number",
            "_customer_exists",
            "_product_exists"
        )
    )

    return validated
