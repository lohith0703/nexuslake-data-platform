from src.utils.spark_session import create_spark_session


def main():

    spark = create_spark_session(
        "NexusLake-Lakehouse-Verification"
    )

    try:
        expected = {
            "nexuslake.silver.customers": 10000,
            "nexuslake.silver.products": 1000,
            "nexuslake.silver.orders": 99600,
            "nexuslake.quarantine.orders": 900
        }

        print("\n===== TABLE VERIFICATION =====")

        for table, count in expected.items():

            actual = spark.table(table).count()

            assert actual == count, (
                f"{table}: expected {count}, got {actual}"
            )

            print(f"{table}: {actual:,} - PASS")

        print("\n===== ORDER RECONCILIATION =====")

        clean = spark.table("nexuslake.silver.orders")
        rejected = spark.table("nexuslake.quarantine.orders")

        assert clean.count() + rejected.count() == 100500

        assert clean.select("order_id").distinct().count() == clean.count()

        print("Record reconciliation: PASS")
        print("Unique Silver order IDs: PASS")

        print("\n===== REFERENTIAL INTEGRITY =====")

        customers = spark.table(
            "nexuslake.silver.customers"
        )

        products = spark.table(
            "nexuslake.silver.products"
        )

        invalid_customers = clean.join(
            customers,
            "customer_id",
            "left_anti"
        ).count()

        invalid_products = clean.join(
            products,
            "product_id",
            "left_anti"
        ).count()

        assert invalid_customers == 0
        assert invalid_products == 0

        print("Invalid customer references: 0")
        print("Invalid product references: 0")

        print("\n===== QUARANTINE VERIFICATION =====")

        reasons = {
            row["_rejection_reason"]: row["count"]
            for row in rejected.groupBy(
                "_rejection_reason"
            ).count().collect()
        }

        assert reasons == {
            "DUPLICATE_ORDER": 500,
            "MISSING_CUSTOMER_ID": 200,
            "INVALID_TOTAL_AMOUNT": 100,
            "INVALID_PRODUCT_ID": 100
        }

        print("Quarantine reason counts: PASS")

        print("\n===== ICEBERG SNAPSHOTS =====")

        for table in expected:

            print(f"\nTable: {table}")

            spark.sql(f"""
                SELECT
                    committed_at,
                    snapshot_id,
                    operation
                FROM {table}.snapshots
            """).show(truncate=False)

        print("\n===== MONTHLY PARTITIONS =====")

        spark.sql("""
            SELECT order_month, COUNT(*) AS orders
            FROM nexuslake.silver.orders
            GROUP BY order_month
            ORDER BY order_month
        """).show(12)

        print("\nALL LAKEHOUSE VERIFICATION CHECKS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
