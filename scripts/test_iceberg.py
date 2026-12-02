from src.utils.spark_session import create_spark_session


def main():
    spark = create_spark_session(
        "NexusLake-Iceberg-Test"
    )

    try:
        print(f"Spark version: {spark.version}")

        spark.sql("""
            CREATE NAMESPACE IF NOT EXISTS
            nexuslake.sandbox
        """)

        spark.sql("""
            CREATE TABLE IF NOT EXISTS
            nexuslake.sandbox.integration_test (
                id INT,
                product STRING,
                price DOUBLE
            )
            USING iceberg
        """)

        spark.sql("""
            INSERT OVERWRITE
            nexuslake.sandbox.integration_test
            VALUES
                (1, 'Laptop', 1200.0),
                (2, 'Keyboard', 80.0),
                (3, 'Monitor', 350.0)
        """)

        print("\n===== ICEBERG TABLE =====")

        spark.sql("""
            SELECT *
            FROM nexuslake.sandbox.integration_test
            ORDER BY id
        """).show()

        count = spark.table(
            "nexuslake.sandbox.integration_test"
        ).count()

        assert count == 3

        print("\n===== ICEBERG SNAPSHOTS =====")

        spark.sql("""
            SELECT
                committed_at,
                snapshot_id,
                operation
            FROM
                nexuslake.sandbox.integration_test.snapshots
        """).show(truncate=False)

        print(f"Records verified: {count}")
        print("ICEBERG INTEGRATION TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
