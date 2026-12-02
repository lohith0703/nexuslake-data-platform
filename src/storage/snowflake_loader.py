import time

from pyspark.sql import functions as F
from snowflake.connector.pandas_tools import write_pandas

from src.storage.snowflake_client import get_connection
from src.utils.spark_session import create_spark_session

TABLES = {
    "customers": "CUSTOMER_ID",
    "products": "PRODUCT_ID",
    "orders": "ORDER_ID",
}


def extract_table(spark, table):
    df = spark.table(f"nexuslake.silver.{table}")

    df = df.withColumn(
        "_ingested_at",
        F.to_timestamp("_ingested_at"),
    )

    if df.filter(F.col("_ingested_at").isNull()).limit(1).count():
        raise ValueError(f"Invalid ingestion timestamp in {table}")

    for name, dtype in df.dtypes:
        if dtype == "timestamp":
            df = df.withColumn(
                name,
                F.date_format(name, "yyyy-MM-dd HH:mm:ss.SSSSSS"),
            )

    pdf = df.toPandas()
    pdf.columns = pdf.columns.str.upper()

    return pdf


def load_table(connection, cursor, table, pdf):
    target = table.upper()
    staging = f"{target}_LOAD"
    primary_key = TABLES[table]

    cursor.execute(f"CREATE OR REPLACE TEMPORARY TABLE {staging} LIKE {target}")

    success, chunks, loaded, _ = write_pandas(
        connection,
        pdf,
        staging,
        database="NEXUSLAKE",
        schema="RAW",
        chunk_size=25000,
        compression="snappy",
        parallel=4,
        on_error="ABORT_STATEMENT",
        use_logical_type=True,
    )

    if not success or loaded != len(pdf):
        raise RuntimeError(f"Bulk load failed for {target}")

    cursor.execute(
        f"""
        SELECT COUNT(*), COUNT(DISTINCT {primary_key})
        FROM {staging}
        """
    )

    total, unique = cursor.fetchone()

    if total != len(pdf) or unique != total:
        raise RuntimeError(f"Validation failed for {target}")

    print(f"{target}: {loaded:,} records staged in {chunks} chunks")

    return staging, total


def validate_relationships(cursor):
    for table, key in (
        ("CUSTOMERS_LOAD", "CUSTOMER_ID"),
        ("PRODUCTS_LOAD", "PRODUCT_ID"),
    ):
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM ORDERS_LOAD o
            LEFT JOIN {table} d ON o.{key} = d.{key}
            WHERE d.{key} IS NULL
            """
        )

        if cursor.fetchone()[0]:
            raise RuntimeError(f"Invalid references to {table}")

    print("Referential integrity verified")


def publish_tables(cursor, staged):
    cursor.execute("BEGIN")

    try:
        for target, (staging, expected) in staged.items():
            cursor.execute(f"DELETE FROM {target}")

            cursor.execute(f"INSERT INTO {target} SELECT * FROM {staging}")

            cursor.execute(f"SELECT COUNT(*) FROM {target}")
            actual = cursor.fetchone()[0]

            if actual != expected:
                raise RuntimeError(f"Count mismatch for {target}")

        cursor.execute("COMMIT")

    except Exception:
        cursor.execute("ROLLBACK")
        raise


def main():
    started = time.perf_counter()
    spark = create_spark_session("NexusLakeSnowflakeLoader")
    staged = {}

    try:
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute("USE SCHEMA NEXUSLAKE.RAW")
            cursor.execute("ALTER SESSION SET TIMEZONE = 'UTC'")

            for table in TABLES:
                pdf = extract_table(spark, table)

                print(f"Extracted {table}: {len(pdf):,} records")

                staged[table.upper()] = load_table(
                    connection,
                    cursor,
                    table,
                    pdf,
                )

            validate_relationships(cursor)
            publish_tables(cursor, staged)

            total = sum(count for _, count in staged.values())

            for table, (_, count) in staged.items():
                print(f"{table}: {count:,} records published")

            print(f"Total records loaded: {total:,}")
            print(f"Duration: {time.perf_counter() - started:.2f}s")
            print("Snowflake load completed successfully")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
