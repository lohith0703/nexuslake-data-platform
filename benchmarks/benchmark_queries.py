import argparse
from statistics import median
from time import perf_counter
from urllib.parse import urlparse

from src.storage.s3_client import S3Storage
from src.utils.spark_session import create_spark_session

BUCKET = "nexuslake-benchmark-compare-full"
TABLE = "nexuslake.silver.orders"


def measure(spark, query, repeats):
    expected = spark.sql(query).collect()
    durations = []

    for _ in range(repeats):
        started = perf_counter()
        result = spark.sql(query).collect()
        durations.append(perf_counter() - started)

        if result != expected:
            raise RuntimeError("Query results changed between runs")

    return expected, median(durations)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--month", default="2025-06")
    args = parser.parse_args()

    if args.repeats < 1:
        raise ValueError("Repeats must be positive")

    from datetime import datetime

    month = datetime.strptime(args.month, "%Y-%m").strftime("%Y-%m")

    storage = S3Storage()

    if storage.bucket != BUCKET:
        raise RuntimeError("Unexpected benchmark bucket")

    hostname = urlparse(storage.client.meta.endpoint_url).hostname

    if hostname not in ("localhost", "127.0.0.1", "::1"):
        raise RuntimeError("Benchmark requires local storage")

    spark = create_spark_session("NexusLake-Query-Benchmark")

    try:
        print("\n===== ICEBERG FILE DISTRIBUTION =====")

        spark.sql(f"""
            SELECT
                partition.order_month AS order_month,
                COUNT(*) AS files,
                SUM(record_count) AS records,
                ROUND(
                    SUM(file_size_in_bytes) / 1048576.0, 2
                ) AS size_mib
            FROM {TABLE}.files
            WHERE content = 0
            GROUP BY partition.order_month
            ORDER BY order_month
        """).show(20, truncate=False)

        totals = spark.sql(f"""
            SELECT
                COUNT(*) AS files,
                SUM(record_count) AS records,
                SUM(file_size_in_bytes) AS bytes
            FROM {TABLE}.files
            WHERE content = 0
        """).first()

        selected = spark.sql(f"""
            SELECT
                COUNT(*) AS files,
                SUM(record_count) AS records,
                SUM(file_size_in_bytes) AS bytes
            FROM {TABLE}.files
            WHERE content = 0
              AND partition.order_month = '{month}'
        """).first()

        if not selected["files"]:
            raise RuntimeError("Selected partition is empty")

        original_query = f"""
            SELECT
                COUNT(*) AS orders,
                SUM(total_amount) AS total_sales
            FROM {TABLE}
            WHERE date_format(
                order_date, 'yyyy-MM'
            ) = '{month}'
        """

        optimized_query = f"""
            SELECT
                COUNT(*) AS orders,
                SUM(total_amount) AS total_sales
            FROM {TABLE}
            WHERE order_month = '{month}'
        """

        print("\n===== ORIGINAL QUERY PLAN =====")
        spark.sql(original_query).explain()

        print("\n===== OPTIMIZED QUERY PLAN =====")
        spark.sql(optimized_query).explain()

        original_result, original_time = measure(spark, original_query, args.repeats)

        optimized_result, optimized_time = measure(spark, optimized_query, args.repeats)

        if original_result != optimized_result:
            raise RuntimeError("Query results do not match")

        file_reduction = (1 - selected["files"] / totals["files"]) * 100

        byte_reduction = (1 - selected["bytes"] / totals["bytes"]) * 100

        speedup = original_time / optimized_time

        runtime_reduction = (1 - optimized_time / original_time) * 100

        print("\n===== PARTITION PRUNING REPORT =====")
        print(f"Selected month: {month}")
        print(f"Total data files: {totals['files']:,}")
        print(f"Selected partition files: {selected['files']:,}")
        print(f"Total records: {totals['records']:,}")
        print(f"Selected partition records: {selected['records']:,}")
        print(f"Potential file reduction: {file_reduction:.2f}%")
        print(f"Potential byte reduction: {byte_reduction:.2f}%")

        print("\n===== QUERY PERFORMANCE =====")
        print(f"Measured repetitions: {args.repeats}")
        print(f"Original median: {original_time * 1000:.2f} ms")
        print(f"Optimized median: {optimized_time * 1000:.2f} ms")
        print(f"Query speedup: {speedup:.2f}x")
        print(f"Runtime reduction: {runtime_reduction:.2f}%")
        print(f"Matching orders: {optimized_result[0]['orders']:,}")
        print(f"Total order value: {optimized_result[0]['total_sales']}")
        print("Result equivalence: PASS")
        print("QUERY BENCHMARK COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
