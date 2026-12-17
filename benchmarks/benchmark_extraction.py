import argparse
import sqlite3
import time
from pathlib import Path
from statistics import median

BASELINES = {
    "100k": ("2026-01-01 22:40:18", 89171),
    "1m": ("2026-01-01 23:28:23", 686570),
}

ORIGINAL_QUERY = """
    SELECT *
    FROM orders
    WHERE datetime(updated_at) > datetime(?)
       OR (
            datetime(updated_at) = datetime(?)
            AND source_row_id > ?
       )
    ORDER BY datetime(updated_at), source_row_id
"""

INDEXED_QUERY = """
    SELECT *
    FROM orders
    WHERE datetime(updated_at) >= datetime(?)
      AND (
          datetime(updated_at) > datetime(?)
          OR source_row_id > ?
      )
    ORDER BY datetime(updated_at), source_row_id
"""

INDEX_SQL = """
    CREATE INDEX IF NOT EXISTS idx_orders_watermark
    ON orders (datetime(updated_at), source_row_id)
"""


def show_plan(connection, query, params):
    plan = connection.execute(f"EXPLAIN QUERY PLAN {query}", params).fetchall()

    for row in plan:
        print(row[-1])

    return plan


def measure(connection, query, params, repeats):
    connection.execute(query, params).fetchall()

    durations = []
    rows = []

    for _ in range(repeats):
        start = time.perf_counter()
        rows = connection.execute(query, params).fetchall()
        durations.append(time.perf_counter() - start)

    return rows, median(durations)


def benchmark(size, repeats):
    path = Path(f"data/benchmarks/{size}/raw/orders.db").resolve()

    if not path.is_file():
        raise FileNotFoundError(path)

    watermark, row_id = BASELINES[size]
    params = (watermark, watermark, row_id)

    connection = sqlite3.connect(path)

    try:
        connection.execute("DROP INDEX IF EXISTS idx_orders_watermark")
        connection.commit()

        print(f"\n===== EXTRACTION BENCHMARK: {size} =====")

        print("\nOriginal query plan")
        show_plan(connection, ORIGINAL_QUERY, params)

        original_rows, original_time = measure(
            connection,
            ORIGINAL_QUERY,
            params,
            repeats,
        )

        start = time.perf_counter()

        connection.execute(INDEX_SQL)
        connection.commit()

        index_time = time.perf_counter() - start

        print("\nIndexed query plan")

        plan = show_plan(
            connection,
            INDEXED_QUERY,
            params,
        )

        indexed_rows, indexed_time = measure(
            connection,
            INDEXED_QUERY,
            params,
            repeats,
        )

        if original_rows != indexed_rows:
            raise RuntimeError("Extraction results differ")

        if len(indexed_rows) != 1_500:
            raise RuntimeError(f"Expected 1,500 changes, got {len(indexed_rows)}")

        source_count = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        reduction = (1 - len(indexed_rows) / source_count) * 100

        speedup = original_time / indexed_time

        runtime_reduction = (1 - indexed_time / original_time) * 100

        index_used = any(
            "SEARCH" in row[-1] and "idx_orders_watermark" in row[-1] for row in plan
        )

        print("\n===== BENCHMARK RESULTS =====")
        print(f"Source records: {source_count:,}")
        print(f"Changed records: {len(indexed_rows):,}")
        print(f"Measured repetitions: {repeats}")
        print(f"Original median: {original_time * 1000:.3f} ms")
        print(f"Indexed median: {indexed_time * 1000:.3f} ms")
        print(f"Index creation: {index_time:.3f} sec")
        print(f"Extraction volume reduction: {reduction:.4f}%")
        print(f"Query speedup: {speedup:.2f}x")
        print(f"Query runtime reduction: {runtime_reduction:.2f}%")
        print(f"Index range search: {'PASS' if index_used else 'FAIL'}")
        print("Result equivalence: PASS")

        if not index_used:
            raise RuntimeError("Expected index range search not found")

        print("EXTRACTION BENCHMARK PASSED")

    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(
        description="Benchmark incremental SQLite extraction"
    )

    parser.add_argument(
        "--dataset",
        choices=["100k", "1m"],
        required=True,
    )

    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
    )

    args = parser.parse_args()

    if args.repeats < 1:
        parser.error("--repeats must be positive")

    benchmark(args.dataset, args.repeats)


if __name__ == "__main__":
    main()
