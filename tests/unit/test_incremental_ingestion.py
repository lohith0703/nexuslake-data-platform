import sqlite3
from contextlib import closing

import pytest

from src.ingestion.incremental_ingestion import extract_changes


@pytest.fixture
def source_db(tmp_path):
    db_path = tmp_path / "orders.db"

    with closing(sqlite3.connect(db_path)) as connection:
        connection.execute("""
            CREATE TABLE orders (
                source_row_id INTEGER PRIMARY KEY,
                order_id INTEGER NOT NULL,
                updated_at TEXT
            )
        """)

        connection.executemany(
            "INSERT INTO orders VALUES (?, ?, ?)",
            [
                (1, 101, "2025-01-01 09:00:00"),
                (2, 102, "2025-01-01 10:00:00"),
                (3, 103, "2025-01-01 10:00:00"),
                (4, 104, "2025-01-01 11:00:00"),
                (5, 105, "2025-01-01 12:00:00"),
            ],
        )

        connection.commit()

    return db_path


def test_composite_watermark(source_db):
    changes, _, _ = extract_changes(
        source_db,
        "2025-01-01 10:00:00",
        2,
    )

    assert changes["source_row_id"].tolist() == [3, 4, 5]


def test_same_timestamp_boundary(source_db):
    changes, _, _ = extract_changes(
        source_db,
        "2025-01-01 10:00:00",
        3,
    )

    assert changes["source_row_id"].tolist() == [4, 5]


def test_no_pending_changes(source_db):
    changes, _, _ = extract_changes(
        source_db,
        "2025-01-01 12:00:00",
        5,
    )

    assert changes.empty


def test_all_records_after_watermark(source_db):
    changes, _, _ = extract_changes(
        source_db,
        "2024-12-31 00:00:00",
        0,
    )

    assert len(changes) == 5


def test_index_created(source_db):
    extract_changes(
        source_db,
        "2025-01-01 10:00:00",
        2,
    )

    with closing(sqlite3.connect(source_db)) as connection:
        indexes = connection.execute("PRAGMA index_list('orders')").fetchall()

    assert any(index[1] == "idx_orders_watermark" for index in indexes)


def test_repeated_extraction_is_deterministic(source_db):
    first, _, _ = extract_changes(
        source_db,
        "2025-01-01 10:00:00",
        2,
    )

    second, _, _ = extract_changes(
        source_db,
        "2025-01-01 10:00:00",
        2,
    )

    assert first.equals(second)


@pytest.mark.parametrize("timestamp", [None, "invalid-date"])
def test_invalid_source_timestamp(source_db, timestamp):
    with closing(sqlite3.connect(source_db)) as connection:
        connection.execute(
            "INSERT INTO orders VALUES (?, ?, ?)",
            (6, 106, timestamp),
        )

        connection.commit()

    with pytest.raises(RuntimeError):
        extract_changes(
            source_db,
            "2025-01-01 10:00:00",
            2,
        )
