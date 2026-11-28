"""Small fixtures for the chat tests: a tiny DuckDB warehouse with the contract tables and a tiny stream DB.

The warehouse values are made up for the tests (not the course data).
"""
from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import duckdb

from streaming_lab import Event, StreamEngine, teaching_fixture
from streaming_lab.events import T0

PRODUCTS = [  # product_id, name, category, review_count, avg_rating, negative_reviews, paid_orders, revenue
    (1, "מחשב נייד", "מחשבים", 0, None, 0, 2, 3000.00),
    (3, "עכבר אלחוטי", "אביזרים", 1, 5.0, 0, 3, 270.00),
    (5, "אוזניות", "אודיו", 4, 3.0, 2, 2, 476.00),
    (6, "מטען", "אביזרים", 0, None, 0, 1, 49.90),
]
REVIEWS = [  # review_id, order_id, product_id, rating, review_text, created_at
    (101, 1, 5, 1, "הגיעו שבורות", "2025-03-01 10:00:00"),
    (102, 2, 5, 2, "איכות ירודה", "2025-03-05 09:00:00"),
    (103, 3, 5, 5, "מעולות", "2025-03-02 12:00:00"),
    (104, 4, 5, 4, "טובות", "2025-03-09 12:00:00"),
    (105, 5, 3, 5, "עכבר מצוין", "2025-03-03 08:00:00"),
]
ORDERS = [  # order_id, product_id, amount, status, order_date
    (1, 1, 1500.00, "paid", "2025-03-01"), (2, 1, 1500.00, "paid", "2025-03-04"),
    (3, 5, 119.00, "paid", "2025-03-02"), (4, 5, 357.00, "paid", "2025-03-06"),
    (5, 6, 49.90, "paid", "2025-03-07"), (6, 6, 49.90, "cancelled", "2025-03-08"),
    (7, 3, 90.00, "paid", "2025-03-03"), (8, 3, 90.00, "paid", "2025-03-04"), (9, 3, 90.00, "paid", "2025-03-05"),
]
PAID_ORDERS, PAID_REVENUE_ILS = 8, 3795.90  # paid rows of ORDERS (the cancelled one is excluded), hand computed


def make_warehouse(path: Path) -> Path:
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA staging; CREATE SCHEMA marts")
    con.execute("""CREATE TABLE marts.mart_product_reviews(product_id INT, product_name VARCHAR, category VARCHAR, review_count INT,
        avg_rating DOUBLE, negative_reviews INT, paid_orders INT, revenue DECIMAL(18,2))""")
    con.executemany("INSERT INTO marts.mart_product_reviews VALUES (?,?,?,?,?,?,?,?)", PRODUCTS)
    con.execute("""CREATE TABLE staging.stg_reviews(review_id INT, order_id INT, product_id INT, rating INT, review_text VARCHAR,
        created_at TIMESTAMP)""")
    con.executemany("INSERT INTO staging.stg_reviews VALUES (?,?,?,?,?,?)", REVIEWS)
    con.execute("""CREATE TABLE marts.fct_orders(order_id INT, customer_id INT, product_id INT, product_name VARCHAR, category VARCHAR,
        quantity INT, amount DECIMAL(18,2), status VARCHAR, order_date DATE)""")
    con.executemany("INSERT INTO marts.fct_orders VALUES (?,1,?,'x','x',1,?,?,?)", ORDERS)
    con.close()
    return path


def make_stream(path: Path, *, deliveries: int | None = None, **config: int) -> Path:
    """Teaching fixture (or its first `deliveries` records), NOT finalized: windows stay open like a running stream."""
    with StreamEngine(path, **config) as engine:
        for item in teaching_fixture()[:deliveries]:
            engine.ingest(item.event, offset=item.offset)
    return path


def ingest_next(path: Path, event: Event, **config: int) -> dict:
    """Ingest one more event at the next offset, like the running stream would."""
    with StreamEngine(path, **config) as engine:
        return engine.ingest(event, offset=engine.next_offset)


def order_event(event_id: str, second: int, cents: int) -> Event:
    return Event(event_id, "order", T0 + timedelta(seconds=second), 5, amount_cents=cents)


def review_event(event_id: str, second: int, rating: int, text: str = "גרוע") -> Event:
    return Event(event_id, "review", T0 + timedelta(seconds=second), 5, rating=rating, text=text)
