"""Defined, named queries over the batch warehouse (DuckDB) and the consistent stream read.

All numeric derivations (ILS from cents, totals, ranking, negative share) happen here in SQL or Python,
never in the LLM. Every executed query is recorded as an `Executed` so a human can re-run it.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

import duckdb
from streaming_lab import StreamEngine

QUERIES = {
    # ILS values are rounded in SQL; avg_rating and negative_share stay NULL for a product without reviews.
    "product_metrics": """
        SELECT product_id, product_name, category, review_count,
               CAST(ROUND(avg_rating, 2) AS DOUBLE) AS avg_rating, negative_reviews,
               CAST(ROUND(negative_reviews * 1.0 / NULLIF(review_count, 0), 4) AS DOUBLE) AS negative_share,
               paid_orders, CAST(ROUND(revenue, 2) AS DOUBLE) AS revenue_ils,
               RANK() OVER (ORDER BY revenue DESC) AS revenue_rank
        FROM marts.mart_product_reviews ORDER BY product_id""",
    "paid_order_totals": """
        SELECT COUNT(*) AS paid_orders, CAST(ROUND(SUM(amount), 2) AS DOUBLE) AS revenue_ils
        FROM marts.fct_orders WHERE status = 'paid'""",
    "paid_orders_time_range": """
        SELECT MIN(order_date) AS first_order_date, MAX(order_date) AS last_order_date
        FROM marts.fct_orders WHERE status = 'paid'""",
    "reviews_time_range": """
        SELECT COUNT(*) AS clean_reviews, MIN(created_at) AS first_created_at, MAX(created_at) AS last_created_at
        FROM staging.stg_reviews""",
    # Negative first, then newest; the text is bounded so one long review cannot flood the package.
    "product_review_texts": """
        SELECT review_id, product_id, rating, substr(review_text, 1, 300) AS review_text, created_at
        FROM staging.stg_reviews WHERE product_id = ?
        ORDER BY (rating <= 2) DESC, created_at DESC, review_id LIMIT ?""",
}


@dataclass(frozen=True)
class Executed:
    """One executed query: enough for a human to re-run it."""
    name: str
    params: list
    rows: list[dict[str, Any]]

    def record(self) -> dict[str, Any]:
        return {"name": self.name, "params": self.params, "row_count": len(self.rows), "sql": " ".join(QUERIES[self.name].split())}


def run_query(con: duckdb.DuckDBPyConnection, name: str, params: list | None = None) -> Executed:
    cursor = con.execute(QUERIES[name], params or [])
    columns = [column[0] for column in cursor.description]
    return Executed(name, params or [], [dict(zip(columns, row)) for row in cursor.fetchall()])


def open_warehouse(path: Path | str) -> duckdb.DuckDBPyConnection:
    """Read-only, opened per question, so a running dbt/dlt job is never blocked or modified."""
    return duckdb.connect(str(path), read_only=True)


def read_stream(db_path: Path | str) -> dict[str, Any] | None:
    """The course engine's consistent snapshot (checkpoint, watermark, windows, late, alerts, dead letters, counters
    from ONE read transaction). Like `streaming_lab inspect`: the config is read from stream_meta and the
    short-lived engine lives in the calling thread. None while the stream DB does not exist yet."""
    path = Path(db_path)
    if not path.is_file():
        return None
    con = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        config = json.loads(con.execute("SELECT config_json FROM stream_meta WHERE singleton=1").fetchone()[0])
    finally:
        con.close()
    with StreamEngine(path, **config) as engine:
        return engine.snapshot()
