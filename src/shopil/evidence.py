from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parent.parent.parent
WAREHOUSE_PATH = ROOT / "warehouse.duckdb"
DEFAULT_STREAM_DB = ROOT / "data" / "stream" / "live_chat.sqlite"


def _query_batch(question: str) -> dict[str, Any]:
    if not WAREHOUSE_PATH.exists():
        return {"available": False, "reason": "warehouse.duckdb not found"}

    with duckdb.connect(str(WAREHOUSE_PATH), read_only=True) as con:
        products = con.execute("""
            SELECT product_id, product_name, category,
                   review_count, avg_rating, negative_reviews,
                   paid_orders, CAST(revenue AS DOUBLE) AS revenue_ils
            FROM marts.mart_product_reviews
            ORDER BY product_id
        """).fetchall()
        cols = [d[0] for d in con.description]
        product_rows = [dict(zip(cols, r)) for r in products]

        totals = con.execute("""
            SELECT COUNT(*) AS valid_orders,
                   COUNT(*) FILTER (WHERE status = 'paid') AS paid_orders,
                   ROUND(CAST(SUM(amount) FILTER (WHERE status = 'paid') AS DOUBLE), 2) AS paid_revenue_ils,
                   CAST(MIN(order_date) AS VARCHAR) AS min_date,
                   CAST(MAX(order_date) AS VARCHAR) AS max_date
            FROM marts.fct_orders
        """).fetchone()

        # שליפת דוגמת ביקורות שליליות נקיות (עד 3 למוצר או לפי אזכור בשאלה)
        neg_reviews = con.execute("""
            SELECT r.review_id, r.product_id, p.product_name, r.rating, r.review_text, CAST(r.created_at AS VARCHAR) AS created_at
            FROM staging.stg_reviews r
            JOIN staging.stg_products p ON p.product_id = r.product_id
            WHERE r.rating <= 2
            ORDER BY r.created_at DESC
            LIMIT 12
        """).fetchall()
        r_cols = [d[0] for d in con.description]
        neg_review_rows = [dict(zip(r_cols, r)) for r in neg_reviews]

    return {
        "source": "Batch (warehouse.duckdb: marts.mart_product_reviews, marts.fct_orders, staging.stg_reviews)",
        "currency": "ILS (שקלים חדשים)",
        "note": "כולל הזמנות תקינות ששולמו בלבד (status='paid'). אינו כולל את נתוני הזרם.",
        "date_range": {"from": totals[3], "to": totals[4]},
        "totals": {
            "valid_orders": totals[0],
            "paid_orders": totals[1],
            "paid_revenue_ils": totals[2],
        },
        "products": product_rows,
        "sample_negative_reviews": neg_review_rows,
    }


def _query_stream(stream_db: Path) -> dict[str, Any]:
    if not stream_db.exists():
        return {
            "source": f"Streaming ({stream_db.name})",
            "available": False,
            "note": "בסיס הנתונים של הזרם עדיין לא נוצר.",
        }

    with sqlite3.connect(str(stream_db), timeout=5.0) as con:
        con.row_factory = sqlite3.Row
        meta = dict(con.execute("SELECT * FROM stream_meta WHERE singleton=1").fetchone() or {})
        counters = {r["name"]: r["value"] for r in con.execute("SELECT name, value FROM counters").fetchall()}

        closed_rev = [dict(r) for r in con.execute(
            "SELECT window_start_ms, window_end_ms, orders, revenue_cents, closure_reason "
            "FROM realtime_revenue ORDER BY window_start_ms"
        ).fetchall()]
        open_rev = [dict(r) for r in con.execute(
            "SELECT window_start_ms, orders, revenue_cents FROM order_state ORDER BY window_start_ms"
        ).fetchall()]

        closed_reviews = [dict(r) for r in con.execute(
            "SELECT window_start_ms, window_end_ms, product_id, reviews, negative_reviews, closure_reason "
            "FROM review_windows ORDER BY window_start_ms, product_id"
        ).fetchall()]
        open_reviews = [dict(r) for r in con.execute(
            "SELECT window_start_ms, product_id, reviews, negative_reviews "
            "FROM review_state ORDER BY window_start_ms, product_id"
        ).fetchall()]

        alerts = [dict(r) for r in con.execute(
            "SELECT product_id, window_start_ms, negative_reviews, trigger_event_id, emitted_at_watermark_ms "
            "FROM review_alerts ORDER BY window_start_ms, product_id"
        ).fetchall()]
        late_events = [dict(r) for r in con.execute(
            "SELECT event_id, kind, event_time_ms, amount_cents, reason FROM late_events ORDER BY source_offset"
        ).fetchall()]
        accepted_reviews = [dict(r) for r in con.execute(
            "SELECT event_id, product_id, rating, text FROM accepted_reviews ORDER BY event_time_ms DESC LIMIT 15"
        ).fetchall()]
        dead_count = con.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]

    closed_cents = sum(w["revenue_cents"] for w in closed_rev)
    open_cents = sum(w["revenue_cents"] for w in open_rev)
    late_cents = sum((e["amount_cents"] or 0) for e in late_events if e["kind"] == "order")

    return {
        "source": f"Streaming ({stream_db.name}: stream_meta, order_state, realtime_revenue, review_state, review_windows, review_alerts, late_events, accepted_reviews)",
        "available": True,
        "currency_and_units": "amount_cents (אגורות; 100 אגורות = 1.00 ש\"ח)",
        "note": "בזרם אין שדה status='paid'. אין לחבר אוטומטית את סכומי הזרם להכנסות ה-Batch בלי הוכחה שאין חפיפה.",
        "checkpoint": meta.get("checkpoint"),
        "watermark_ms": meta.get("watermark_ms"),
        "finalized": bool(meta.get("finalized", 0)),
        "counters": counters,
        "dead_letters_count": dead_count,
        "orders_summary": {
            "closed_windows_count": len(closed_rev),
            "closed_orders": sum(w["orders"] for w in closed_rev),
            "closed_revenue_cents": closed_cents,
            "closed_revenue_ils": round(closed_cents / 100, 2),
            "open_windows_count": len(open_rev),
            "open_orders": sum(w["orders"] for w in open_rev),
            "open_revenue_cents": open_cents,
            "open_revenue_ils": round(open_cents / 100, 2),
            "late_orders_count": sum(1 for e in late_events if e["kind"] == "order"),
            "late_revenue_cents": late_cents,
            "late_revenue_ils": round(late_cents / 100, 2),
        },
        "closed_revenue_windows": closed_rev,
        "open_revenue_windows": open_rev,
        "closed_review_windows": closed_reviews,
        "open_review_windows": open_reviews,
        "review_alerts": alerts,
        "recent_accepted_reviews": accepted_reviews,
        "late_events": late_events,
    }


def build_evidence_pack(question: str, stream_db: Path = DEFAULT_STREAM_DB) -> dict[str, Any]:
    """בונה חבילת ראיות קבועה עם צילום מצב ייחודי לכל שאלה."""
    batch = _query_batch(question)
    stream = _query_stream(stream_db)
    return {
        "snapshot_id": f"snap-{uuid.uuid4().hex[:8]}",
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "question": question,
        "batch_data": batch,
        "streaming_data": stream,
    }


def format_evidence_for_prompt(pack: dict[str, Any]) -> str:
    return json.dumps(pack, ensure_ascii=False, indent=2)