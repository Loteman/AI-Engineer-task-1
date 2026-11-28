"""The frozen evidence package: built once per question, then given verbatim to Actor, Critic and every repair.

Batch and stream metrics stay in separate sections. They are never added: `reconciliation` documents why.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import itertools
import json
from pathlib import Path
import re
from typing import Any
import uuid

from streaming_lab.events import iso_time

from .retrieval import Executed, open_warehouse, read_stream, run_query

MAX_PRODUCTS_WITH_TEXTS = 3
MAX_REVIEW_TEXTS = 8
MAX_WINDOWS = 10
MAX_ALERTS = 10
MAX_LATE = 5
MAX_DEAD_LETTERS = 5
HISTORY_MESSAGES = 4  # recent messages scanned for a product when the question names none
PRODUCT_ID_PATTERN = re.compile(r"(?:מוצר|product)(?:_id)?[\s#:=]*(\d+)", re.IGNORECASE)
_snapshot_counter = itertools.count(1)

UNITS = {
    "batch_revenue": "ILS (shekel), paid orders only; the order amount already includes quantity",
    "stream_revenue": "amount_cents is an integer number of agorot; ILS = cents / 100 (shown as revenue_ils)",
    "rating": "1 to 5; a rating of 2 or lower is negative",
    "missing_values": "avg_rating and negative_share are null (undefined) when review_count is 0; that is not zero",
}


@dataclass(frozen=True)
class Evidence:
    data: dict[str, Any]
    json: str          # canonical string, the one object every model call receives
    snapshot_id: str
    sha256: str

    @property
    def taken_at(self) -> str:
        return self.data["taken_at"]

    @property
    def stream_checkpoint(self) -> int | None:
        return self.data["stream"].get("checkpoint")

    @property
    def stream_watermark(self) -> str | None:
        return self.data["stream"].get("watermark")


def _ils(cents: int) -> float:
    return round(cents / 100, 2)


def _day(value: Any) -> str | None:
    return None if value is None else str(value)[:10]


def _bounded(rows: list, limit: int) -> dict[str, Any]:
    """The newest `limit` rows (inputs are in chronological order), with an explicit truncation flag."""
    return {"total": len(rows), "shown": min(len(rows), limit), "truncated": len(rows) > limit, "rows": rows[-limit:]}


def _mentioned_ids(text: str, products: list[dict]) -> set[int]:
    known = {product["product_id"] for product in products}
    by_id = {int(number) for number in PRODUCT_ID_PATTERN.findall(text)} & known
    by_name = {product["product_id"] for product in products if product["product_name"].lower() in text.lower()}
    return by_id | by_name


def _mentioned_products(question: str, history: list[dict], products: list[dict]) -> list[dict]:
    """Products named in the question; for a follow-up, the products of the most recent history message naming any."""
    found, source = _mentioned_ids(question, products), "question"
    if not found:
        source = "history"
        for message in reversed(history[-HISTORY_MESSAGES:]):
            found = _mentioned_ids(message["content"], products)
            if found:
                break
    names = {product["product_id"]: product["product_name"] for product in products}
    return [{"product_id": pid, "product_name": names[pid], "found_in": source} for pid in sorted(found)[:MAX_PRODUCTS_WITH_TEXTS]]


def _stream_section(snapshot: dict[str, Any] | None) -> dict[str, Any]:
    if snapshot is None:
        return {"available": False, "note": "The stream DB does not exist yet: no stream data."}
    grace_ms = snapshot["config"]["grace_seconds"] * 1000

    def order_window(row: dict, state: str) -> dict:
        window = {"window_start": row["window_start"], "window_end": row["window_end"], "state": state, "orders": row["orders"],
                  "revenue_cents": row["revenue_cents"], "revenue_ils": _ils(row["revenue_cents"])}
        if state == "open":
            window["closes_when_watermark_reaches"] = iso_time(row["window_end_ms"] + grace_ms)
        else:
            window["closure_reason"] = row["closure_reason"]
        return window

    def review_window(row: dict, state: str) -> dict:
        window = {"window_start": row["window_start"], "window_end": row["window_end"], "state": state, "product_id": row["product_id"],
                  "reviews": row["reviews"], "negative_reviews": row["negative_reviews"]}
        if state == "closed":
            window["closure_reason"] = row["closure_reason"]
        return window

    review_rows = snapshot["open_review_windows"] + snapshot["review_windows"]
    per_product: dict[int, dict[str, int]] = {}
    for row in review_rows:
        totals = per_product.setdefault(row["product_id"], {"product_id": row["product_id"], "reviews": 0, "negative_reviews": 0})
        totals["reviews"] += row["reviews"]
        totals["negative_reviews"] += row["negative_reviews"]
    window_starts = [row["window_start_ms"] for row in snapshot["open_windows"] + snapshot["revenue_windows"] + review_rows]
    totals = snapshot["totals"]
    late_product_ids = {row["payload"]["product_id"] for row in snapshot["late_events"]}
    alert_product_ids = {row["product_id"] for row in snapshot["alerts"]}
    return {
        "available": True,
        "source": "StreamEngine (SQLite), one consistent read transaction",
        "tables": ["stream_meta", "counters", "order_state", "review_state", "realtime_revenue", "review_windows",
                   "review_alerts", "late_events", "dead_letters"],
        "checkpoint": snapshot["checkpoint"], "next_offset": snapshot["next_offset"],
        "watermark": snapshot["watermark"], "max_event_time": snapshot["max_event_time"], "finalized": snapshot["finalized"],
        "config": snapshot["config"],
        "time_range": {"first_window_start": iso_time(min(window_starts)) if window_starts else None,
                       "max_event_time": snapshot["max_event_time"]},
        "counters": snapshot["stats"],
        "totals_accepted": {"orders": totals["orders"], "revenue_cents": totals["revenue_cents"],
                            "revenue_ils": _ils(totals["revenue_cents"]), "reviews": totals["reviews"],
                            "negative_reviews": totals["negative_reviews"],
                            "note": "open and closed windows of accepted events; late events are NOT included"},
        "late_events": {"orders": totals["late_orders"], "order_cents": totals["late_order_cents"],
                        "order_ils": _ils(totals["late_order_cents"]), "reviews": totals["late_reviews"],
                        "recent": _bounded([{"event_id": row["event_id"], "kind": row["kind"], "product_id": row["payload"]["product_id"],
                                             "event_time": row["event_time"], "window_start": row["window_start"],
                                             "watermark_at_arrival": row["watermark"], "amount_cents": row["amount_cents"],
                                             "reason": row["reason"]} for row in snapshot["late_events"]], MAX_LATE)},
        "dead_letters": {"count": len(snapshot["dead_letters"]),
                         "recent": _bounded([{"source_offset": row["source_offset"], "reason": row["reason"], "payload": row["payload"]}
                                             for row in snapshot["dead_letters"]], MAX_DEAD_LETTERS)},
        "alerts": _bounded([{key: row[key] for key in ("product_id", "window_start", "negative_reviews", "trigger_event_id")}
                            for row in snapshot["alerts"]], MAX_ALERTS),
        "open_order_windows": _bounded([order_window(row, "open") for row in snapshot["open_windows"]], MAX_WINDOWS),
        "closed_order_windows": _bounded([order_window(row, "closed") for row in snapshot["revenue_windows"]], MAX_WINDOWS),
        "open_review_windows": _bounded([review_window(row, "open") for row in snapshot["open_review_windows"]], MAX_WINDOWS),
        "closed_review_windows": _bounded([review_window(row, "closed") for row in snapshot["review_windows"]], MAX_WINDOWS),
        "reviews_per_product": sorted(per_product.values(), key=lambda row: row["product_id"]),
        "product_ids_seen": sorted(set(per_product) | late_product_ids | alert_product_ids),
        "limits": "Order windows have no product dimension: the stream gives no revenue per product.",
    }


def _reconciliation(products: list[dict], batch_orders_range: dict, stream: dict[str, Any]) -> dict[str, Any]:
    names = {product["product_id"]: product["product_name"] for product in products}
    reasons = [
        "Batch revenue counts only paid orders, in ILS.",
        "Stream order events have no payment status and carry amount_cents (agorot): unpaid orders may be included.",
        "The two metrics are not proven to have the same meaning.",
        "Stream order windows have no product dimension, so revenue cannot be combined per product.",
    ]
    reconciliation: dict[str, Any] = {"combination_allowed": False, "reasons": reasons}
    if not stream["available"]:
        return reconciliation
    stream_ids = stream["product_ids_seen"]
    reconciliation["product_id_mapping"] = {
        "stream_product_ids": stream_ids,
        "missing_in_batch": [pid for pid in stream_ids if pid not in names],
        "batch_names": {str(pid): names.get(pid) for pid in stream_ids},
        "note": "Matched by number only; the stream contract has no product name, so the same meaning is not proven.",
    }
    batch_first, batch_last = (_day(batch_orders_range[key]) for key in ("first_order_date", "last_order_date"))
    stream_first, stream_last = (_day(stream["time_range"][key]) for key in ("first_window_start", "max_event_time"))
    overlap = None if None in (batch_first, batch_last, stream_first, stream_last) else batch_first <= stream_last and stream_first <= batch_last
    reconciliation["time_overlap"] = {"granularity": "date", "batch_paid_orders": [batch_first, batch_last],
                                      "stream": [stream_first, stream_last], "overlap": overlap}
    reasons.append({True: "The date ranges overlap: the same orders may appear in both sources.",
                    False: "The date ranges do not overlap: the sources describe different periods.",
                    None: "Overlap cannot be checked (a range is empty)."}[overlap])
    return reconciliation


def build_evidence(question: str, history: list[dict], *, warehouse_path: Path | str, stream_db: Path | str) -> Evidence:
    """history: [{"role": ..., "content": str}] of approved messages. The batch is read first, then the stream snapshot."""
    taken_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    executed: list[Executed] = []
    with closing(open_warehouse(warehouse_path)) as con:
        def run(name: str, params: list | None = None) -> list[dict]:
            executed.append(run_query(con, name, params))
            return executed[-1].rows
        products = run("product_metrics")
        paid_totals = run("paid_order_totals")[0]
        orders_range = run("paid_orders_time_range")[0]
        reviews_range = run("reviews_time_range")[0]
        mentioned = _mentioned_products(question, history, products)
        review_counts = {product["product_id"]: product["review_count"] for product in products}
        texts = {}
        for product in mentioned:
            rows = run("product_review_texts", [product["product_id"], MAX_REVIEW_TEXTS])
            total = review_counts[product["product_id"]]
            texts[str(product["product_id"])] = {"clean_reviews_total": total, "shown": len(rows), "truncated": total > len(rows),
                                                 "order": "negative first, then newest", "reviews": rows}
    stream = _stream_section(read_stream(stream_db))
    data = {
        "snapshot_id": f"snap-{next(_snapshot_counter):04d}-cp{stream.get('checkpoint')}-{uuid.uuid4().hex[:6]}",
        "taken_at": taken_at,
        "question": question,
        "units": UNITS,
        "mentioned_products": mentioned,
        "batch": {
            "source": "DuckDB warehouse built by dlt + dbt",
            "tables": ["marts.mart_product_reviews", "marts.fct_orders", "staging.stg_reviews"],
            "time_range": {"paid_orders_order_date": [orders_range["first_order_date"], orders_range["last_order_date"]],
                           "reviews_created_at": [reviews_range["first_created_at"], reviews_range["last_created_at"]]},
            "paid_orders_total": paid_totals,
            "clean_reviews_total": reviews_range["clean_reviews"],
            "products": products,
            "review_texts": texts,
        },
        "stream": stream,
        "reconciliation": _reconciliation(products, orders_range, stream),
        "queries": [item.record() for item in executed],
    }
    text = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)  # dates/decimals become strings
    return Evidence(json.loads(text), text, data["snapshot_id"], hashlib.sha256(text.encode("utf-8")).hexdigest())
