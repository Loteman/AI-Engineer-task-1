"""B4: windows, boundaries, late events, dead letters and the reconciliation report (60 s tumbling, out_of_order 0, grace 10)."""
from __future__ import annotations

import json
import tempfile
from datetime import timedelta
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import Event, StreamEngine, batch_truth, teaching_fixture
from streaming_lab.events import T0, iso_time
from streaming_lab.reporting import money

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}

# Hand computation of teaching_fixture(), second offsets from 10:00:00Z, walking the 17 deliveries by hand:
#   wm after offset 8 (order-d, 75 s) = 75 >= 60 + 10 -> window 0 closes (order-a 1000 + order-c 1500).
#   offset 9 order-late (25 s): window 0 already closed -> late (500). offset 11: amount 19.9 is not an integer -> dead letter.
#   wm after offset 12 (order-f, 135 s) = 135 >= 120 + 10 -> window 1 closes (order-b 2000 + order-d 3000).
#   offset 15 order-boundary at exactly 60 s belongs to window 1 (start inclusive), which is closed -> late (800).
#   wm after offset 16 (order-h, 195 s) = 195 >= 180 + 10 -> window 2 closes (order-e 2500 + order-f 1000).
#   window 3 (order-h 1200) stays open until finalize_demo. offsets 5 and 14 repeat event_ids -> duplicates.
HAND_WINDOWS = [  # (window start s, orders, cents, closure_reason, emitted_at_watermark s)
    (0, 2, 2500, "watermark", 75), (60, 2, 5000, "watermark", 135),
    (120, 2, 3500, "watermark", 195), (180, 1, 1200, "demo_end_of_input", 195),
]
HAND_LATE = [("order-late", 9, 0, 75, 500), ("order-boundary", 15, 60, 135, 800)]  # id, offset, window s, wm s, cents
HAND_REVIEWS = [(0, 5, 4, 4), (120, 5, 1, 0)]  # window s, product, reviews, negative


def order(key: str, millis: int, cents: int = 1000) -> Event:
    return Event(key, "order", T0 + timedelta(milliseconds=millis), 5, amount_cents=cents)


def secs(ms: int | None) -> float | None:
    return None if ms is None else (ms - int(T0.timestamp() * 1000)) / 1000


def teaching_part(exp: Experiment) -> None:
    deliveries = teaching_fixture()
    with tempfile.TemporaryDirectory() as tmp, StreamEngine(Path(tmp) / "teaching.sqlite", **CONFIG) as engine:
        results = [engine.ingest(d.event, offset=d.offset) for d in deliveries]
        before_finalize = engine.snapshot()
        snap = engine.finalize_demo()
    engine_windows = [(secs(w["window_start_ms"]), w["orders"], w["revenue_cents"], w["closure_reason"], secs(w["emitted_at_watermark_ms"]))
                      for w in snap["revenue_windows"]]
    exp.table("חלונות הכנסה: חישוב ידני מול המנוע", [
        {"window": f"{iso_time(int(T0.timestamp() * 1000) + h[0] * 1000)[11:19]}", "hand": f"{h[1]} orders, {h[2]} cents, {h[3]}@wm+{h[4]}s",
         "engine": f"{e[1]} orders, {e[2]} cents, {e[3]}@wm+{e[4]}s", "equal": h == e} for h, e in zip(HAND_WINDOWS, engine_windows)])
    exp.check("revenue windows: engine rows == hand computation (4 windows, orders, cents, reason, emission watermark)",
              engine_windows == [tuple(h) for h in HAND_WINDOWS])
    engine_reviews = [(secs(w["window_start_ms"]), w["product_id"], w["reviews"], w["negative_reviews"]) for w in snap["review_windows"]]
    exp.check("review windows: engine rows == hand computation", engine_reviews == HAND_REVIEWS)
    exp.check("window 3 stayed open until finalize_demo (1 open order window before it)", len(before_finalize["open_windows"]) == 1
              and before_finalize["open_windows"][0]["revenue_cents"] == 1200)

    late = [(r["event_id"], r["source_offset"], secs(r["window_start_ms"]), secs(r["watermark_ms"]), r["amount_cents"]) for r in snap["late_events"]]
    exp.table("late_events", [{"event_id": r["event_id"], "source_offset": r["source_offset"], "window_start": r["window_start"],
                               "watermark_at_arrival": r["watermark"], "amount_cents": r["amount_cents"], "reason": r["reason"]}
                              for r in snap["late_events"]])
    exp.check("late_events: rows == hand computation (order-late @offset 9, order-boundary @offset 15)", late == HAND_LATE)

    dead = snap["dead_letters"]
    exp.table("dead_letters", [{"source_offset": r["source_offset"], "reason": r["reason"], "payload": json.dumps(r["payload"], ensure_ascii=False)} for r in dead])
    exp.check("dead_letters: exactly one row, offset 11, reason mentions amount_cents, payload keeps the input",
              len(dead) == 1 and dead[0]["source_offset"] == 11 and "amount_cents" in dead[0]["reason"]
              and dead[0]["payload"]["event_id"] == "bad-money" and dead[0]["payload"]["amount_cents"] == 19.9)
    exp.check("checkpoint advanced past the invalid event: offset 11 -> status invalid, checkpoint 11; offset 12 processed next",
              results[11]["status"] == "invalid" and results[11]["checkpoint"] == 11 and results[12]["status"] == "accepted"
              and snap["checkpoint"] == len(deliveries) - 1)

    totals, truth = snap["totals"], batch_truth(deliveries)
    accepted, late_cents = totals["revenue_cents"], totals["late_order_cents"]
    exp.table("דוח התאמה (בתוך נתוני הזרם)", [
        {"item": "accepted (stream, windows)", "orders": totals["orders"], "cents": accepted, "ILS": money(accepted)},
        {"item": "late_events (stream, side output)", "orders": totals["late_orders"], "cents": late_cents, "ILS": money(late_cents)},
        {"item": "accepted + late", "orders": totals["orders"] + totals["late_orders"], "cents": accepted + late_cents, "ILS": money(accepted + late_cents)},
        {"item": "batch_truth (valid unique events, same input)", "orders": truth["orders"], "cents": truth["revenue_cents"], "ILS": money(truth["revenue_cents"])},
    ])
    exp.result("accepted / late / total cents", f"{accepted} / {late_cents} / {accepted + late_cents}")
    exp.result("accepted / late / total ILS", f"{money(accepted)} / {money(late_cents)} / {money(accepted + late_cents)}")
    exp.check("accepted == 12200 cents (122.00 ILS), 7 orders", accepted == 12200 and totals["orders"] == 7)
    exp.check("late == 1300 cents (13.00 ILS), 2 orders", late_cents == 1300 and totals["late_orders"] == 2)
    exp.check("accepted + late == batch_truth: 13500 cents (135.00 ILS), 9 orders",
              accepted + late_cents == truth["revenue_cents"] == 13500 and totals["orders"] + totals["late_orders"] == truth["orders"] == 9)
    exp.check("duplicates == 2 (offsets 5 and 14), invalid == 1", snap["stats"]["duplicates"] == 2 and snap["stats"]["invalid"] == 1)
    exp.note("דוח ההתאמה הוא שוויון בתוך נתוני הזרם בלבד (מתקבל + מאוחר = חישוב מלא של אותן הזמנות תקינות וייחודיות). "
             "אין כאן חיבור להכנסות ההיסטוריות של ה-Batch, שהן הזמנות paid בשקלים ממקור אחר.")


def boundary_part(exp: Experiment) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        # (a) start inclusive, end exclusive: 59.999 s -> window 0, exactly 60.000 s -> window 1
        with StreamEngine(Path(tmp) / "start.sqlite", **CONFIG) as engine:
            engine.ingest(order("at-59.999", 59_999), offset=0)
            engine.ingest(order("at-60.000", 60_000), offset=1)
            windows = {secs(w["window_start_ms"]): (w["orders"], w["revenue_cents"]) for w in engine.snapshot()["open_windows"]}
        exp.result("boundary a: open windows {start s: (orders, cents)}", windows)
        exp.check("event at 59.999 s -> window [0,60); event exactly at 60.000 s -> window [60,120) (start inclusive, end exclusive)",
                  windows == {0.0: (1, 1000), 60.0: (1, 1000)})
        # (b) the closing instant: DB1 watermark == window_end + grace (70.000 s), DB2 watermark 1 ms earlier (69.999 s)
        rows = {}
        for name, closing_ms in (("watermark == end+grace (70.000 s)", 70_000), ("1 ms earlier (69.999 s)", 69_999)):
            with StreamEngine(Path(tmp) / f"close-{closing_ms}.sqlite", **CONFIG) as engine:
                engine.ingest(order("first", 5_000), offset=0)
                step = engine.ingest(order("advance", closing_ms), offset=1)
                probe = engine.ingest(order("probe", 30_000, 700), offset=2)  # belongs to window 0
                snap = engine.snapshot()
            rows[closing_ms] = (step["closed_windows"], probe["status"], [secs(w["window_start_ms"]) for w in snap["revenue_windows"]], snap["totals"])
            exp.table(f"גבול סגירה: {name}", [{"watermark_s": secs(snap["watermark_ms"]), "window 0 closed": bool(snap["revenue_windows"]),
                                              "closed_windows returned": step["closed_windows"], "probe order at 30 s": probe["status"],
                                              "emitted_at_watermark_s": secs(snap["revenue_windows"][0]["emitted_at_watermark_ms"]) if snap["revenue_windows"] else None}])
        exp.check("watermark == window_end + grace (70.000 s) closes window 0; a later order for that window is late",
                  rows[70_000][0] == 1 and rows[70_000][1] == "late" and rows[70_000][2] == [0.0] and rows[70_000][3]["late_orders"] == 1)
        exp.check("watermark 1 ms earlier (69.999 s) does NOT close window 0; a later order for that window is accepted",
                  rows[69_999][0] == 0 and rows[69_999][1] == "accepted" and rows[69_999][2] == [] and rows[69_999][3]["late_orders"] == 0)


def main() -> bool:
    configure_stdout()
    exp = Experiment("streaming", "b4_windows_lateness", "B4 - חלונות, איחור, dead letters ודוח התאמה",
                     input_desc="teaching_fixture() (17 מסירות) לחישוב ידני ודוח התאמה; שני קלטים קטנים מותאמים (3 הזמנות לכל אחד) למקרי גבול, מסד חדש לכל בדיקה",
                     settings=CONFIG)
    teaching_part(exp)
    boundary_part(exp)
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
