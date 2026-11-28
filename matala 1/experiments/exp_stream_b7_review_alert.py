"""B7: product 5 gets exactly one alert at the third negative review of a window; a fourth/fifth only raises the counter."""
from __future__ import annotations

import tempfile
from datetime import timedelta
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import Delivery, Event, StreamEngine, generate_review_fixture, teaching_fixture
from streaming_lab.events import T0, window_start_ms

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}


def counters(engine: StreamEngine) -> tuple[int, int]:
    """(negative reviews of product 5 in the 10:00 window, alerts emitted); the window stays open during this run."""
    snap = engine.snapshot()
    negative = [w["negative_reviews"] for w in snap["open_review_windows"] if w["product_id"] == 5 and w["window_start_ms"] == window_start_ms(T0)]
    return (negative[0] if negative else 0), len(snap["alerts"])


def main() -> bool:
    configure_stdout()
    deliveries = generate_review_fixture()
    extra = Event("review-extra", "review", T0 + timedelta(seconds=20), 5, rating=2, text="גם אצלי התקלקל")
    exp = Experiment("streaming", "b7_review_alert", "B7 - התראת ביקורות שליליות",
                     input_desc="generate_review_fixture() (5 ביקורות ייחודיות וניסיון חוזר אחד; מוצר 5: דירוגים 1,2,1,1 בחלון הראשון) + מסירה מותאמת נוספת "
                                "(review-extra, מוצר 5, דירוג 2, שנייה 20) ו-teaching_fixture()",
                     settings=CONFIG)
    steps = []
    with tempfile.TemporaryDirectory() as tmp, StreamEngine(Path(tmp) / "alerts.sqlite", **CONFIG) as engine:
        for d in deliveries + [Delivery(len(deliveries), extra)]:
            result = engine.ingest(d.event, offset=d.offset)
            negative, alerts = counters(engine)
            steps.append({"offset": d.offset, "event_id": d.event.event_id, "rating": d.event.rating, "status": result["status"],
                          "product5_negative_in_window0": negative, "alerts": alerts})
        exp.table("מונה השלילות והתראות אחרי כל מסירה", steps)
        final = engine.finalize_demo()
    by_id = {s["event_id"]: s for s in steps if s["status"] == "accepted"}
    exp.check("alerts stay 0 while the window holds 1 and 2 negative reviews",
              by_id["review-1"]["alerts"] == 0 and by_id["review-2"]["alerts"] == 0)
    exp.check("third negative review (review-3) creates exactly one alert (counter 3)",
              by_id["review-3"]["product5_negative_in_window0"] == 3 and by_id["review-3"]["alerts"] == 1)
    exp.check("fourth negative review (review-4): counter 4, still one alert",
              by_id["review-4"]["product5_negative_in_window0"] == 4 and by_id["review-4"]["alerts"] == 1)
    exp.check("extra custom negative review in the same window: counter 5, still one alert",
              by_id["review-extra"]["product5_negative_in_window0"] == 5 and by_id["review-extra"]["alerts"] == 1)
    exp.check("the producer retry of review-1 (offset 2) is a duplicate and does not raise the counter",
              steps[2]["status"] == "duplicate" and steps[2]["product5_negative_in_window0"] == steps[1]["product5_negative_in_window0"])
    alert = final["alerts"][0]
    exp.table("review_alerts", [{k: alert[k] for k in ("product_id", "window_start", "negative_reviews", "trigger_event_id", "emitted_at_watermark")}])
    window0 = [w for w in final["review_windows"] if w["product_id"] == 5 and w["window_start"].endswith("10:00:00.000+00:00")][0]
    exp.table("review_windows (after finalize_demo)", [{k: w[k] for k in ("window_start", "product_id", "reviews", "negative_reviews", "closure_reason")}
                                                       for w in final["review_windows"]])
    exp.check("exactly one alert row: product 5, window 10:00, trigger review-3, count at trigger 3",
              len(final["alerts"]) == 1 and (alert["product_id"], alert["trigger_event_id"], alert["negative_reviews"]) == (5, "review-3", 3)
              and final["stats"]["alerts_emitted"] == 1)
    exp.check("window counter ends at 5 reviews / 5 negative (alert row keeps the count at trigger time)",
              (window0["reviews"], window0["negative_reviews"]) == (5, 5))
    exp.check("product 3 (one 5-star review in the next window) has no alert", all(a["product_id"] == 5 for a in final["alerts"]))

    with tempfile.TemporaryDirectory() as tmp, StreamEngine(Path(tmp) / "teaching.sqlite", **CONFIG) as engine:
        for d in teaching_fixture():
            engine.ingest(d.event, offset=d.offset)
        teaching = engine.finalize_demo()
    t_window0 = [w for w in teaching["review_windows"] if w["window_start"].endswith("10:00:00.000+00:00")][0]
    exp.check("teaching_fixture(): one alert for product 5 (4 negative reviews in window 10:00, review-3 triggered it)",
              len(teaching["alerts"]) == 1 and teaching["alerts"][0]["product_id"] == 5
              and teaching["alerts"][0]["trigger_event_id"] == "review-3" and t_window0["negative_reviews"] == 4
              and teaching["stats"]["alerts_emitted"] == 1)
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
