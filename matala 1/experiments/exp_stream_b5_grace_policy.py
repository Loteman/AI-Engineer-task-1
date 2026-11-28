"""B5: grace policy 0 / 10 / 120 on generate_order_fixture(300, seed=7): late counts, revenue, window closing delay."""
from __future__ import annotations

import statistics
import tempfile
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import StreamEngine, batch_truth, generate_order_fixture
from streaming_lab.reporting import money

CONFIG = {"window_seconds": 60, "out_of_order_seconds": 0, "alert_threshold": 3}
# Course README reference: grace -> (accepted orders, late orders, accepted revenue in cents)
README = {0: (279, 21, 5691690), 10: (286, 14, 5795430), 120: (300, 0, 6124170)}


def run(deliveries, grace: int) -> dict:
    with tempfile.TemporaryDirectory() as tmp, StreamEngine(Path(tmp) / f"grace{grace}.sqlite", grace_seconds=grace, **CONFIG) as engine:
        for delivery in deliveries:
            engine.ingest(delivery.event, offset=delivery.offset)
        during = engine.snapshot()  # before finalize_demo: only windows closed by the watermark
        engine.finalize_demo()
        final = engine.snapshot()
    delays = [(w["emitted_at_watermark_ms"] - w["window_end_ms"]) / 1000 for w in during["revenue_windows"]]
    return {"during": during, "final": final, "delays": delays}


def main() -> bool:
    configure_stdout()
    deliveries = generate_order_fixture(300, seed=7)
    truth = batch_truth(deliveries)
    exp = Experiment("streaming", "b5_grace_policy", "B5 - מדיניות Grace",
                     input_desc=f"generate_order_fixture(300, seed=7): {len(deliveries)} מסירות ({truth['unique_events']} הזמנות ייחודיות, "
                                f"{len(deliveries) - truth['unique_events']} כפילויות), אותו סדר בכל הריצות, מסד חדש לכל Grace",
                     settings={**CONFIG, "grace_seconds": [0, 10, 120], "finalize": "finalize_demo בסוף הקלט"})
    runs = {grace: run(deliveries, grace) for grace in README}
    table = []
    for grace, r in runs.items():
        totals, stats = r["final"]["totals"], r["final"]["stats"]
        delays = r["delays"]
        table.append({
            "grace_s": grace, "accepted": stats["accepted_orders"], "late": totals["late_orders"],
            "accepted_revenue_ILS": money(totals["revenue_cents"]), "late_revenue_ILS": money(totals["late_order_cents"]),
            "accepted+late": stats["accepted_orders"] + totals["late_orders"],
            "total_cents": totals["revenue_cents"] + totals["late_order_cents"], "duplicates": stats["duplicates"],
            "windows_closed_by_watermark": len(delays), "windows_closed_at_end": stats["revenue_windows_emitted"] - len(delays),
            "closing_delay_s min/mean/max": f"{min(delays):.1f} / {statistics.mean(delays):.1f} / {max(delays):.1f}" if delays else "-",
        })
        a, l, cents = README[grace]
        exp.check(f"grace {grace}: accepted/late == README reference {a}/{l}", (stats["accepted_orders"], totals["late_orders"]) == (a, l))
        exp.check(f"grace {grace}: accepted revenue == README reference {money(cents)}", totals["revenue_cents"] == cents)
        exp.check(f"grace {grace}: accepted + late == 300 and total cents == 6124170 (= batch_truth)",
                  stats["accepted_orders"] + totals["late_orders"] == 300
                  and totals["revenue_cents"] + totals["late_order_cents"] == truth["revenue_cents"] == 6124170)
        exp.check(f"grace {grace}: every watermark-closed window was emitted at watermark >= window_end + grace (min delay {min(delays):.1f}s)",
                  min(delays) >= grace)
    exp.table("השוואת מדיניות Grace (אותו קלט, מסדים חדשים)", table)
    mean_delay = {g: statistics.mean(r["delays"]) for g, r in runs.items()}
    exp.result("mean closing delay (s) per grace", {g: round(v, 2) for g, v in mean_delay.items()})
    exp.check("more grace -> fewer late events (21 > 14 > 0)",
              runs[0]["final"]["totals"]["late_orders"] > runs[10]["final"]["totals"]["late_orders"] > runs[120]["final"]["totals"]["late_orders"])
    exp.check("more grace -> later closing (mean emission delay increases with grace)", mean_delay[0] < mean_delay[10] < mean_delay[120])
    exp.note("הסבר: חלון נסגר רק כש-watermark >= סוף החלון + Grace. Grace גדול יותר משאיר את החלון פתוח זמן אירוע ארוך יותר, ולכן הזמנה שהגיעה "
             "באיחור (עד Grace שניות אחרי סוף החלון) עדיין נספרת בחלון שלה ולא נשמרת ב-late_events - פחות איחורים ודיוק גבוה יותר. "
             "המחיר: התוצאה של כל חלון מתפרסמת מאוחר יותר (כמעט בדיוק Grace שניות אחרי סוף החלון), כלומר השהיה גדולה יותר עד שהמספר הסופי זמין. "
             "Grace קטן מפרסם מהר אך מעביר הזמנות מאוחרות ל-late_events. זה איזון בין שלמות לבין השהיה; כאן Grace 120 תופס את כל ההזמנות (מקסימום האיחור ב-fixture הוא עד 90 שניות בהגעה).")
    exp.note("זמן הסגירה נמדד בזמן אירוע (emitted_at_watermark - window_end) לחלונות שנסגרו בפועל על ידי ה-watermark; חלונות שנותרו פתוחים בסוף הקלט נסגרו ב-finalize_demo ואינם נספרים.")
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
