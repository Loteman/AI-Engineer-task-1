"""B6: a repeated event_id does not add revenue; replaying a saved offset changes nothing, also after reopening the SQLite file."""
from __future__ import annotations

import tempfile
from datetime import timedelta
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import Delivery, Event, StreamEngine, teaching_fixture
from streaming_lab.events import T0
from streaming_lab.reporting import canonical_results

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}


def duplicate_part(exp: Experiment, tmp: Path) -> None:
    first = Event("dup-1", "order", T0 + timedelta(seconds=5), 5, amount_cents=2000)
    with StreamEngine(tmp / "dup.sqlite", **CONFIG) as engine:
        engine.ingest(first, offset=0)
        before = engine.snapshot()
        result = engine.ingest(first, offset=1)  # same event_id, new offset
        after = engine.snapshot()
    exp.table("אותו event_id במיקום חדש", [
        {"step": "offset 0: order dup-1, 2000 cents", "revenue_cents": before["totals"]["revenue_cents"], "orders": before["totals"]["orders"],
         "duplicates": before["stats"]["duplicates"], "checkpoint": before["checkpoint"]},
        {"step": "offset 1: same event_id", "revenue_cents": after["totals"]["revenue_cents"], "orders": after["totals"]["orders"],
         "duplicates": after["stats"]["duplicates"], "checkpoint": after["checkpoint"]}])
    exp.check("same event_id at a new offset: status duplicate", result["status"] == "duplicate")
    exp.check("revenue and orders unchanged (2000 cents, 1 order)",
              before["totals"] == after["totals"] and after["totals"]["revenue_cents"] == 2000 and after["totals"]["orders"] == 1)
    exp.check("duplicates counter +1 (0 -> 1) and checkpoint advanced 0 -> 1",
              (before["stats"]["duplicates"], after["stats"]["duplicates"], before["checkpoint"], after["checkpoint"]) == (0, 1, 0, 1))


def replay_part(exp: Experiment, tmp: Path) -> None:
    deliveries = teaching_fixture()
    path = tmp / "replay.sqlite"
    with StreamEngine(path, **CONFIG) as engine:
        for d in deliveries[:15]:  # stop mid-stream so that some windows are open and some closed
            engine.ingest(d.event, offset=d.offset)
        mid = canonical_results(engine.snapshot())
        statuses = [engine.ingest(d.event, offset=d.offset)["status"] for d in deliveries[:15]]
        conflicting = engine.ingest(Event("other", "order", T0, 5, amount_cents=999_999), offset=3)["status"]
        mid_after = canonical_results(engine.snapshot())
        for d in deliveries[15:]:
            engine.ingest(d.event, offset=d.offset)
        engine.finalize_demo()
        final = canonical_results(engine.snapshot())
        replay_final = [engine.ingest(d.event, offset=d.offset)["status"] for d in deliveries]
        final_after = canonical_results(engine.snapshot())
    with StreamEngine(path, **CONFIG) as reopened:  # a new connection to the same SQLite file
        reopened_before = canonical_results(reopened.snapshot())
        replay_reopened = [reopened.ingest(d.event, offset=d.offset)["status"] for d in deliveries]
        reopened_after = canonical_results(reopened.snapshot())
    exp.result("replay statuses (15 offsets, open windows)", sorted(set(statuses)))
    exp.result("replay statuses after finalize / after reopen", f"{sorted(set(replay_final))} / {sorted(set(replay_reopened))}")
    exp.result("state at the end (checkpoint, accepted cents, late cents, duplicates)",
               [final["checkpoint"], final["totals"]["revenue_cents"], final["totals"]["late_order_cents"], final["stats"]["duplicates"]])
    exp.check("replay of 15 saved offsets mid-stream: all 'replayed', canonical_results identical before/after",
              set(statuses) == {"replayed"} and mid == mid_after)
    exp.check("replay of a saved offset with a different payload is ignored too (state unchanged)",
              conflicting == "replayed" and mid == mid_after)
    exp.check("replay of all 17 offsets after finalize_demo: all 'replayed', canonical_results identical",
              set(replay_final) == {"replayed"} and final == final_after)
    exp.check("reopening the SQLite file gives the same canonical_results as before closing", reopened_before == final)
    exp.check("replay of all 17 offsets after reopening: all 'replayed', canonical_results identical",
              set(replay_reopened) == {"replayed"} and reopened_after == reopened_before)
    exp.check("revenue after replay storms stays 12200 accepted + 1300 late", final["totals"]["revenue_cents"] == 12200
              and reopened_after["totals"]["late_order_cents"] == 1300)


def main() -> bool:
    configure_stdout()
    exp = Experiment("streaming", "b6_duplicates_replay", "B6 - כפילויות וקריאה חוזרת",
                     input_desc="(א) הזמנה אחת של 2000 אגורות ואותו event_id במיקום חדש; (ב) teaching_fixture() (17 מסירות, כולל 2 כפילויות) עם replay של offsets שכבר נשמרו, לפני ואחרי finalize ולאחר פתיחת קובץ ה-SQLite מחדש",
                     settings=CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        duplicate_part(exp, Path(tmp))
        replay_part(exp, Path(tmp))
    exp.note("replay של offset קטן או שווה ל-checkpoint מחזיר 'replayed' לפני כל עיבוד; כפילות (אותו event_id במיקום חדש) מקדמת את ה-checkpoint ומגדילה רק את מונה duplicates. "
             "ניסויי קריסה (before_commit / after_commit) הם הרחבת רשות ולא בוצעו.")
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
