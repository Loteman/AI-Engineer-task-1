"""B3: the three flush reasons of run_microbatch (max_size, max_wait, final_drain), asserted as timing invariants."""
from __future__ import annotations

import asyncio
import tempfile
import time
from datetime import timedelta
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import Delivery, Event, StreamEngine, run_microbatch
from streaming_lab.events import T0

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}
TOLERANCE_S = 0.04  # Windows timer resolution is about 16 ms


def orders(count: int) -> list[Delivery]:
    """All inside the first 60 s window, so no business window can close during the run."""
    return [Delivery(i, Event(f"b3-{i}", "order", T0 + timedelta(seconds=5 + i), 5, amount_cents=1000 + i)) for i in range(count)]


class Timed:
    """Iterator that records when the producer pulled each delivery (= its arrival time)."""

    def __init__(self, deliveries: list[Delivery]):
        self.items, self.arrivals = iter(deliveries), []

    def __iter__(self):
        return self

    def __next__(self) -> Delivery:
        item = next(self.items)
        self.arrivals.append(time.perf_counter())
        return item


async def scenario(deliveries: list[Delivery], *, interval_s: float, max_batch_size: int, max_wait_s: float) -> dict:
    source, flushed_at = Timed(deliveries), []
    with tempfile.TemporaryDirectory() as tmp, StreamEngine(Path(tmp) / "b3.sqlite", **CONFIG) as engine:
        state = await run_microbatch(engine, source, duration_s=None, interval_s=interval_s, max_batch_size=max_batch_size,
                                     max_wait_s=max_wait_s, on_snapshot=lambda _: flushed_at.append(time.perf_counter()))
        snapshot = engine.snapshot()
        wm_before = snapshot["watermark_ms"]
        finalized = engine.finalize_demo()
    return {"state": state, "arrivals": source.arrivals, "flushed_at": flushed_at, "snapshot": snapshot,
            "finalized": finalized, "wm_before": wm_before}


def basic_checks(exp: Experiment, name: str, run: dict, n: int) -> None:
    state = run["state"]
    exp.check(f"{name}: sum(batch_sizes) {sum(state['batch_sizes'])} == consumed {state['consumed']} == events {n}",
              sum(state["batch_sizes"]) == state["consumed"] == state["produced"] == n)
    exp.check(f"{name}: checkpoint == {n - 1} (every event committed)", run["snapshot"]["checkpoint"] == n - 1)


def max_wait_invariants(run: dict, max_wait_s: float, gap_s: float) -> dict[str, bool]:
    """Every batch was released by the timer, before the next event arrived."""
    state, details = run["state"], run["state"]["batch_details"]
    waits = [d["collection_wait_s"] for d in details]
    first_arrival = run["arrivals"]
    # batch k holds exactly one event (arrival k); the next event (k+1) arrives only after the batch was flushed
    flush_before_next = [run["flushed_at"][k] < run["arrivals"][k + 1] for k in range(len(details) - 1)]
    return {
        "all flushes are max_wait": state["flush_counts"]["max_wait"] == len(details) and state["flush_counts"]["final_drain"] == 0,
        "every batch partial (size < max_batch_size)": all(d["size"] < state["max_batch_size"] for d in details),
        "collection_wait ~ max_wait_s (>= max_wait_s - tol)": all(w >= max_wait_s - TOLERANCE_S for w in waits),
        "collection_wait clearly below the arrival gap": all(w < gap_s * 0.6 for w in waits),
        "batch flushed before the next event arrived": all(flush_before_next) and len(first_arrival) == state["produced"],
    }


def final_drain_invariants(run: dict, max_wait_s: float) -> dict[str, bool]:
    state, snapshot, finalized = run["state"], run["snapshot"], run["finalized"]
    return {
        "single batch released as final_drain": state["flush_counts"] == {"max_size": 0, "max_wait": 0, "final_drain": 1},
        "partial batch (size < max_batch_size)": 0 < state["final_partial_batch_size"] < state["max_batch_size"],
        "released without waiting for the timer (collection_wait < max_wait_s / 4)": state["batch_wait_s"][0] < max_wait_s / 4,
        "run ended long before max_wait_s": state["elapsed_s"] < max_wait_s / 2,
        "no business window closed by final_drain": snapshot["revenue_windows"] == [] and snapshot["stats"]["revenue_windows_emitted"] == 0
        and len(snapshot["open_windows"]) >= 1 and not snapshot["finalized"],
        "finalize_demo then closes it as demo_end_of_input, watermark unchanged":
            [w["closure_reason"] for w in finalized["revenue_windows"]] == ["demo_end_of_input"]
            and finalized["watermark_ms"] == run["wm_before"],
    }


async def main() -> bool:
    configure_stdout()
    exp = Experiment("streaming", "b3_batch_size_time_end", "B3 - גודל, זמן וסיום של קבוצות",
                     input_desc="הזמנות סינתטיות בתוך חלון אחד של 60 שניות (כדי שלא ייסגר חלון עסקי בזמן הריצה), בסדר המקור; מסד חדש לכל תרחיש",
                     settings={**CONFIG, "queue_maxsize": 8, "tolerance_s": TOLERANCE_S})

    # 1) max_size: arrivals much faster than max_wait_s, the size limit is always reached first
    run = await scenario(orders(12), interval_s=0.005, max_batch_size=4, max_wait_s=2.0)
    state = run["state"]
    basic_checks(exp, "max_size", run, 12)
    exp.table("תרחיש max_size (12 אירועים, interval 5ms, max_batch_size=4, max_wait_s=2.0)", state["batch_details"])
    exp.result("max_size: batch_sizes / flush_counts", f"{state['batch_sizes']} / {state['flush_counts']}")
    exp.check("max_size: every batch released by the size limit before the timer",
              state["flush_counts"] == {"max_size": 3, "max_wait": 0, "final_drain": 0} and set(state["batch_sizes"]) == {4}
              and all(w < 2.0 / 4 for w in state["batch_wait_s"]))

    # 2) max_wait: the arrival gap (0.6 s) is far larger than max_wait_s (0.15 s); only the timer can release a partial batch
    max_wait_s, gap_s = 0.15, 0.6
    run = await scenario(orders(4), interval_s=gap_s, max_batch_size=10, max_wait_s=max_wait_s)
    state = run["state"]
    basic_checks(exp, "max_wait", run, 4)
    exp.table(f"תרחיש max_wait (4 אירועים, פער הגעה {gap_s}s, max_batch_size=10, max_wait_s={max_wait_s})", state["batch_details"])
    exp.result("max_wait: batch_sizes / flush_counts", f"{state['batch_sizes']} / {state['flush_counts']}")
    exp.result("max_wait: collection_wait_s per batch", state["batch_wait_s"])
    for description, ok in max_wait_invariants(run, max_wait_s, gap_s).items():
        exp.check(f"max_wait: {description}", ok)

    # 3) final_drain: 3 events, the source ends; the timer (5 s) is far away
    max_wait_s = 5.0
    run = await scenario(orders(3), interval_s=0.01, max_batch_size=10, max_wait_s=max_wait_s)
    state = run["state"]
    basic_checks(exp, "final_drain", run, 3)
    exp.table("תרחיש final_drain (3 אירועים, max_batch_size=10, max_wait_s=5.0)", state["batch_details"])
    exp.result("final_drain: batch_sizes / flush_counts", f"{state['batch_sizes']} / {state['flush_counts']}")
    exp.result("final_drain: elapsed_s", state["elapsed_s"])
    exp.result("final_drain: open windows after the run / emitted", f"{len(run['snapshot']['open_windows'])} / {run['snapshot']['stats']['revenue_windows_emitted']}")
    for description, ok in final_drain_invariants(run, max_wait_s).items():
        exp.check(f"final_drain: {description}", ok)

    # stability: compact versions of the two timing scenarios, repeated 5 times in a row
    for i in range(1, 6):
        gap, wait = 0.3, 0.08
        timer = await scenario(orders(3), interval_s=gap, max_batch_size=10, max_wait_s=wait)
        drain = await scenario(orders(3), interval_s=0.01, max_batch_size=10, max_wait_s=2.0)
        results = {**max_wait_invariants(timer, wait, gap), **{"drain " + k: v for k, v in final_drain_invariants(drain, 2.0).items()}}
        exp.check(f"stability repeat {i}/5: {len(results)} timing invariants hold "
                  f"(waits {[round(w, 3) for w in timer['state']['batch_wait_s']]})", all(results.values()))
    exp.note("הבדיקות מבוססות על שמורים (invariants) עם סבולת של 40ms ולא על גדלי קבוצה מדויקים בתרחיש הזמן; "
             "ב-max_wait הפער בין הגעות גדול פי 4 מ-max_wait_s, ובדיקת 'נשלח לפני האירוע הבא' משתמשת בזמני ההגעה שנמדדו בפועל.")
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if asyncio.run(main()) else 1)
