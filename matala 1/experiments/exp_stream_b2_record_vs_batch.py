"""B2: one record at a time vs small batches give the same canonical results (fresh DB per path, same order)."""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from _report import Experiment, configure_stdout
from streaming_lab import StreamEngine, batch_truth, generate_order_fixture, run_live, run_microbatch, teaching_fixture
from streaming_lab.reporting import canonical_results

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}
MICROBATCH = {"max_batch_size": 5, "max_wait_s": 0.2}
INTERVAL_S = 0.002


def direct(deliveries, db: Path) -> dict:
    with StreamEngine(db, **CONFIG) as engine:
        for delivery in deliveries:
            engine.ingest(delivery.event, offset=delivery.offset)
        return {"canonical": canonical_results(engine.finalize_demo())}


async def live(deliveries, db: Path) -> dict:
    with StreamEngine(db, **CONFIG) as engine:
        state = await run_live(engine, deliveries, duration_s=None, interval_s=INTERVAL_S, finalize=True)
    return {"canonical": canonical_results(state["snapshot"]), "state": state}


async def microbatch(deliveries, db: Path) -> dict:
    with StreamEngine(db, **CONFIG) as engine:
        state = await run_microbatch(engine, deliveries, duration_s=None, interval_s=INTERVAL_S, finalize=True, **MICROBATCH)
    return {"canonical": canonical_results(state["snapshot"]), "state": state}


async def compare(exp: Experiment, label: str, deliveries) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        a = direct(deliveries, Path(tmp) / "direct.sqlite")
        b = await live(deliveries, Path(tmp) / "live.sqlite")
        c = await microbatch(deliveries, Path(tmp) / "microbatch.sqlite")
    n = len(deliveries)
    live_state, mb = b["state"], c["state"]
    exp.table(f"{label}: מדדי ריצה", [
        {"path": "direct engine.ingest loop", "produced": "-", "consumed": "-", "batch_sizes": "-", "flush_counts": "-"},
        {"path": "run_live", "produced": live_state["produced"], "consumed": live_state["consumed"], "batch_sizes": "-",
         "flush_counts": "-"},
        {"path": f"run_microbatch {MICROBATCH}", "produced": mb["produced"], "consumed": mb["consumed"],
         "batch_sizes": mb["batch_sizes"], "flush_counts": mb["flush_counts"]},
    ])
    if n < 50:  # the 317-delivery input has 64 batches; its batch_sizes are listed in the results table instead
        exp.table(f"{label}: פירוט קבוצות", [
            {k: d[k] for k in ("index", "size", "flush_reason", "collection_wait_s", "first_offset", "last_offset")}
            for d in mb["batch_details"]])
    exp.result(f"{label}: deliveries in input", n)
    exp.result(f"{label}: live produced/consumed", f"{live_state['produced']}/{live_state['consumed']}")
    exp.result(f"{label}: microbatch produced/consumed", f"{mb['produced']}/{mb['consumed']}")
    exp.result(f"{label}: microbatch batch_sizes", mb["batch_sizes"])
    exp.result(f"{label}: microbatch flush_counts", mb["flush_counts"])
    exp.result(f"{label}: stats", a["canonical"]["stats"])
    exp.check(f"{label}: canonical_results direct == run_live", a["canonical"] == b["canonical"])
    exp.check(f"{label}: canonical_results direct == run_microbatch", a["canonical"] == c["canonical"])
    exp.check(f"{label}: run_live produced == consumed == {n}", live_state["produced"] == live_state["consumed"] == n)
    exp.check(f"{label}: run_microbatch produced == consumed == {n}", mb["produced"] == mb["consumed"] == n)
    exp.check(f"{label}: sum(batch_sizes) == consumed", sum(mb["batch_sizes"]) == mb["consumed"])
    exp.check(f"{label}: checkpoint == {n - 1} in all three paths",
              {a["canonical"]["checkpoint"], b["canonical"]["checkpoint"], c["canonical"]["checkpoint"]} == {n - 1})
    exp.check(f"{label}: no batch larger than max_batch_size", max(mb["batch_sizes"]) <= MICROBATCH["max_batch_size"])
    return a["canonical"]


async def main() -> bool:
    configure_stdout()
    exp = Experiment("streaming", "b2_record_vs_batch", "B2 - רשומה מול קבוצה",
                     input_desc="teaching_fixture() (17 מסירות) ו-generate_order_fixture(300, seed=7), בסדר המקור ללא מיון; מסד SQLite חדש לכל מסלול",
                     settings={**CONFIG, **MICROBATCH, "interval_s": INTERVAL_S, "queue_maxsize": 8, "finalize": "finalize_demo / finalize=True"})
    teaching = teaching_fixture()
    canonical = await compare(exp, "teaching", teaching)
    truth = batch_truth(teaching)
    exp.check("teaching: accepted + late cents == batch_truth cents",
              canonical["totals"]["revenue_cents"] + canonical["totals"]["late_order_cents"] == truth["revenue_cents"])
    await compare(exp, "orders300", generate_order_fixture(300, seed=7))
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if asyncio.run(main()) else 1)
