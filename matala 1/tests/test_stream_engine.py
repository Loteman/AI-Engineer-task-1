"""Part B tests: record vs batch, flush reasons, windows and lateness, grace, duplicates/replay, alerts."""
from __future__ import annotations

import asyncio
import tempfile
import time
import unittest
from datetime import timedelta
from pathlib import Path

from streaming_lab import (Delivery, Event, StreamEngine, batch_truth, generate_order_fixture, generate_review_fixture,
                           run_live, run_microbatch, teaching_fixture)
from streaming_lab.events import T0
from streaming_lab.reporting import canonical_results

CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}


def order(key: str, millis: int, cents: int = 1000) -> Event:
    return Event(key, "order", T0 + timedelta(milliseconds=millis), 5, amount_cents=cents)


def orders(count: int) -> list[Delivery]:
    return [Delivery(i, order(f"o{i}", 5_000 + i * 1000, 1000 + i)) for i in range(count)]


class TempDirCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def engine(self, name: str = "s.sqlite", **config) -> StreamEngine:
        engine = StreamEngine(self.tmp / name, **{**CONFIG, **config})
        self.addCleanup(engine.close)
        return engine

    def ingest_all(self, engine: StreamEngine, deliveries) -> list[dict]:
        return [engine.ingest(d.event, offset=d.offset) for d in deliveries]


class RecordVsBatch(TempDirCase):
    def run_all(self, deliveries):
        direct = self.engine("direct.sqlite")
        self.ingest_all(direct, deliveries)
        expected = canonical_results(direct.finalize_demo())
        live_state = asyncio.run(run_live(self.engine("live.sqlite"), deliveries, duration_s=None, interval_s=0, finalize=True))
        batch_state = asyncio.run(run_microbatch(self.engine("batch.sqlite"), deliveries, duration_s=None, interval_s=0,
                                                 max_batch_size=5, max_wait_s=0.2, finalize=True))
        return expected, live_state, batch_state

    def test_same_canonical_results_teaching_fixture(self):
        deliveries = teaching_fixture()
        expected, live_state, batch_state = self.run_all(deliveries)
        self.assertEqual(expected, canonical_results(live_state["snapshot"]))
        self.assertEqual(expected, canonical_results(batch_state["snapshot"]))
        self.assertEqual(len(deliveries), live_state["produced"])
        self.assertEqual(live_state["produced"], live_state["consumed"])
        self.assertEqual(batch_state["produced"], batch_state["consumed"])
        self.assertEqual(batch_state["consumed"], sum(batch_state["batch_sizes"]))

    def test_same_canonical_results_order_fixture(self):
        expected, live_state, batch_state = self.run_all(generate_order_fixture(300, seed=7))
        self.assertEqual(expected, canonical_results(live_state["snapshot"]))
        self.assertEqual(expected, canonical_results(batch_state["snapshot"]))
        self.assertEqual(317, batch_state["consumed"])
        self.assertEqual(317, sum(batch_state["batch_sizes"]))

    def test_producer_runs_while_consumer_consumes(self):
        seen = []
        asyncio.run(run_live(self.engine(), orders(10), duration_s=None, interval_s=0.02,
                             on_snapshot=lambda s: seen.append((s["queue"]["produced"], s["queue"]["consumed"]))))
        self.assertTrue(any(produced < 10 and consumed > 0 for produced, consumed in seen), seen)


class FlushReasons(TempDirCase):
    def run_batches(self, deliveries, *, max_batch_size, **kwargs):
        arrivals = []

        def source():
            for d in deliveries:
                arrivals.append(time.perf_counter())
                yield d
        flushed = []
        state = asyncio.run(run_microbatch(self.engine(), source(), duration_s=None, max_batch_size=max_batch_size,
                                           on_snapshot=lambda _: flushed.append(time.perf_counter()), **kwargs))
        return state, arrivals, flushed

    def test_max_size(self):
        state, _, _ = self.run_batches(orders(8), interval_s=0.002, max_batch_size=4, max_wait_s=2.0)
        self.assertEqual({"max_size": 2, "max_wait": 0, "final_drain": 0}, state["flush_counts"])
        self.assertEqual(8, sum(state["batch_sizes"]))

    def test_max_wait_releases_a_partial_batch_without_another_event(self):
        gap, wait = 0.3, 0.08
        state, arrivals, flushed = self.run_batches(orders(3), interval_s=gap, max_batch_size=10, max_wait_s=wait)
        self.assertEqual(3, state["flush_counts"]["max_wait"])
        self.assertEqual(0, state["flush_counts"]["final_drain"])
        self.assertEqual(3, sum(state["batch_sizes"]))
        for collected in state["batch_wait_s"]:
            self.assertGreaterEqual(collected, wait - 0.04)
            self.assertLess(collected, gap * 0.6)
        for k in range(2):  # batch k was flushed before event k+1 arrived
            self.assertLess(flushed[k], arrivals[k + 1])

    def test_final_drain_is_partial_and_does_not_close_windows(self):
        engine = self.engine()
        state = asyncio.run(run_microbatch(engine, orders(3), duration_s=None, interval_s=0.005, max_batch_size=10, max_wait_s=3.0))
        self.assertEqual({"max_size": 0, "max_wait": 0, "final_drain": 1}, state["flush_counts"])
        self.assertEqual([3], state["batch_sizes"])
        self.assertLess(state["batch_wait_s"][0], 0.75)
        snapshot = state["snapshot"]
        self.assertEqual([], snapshot["revenue_windows"])
        self.assertEqual(1, len(snapshot["open_windows"]))
        self.assertFalse(snapshot["finalized"])
        finalized = engine.finalize_demo()
        self.assertEqual(["demo_end_of_input"], [w["closure_reason"] for w in finalized["revenue_windows"]])
        self.assertEqual(snapshot["watermark_ms"], finalized["watermark_ms"])


class WindowsAndLateness(TempDirCase):
    def test_teaching_fixture_reference_values(self):
        engine = self.engine()
        results = self.ingest_all(engine, teaching_fixture())
        snap = engine.finalize_demo()
        truth = batch_truth(teaching_fixture())
        self.assertEqual((12200, 7), (snap["totals"]["revenue_cents"], snap["totals"]["orders"]))
        self.assertEqual((1300, 2), (snap["totals"]["late_order_cents"], snap["totals"]["late_orders"]))
        self.assertEqual(truth["revenue_cents"], 12200 + 1300)
        self.assertEqual(13500, truth["revenue_cents"])
        self.assertEqual([(2, 2500), (2, 5000), (2, 3500), (1, 1200)], [(w["orders"], w["revenue_cents"]) for w in snap["revenue_windows"]])
        self.assertEqual(["order-late", "order-boundary"], [e["event_id"] for e in snap["late_events"]])
        dead = snap["dead_letters"]
        self.assertEqual([11], [r["source_offset"] for r in dead])
        self.assertEqual("bad-money", dead[0]["payload"]["event_id"])
        self.assertEqual(("invalid", 11, "accepted"), (results[11]["status"], results[11]["checkpoint"], results[12]["status"]))
        self.assertEqual(16, snap["checkpoint"])

    def test_window_start_inclusive_end_exclusive(self):
        engine = self.engine()
        engine.ingest(order("a", 59_999), offset=0)
        engine.ingest(order("b", 60_000), offset=1)
        starts = [w["window_start_ms"] - int(T0.timestamp() * 1000) for w in engine.snapshot()["open_windows"]]
        self.assertEqual([0, 60_000], starts)

    def test_watermark_equal_to_end_plus_grace_closes_and_one_ms_earlier_does_not(self):
        for closing_ms, closed, probe in ((70_000, 1, "late"), (69_999, 0, "accepted")):
            with self.subTest(closing_ms=closing_ms):
                engine = self.engine(f"close-{closing_ms}.sqlite")
                engine.ingest(order("first", 5_000), offset=0)
                self.assertEqual(closed, engine.ingest(order("advance", closing_ms), offset=1)["closed_windows"])
                self.assertEqual(probe, engine.ingest(order("probe", 30_000), offset=2)["status"])

    def test_grace_policy_on_order_fixture(self):
        deliveries = generate_order_fixture(300, seed=7)
        expected = {0: (279, 21, 5691690), 10: (286, 14, 5795430), 120: (300, 0, 6124170)}
        for grace, (accepted, late, cents) in expected.items():
            with self.subTest(grace=grace):
                engine = self.engine(f"g{grace}.sqlite", grace_seconds=grace)
                self.ingest_all(engine, deliveries)
                totals = engine.finalize_demo()["totals"]
                self.assertEqual((accepted, late, cents), (engine.snapshot()["stats"]["accepted_orders"], totals["late_orders"], totals["revenue_cents"]))
                self.assertEqual(6124170, totals["revenue_cents"] + totals["late_order_cents"])


class DuplicatesAndReplay(TempDirCase):
    def test_same_event_id_at_new_offset_does_not_add_revenue(self):
        engine = self.engine()
        engine.ingest(order("x", 5_000, 2000), offset=0)
        result = engine.ingest(order("x", 5_000, 2000), offset=1)
        snap = engine.snapshot()
        self.assertEqual("duplicate", result["status"])
        self.assertEqual((2000, 1, 1, 1), (snap["totals"]["revenue_cents"], snap["totals"]["orders"], snap["stats"]["duplicates"], snap["checkpoint"]))

    def test_replay_changes_nothing_also_after_reopening(self):
        deliveries = teaching_fixture()
        engine = self.engine()
        self.ingest_all(engine, deliveries)
        engine.finalize_demo()
        before = canonical_results(engine.snapshot())
        self.assertEqual({"replayed"}, {r["status"] for r in self.ingest_all(engine, deliveries)})
        self.assertEqual(before, canonical_results(engine.snapshot()))
        engine.close()
        with StreamEngine(self.tmp / "s.sqlite", **CONFIG) as reopened:
            self.assertEqual(before, canonical_results(reopened.snapshot()))
            self.assertEqual({"replayed"}, {r["status"] for r in self.ingest_all(reopened, deliveries)})
            self.assertEqual(before, canonical_results(reopened.snapshot()))


class ReviewAlert(TempDirCase):
    def test_one_alert_at_third_negative_and_counter_keeps_growing(self):
        engine = self.engine()
        fixture = generate_review_fixture()
        alerts = []
        for d in fixture + [Delivery(len(fixture), Event("extra", "review", T0 + timedelta(seconds=20), 5, rating=2, text="x"))]:
            engine.ingest(d.event, offset=d.offset)
            alerts.append(len(engine.snapshot()["alerts"]))
        self.assertEqual([0, 0, 0, 1, 1, 1, 1], alerts)
        snap = engine.finalize_demo()
        window = [w for w in snap["review_windows"] if w["product_id"] == 5][0]
        self.assertEqual((5, 5), (window["reviews"], window["negative_reviews"]))
        self.assertEqual(1, snap["stats"]["alerts_emitted"])
        self.assertEqual(("review-3", 3), (snap["alerts"][0]["trigger_event_id"], snap["alerts"][0]["negative_reviews"]))


if __name__ == "__main__":
    unittest.main()
