"""StreamService: finite source, stop on the endless source, bad DB config, live == microbatch."""
from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from shopil.stream_service import StreamService
from streaming_lab import StreamEngine, teaching_fixture
from streaming_lab.reporting import canonical_results


class StreamServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def test_finite_source_ends_by_itself(self):
        service = StreamService(self.tmp / "finite.sqlite", mode="live", interval_s=0.001, source=teaching_fixture(), finalize=True).start()
        service.wait(timeout=10)
        self.assertFalse(service.running)
        self.assertIsNone(service.error)
        self.assertEqual("end_of_input", service.result["stop_reason"])
        self.assertEqual((17, 17), (service.result["produced"], service.result["consumed"]))
        self.assertEqual({"produced": 17, "consumed": 17, "running": False}, {k: service.status[k] for k in ("produced", "consumed", "running")})

    def test_stop_on_the_endless_source(self):
        for mode in ("live", "microbatch"):
            with self.subTest(mode=mode):
                service = StreamService(self.tmp / f"{mode}.sqlite", mode=mode, interval_s=0.01, max_wait_s=0.05).start()
                deadline = time.perf_counter() + 5
                while service.status.get("consumed", 0) < 3 and time.perf_counter() < deadline:
                    time.sleep(0.02)
                self.assertTrue(service.running)
                service.stop()
                self.assertFalse(service.running)
                self.assertIsNone(service.error)
                self.assertFalse(service.status["running"])
                with StreamEngine(service.db_path, **service.config) as engine:
                    snapshot = engine.snapshot()
                self.assertGreaterEqual(snapshot["checkpoint"] + 1, 3)
                self.assertFalse(snapshot["finalized"])

    def test_bad_db_config_is_surfaced_via_error(self):
        path = self.tmp / "config.sqlite"
        StreamEngine(path, grace_seconds=10).close()
        service = StreamService(path, config={"grace_seconds": 99}, source=teaching_fixture()).start()
        service.wait(timeout=10)
        self.assertIsInstance(service.error, ValueError)
        self.assertIn("different settings", str(service.error))
        self.assertFalse(service.status["running"])

    def test_live_and_microbatch_give_the_same_canonical_results(self):
        snapshots = {}
        for mode in ("live", "microbatch"):
            service = StreamService(self.tmp / f"{mode}.sqlite", mode=mode, interval_s=0.001, max_batch_size=4, max_wait_s=0.05,
                                    source=teaching_fixture(), finalize=True).start()
            service.wait(timeout=10)
            self.assertIsNone(service.error)
            snapshots[mode] = canonical_results(service.result["snapshot"])
        self.assertEqual(snapshots["live"], snapshots["microbatch"])
        self.assertEqual(12200, snapshots["live"]["totals"]["revenue_cents"])


if __name__ == "__main__":
    unittest.main()
