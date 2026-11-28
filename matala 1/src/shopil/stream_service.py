"""Streaming ingestion in a background thread, so the chat keeps answering while events keep arriving.

This is a thin wrapper around the course's `run_live` / `run_microbatch` (bounded asyncio.Queue,
one SQLite transaction per event). It adds only: a thread, a stop switch and a status dict.

    python -m shopil.stream_service --mode live --seconds 10          # watch ingestion in the terminal
    python -m shopil.stream_service --mode microbatch --max-batch-size 5 --max-wait 0.3
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import threading
import time
from pathlib import Path
from typing import Any, Iterable

from streaming_lab import Delivery, StreamEngine, run_live, run_microbatch
from streaming_lab.reporting import format_summary, fresh_run_directory, money

DEFAULT_CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}
ONE_DAY_S = 24 * 3600


class StreamService:
    """mode='live' -> one record at a time (run_live); mode='microbatch' -> small batches (run_microbatch).

    Without `source` the course's synthetic endless producer is used (event time advances 2 s per delivery).
    With a finite `source` the run ends by itself (stop_reason 'end_of_input').
    `status` is refreshed after every processed record (live) or batch (microbatch).
    """

    def __init__(self, db_path: Path | str, *, mode: str = "live", config: dict[str, int] | None = None,
                 interval_s: float = 0.5, queue_maxsize: int = 8, max_batch_size: int = 5,
                 max_wait_s: float = 0.3, source: Iterable[Delivery] | None = None, finalize: bool = False):
        if mode not in ("live", "microbatch"):
            raise ValueError("mode must be 'live' or 'microbatch'")
        self.db_path, self.mode = Path(db_path), mode
        self.config = {**DEFAULT_CONFIG, **(config or {})}
        self.interval_s, self.queue_maxsize = interval_s, queue_maxsize
        self.max_batch_size, self.max_wait_s = max_batch_size, max_wait_s
        self.source, self.finalize = source, finalize
        self.status: dict[str, Any] = {"mode": mode, "produced": 0, "consumed": 0, "running": False}
        self.result: dict[str, Any] | None = None  # run_live / run_microbatch return value, set when the run ends
        self.error: BaseException | None = None
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._task: asyncio.Task | None = None

    def _on_snapshot(self, snapshot: dict[str, Any]) -> None:
        totals, queue = snapshot["totals"], snapshot["queue"]
        self.status = {
            "mode": self.mode, "running": True,
            "produced": queue["produced"], "consumed": queue["consumed"],
            "queue_depth": queue["depth"], "queue_maxsize": queue["maxsize"],
            "backpressure_waits": queue["backpressure_waits"],
            "checkpoint": snapshot["checkpoint"], "watermark": snapshot["watermark"],
            "orders": totals["orders"], "revenue_cents": totals["revenue_cents"],
            "reviews": totals["reviews"], "negative_reviews": totals["negative_reviews"],
            "alerts": len(snapshot["alerts"]), "late_orders": totals["late_orders"],
            "open_windows": len(snapshot["open_windows"]), "closed_windows": len(snapshot["revenue_windows"]),
            "last_batch": snapshot.get("batch"),
        }

    async def _main(self) -> None:
        self._loop = asyncio.get_running_loop()
        # The engine (a sqlite3 connection) must be created in the thread that uses it.
        with StreamEngine(self.db_path, **self.config) as engine:
            common = dict(queue_maxsize=self.queue_maxsize, interval_s=self.interval_s,
                          finalize=self.finalize, on_snapshot=self._on_snapshot,
                          duration_s=None if self.source is not None else ONE_DAY_S)
            if self.mode == "live":
                run = run_live(engine, self.source, **common)
            else:
                run = run_microbatch(engine, self.source, max_batch_size=self.max_batch_size,
                                     max_wait_s=self.max_wait_s, **common)
            self._task = asyncio.ensure_future(run)
            try:
                self.result = await self._task
            except asyncio.CancelledError:
                pass  # stop() was called; committed state is durable and restartable

    def _run(self) -> None:
        try:
            asyncio.run(self._main())
        except BaseException as exc:  # surfaced through .error instead of dying silently
            self.error = exc
        finally:
            self.status = {**self.status, "running": False}

    def start(self) -> StreamService:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.status = {**self.status, "running": True}
        self._thread = threading.Thread(target=self._run, name="shopil-stream", daemon=True)
        self._thread.start()
        return self

    def stop(self, timeout: float = 10.0) -> None:
        if self._loop is not None and self._task is not None and not self._task.done():
            self._loop.call_soon_threadsafe(self._task.cancel)
        if self._thread is not None:
            self._thread.join(timeout)

    def wait(self, timeout: float | None = None) -> None:
        """Block until a finite source has been fully processed."""
        if self._thread is not None:
            self._thread.join(timeout)

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()


def status_line(status: dict[str, Any], elapsed_s: float) -> str:
    if not status.get("consumed"):
        return f"t={elapsed_s:5.1f}s  waiting for the first event..."
    return (f"t={elapsed_s:5.1f}s  produced={status['produced']:<4} consumed={status['consumed']:<4} "
            f"queue={status['queue_depth']}/{status['queue_maxsize']}  checkpoint={status['checkpoint']:<4} "
            f"watermark={status['watermark'][11:19]}  orders={status['orders']:<3} revenue={money(status['revenue_cents'])}  "
            f"reviews={status['reviews']} (neg {status['negative_reviews']})  alerts={status['alerts']} "
            f"late={status['late_orders']}  windows open/closed={status['open_windows']}/{status['closed_windows']}")


def main(argv: list[str] | None = None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Run the streaming ingestion and print live progress.")
    parser.add_argument("--mode", choices=("live", "microbatch"), default="live")
    parser.add_argument("--seconds", type=float, default=10.0, help="how long to let the producer run")
    parser.add_argument("--interval", type=float, default=0.2, help="seconds between produced events")
    parser.add_argument("--queue-size", type=int, default=8)
    parser.add_argument("--max-batch-size", type=int, default=5)
    parser.add_argument("--max-wait", type=float, default=0.3)
    parser.add_argument("--grace", type=int, default=10)
    parser.add_argument("--db", help="SQLite path (default: a fresh runs/ directory)")
    parser.add_argument("--print-every", type=float, default=1.0)
    args = parser.parse_args(argv)

    db = Path(args.db) if args.db else fresh_run_directory("runs", prefix=f"{args.mode}-") / "stream.sqlite"
    service = StreamService(db, mode=args.mode, config={"grace_seconds": args.grace}, interval_s=args.interval,
                            queue_maxsize=args.queue_size, max_batch_size=args.max_batch_size, max_wait_s=args.max_wait)
    print(f"DB: {db.resolve()}\nmode={args.mode}  queue_maxsize={args.queue_size}  interval={args.interval}s")
    started = time.perf_counter()
    service.start()
    while time.perf_counter() - started < args.seconds and service.running:
        time.sleep(args.print_every)
        print(status_line(service.status, time.perf_counter() - started), flush=True)
    service.stop()
    if service.error:
        raise service.error
    with StreamEngine(db, **service.config) as engine:
        snapshot = engine.snapshot()
    print("\nstopped (windows left open on purpose - idleness is not end of input)")
    print(format_summary(snapshot))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
