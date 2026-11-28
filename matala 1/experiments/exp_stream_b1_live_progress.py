"""B1: ingestion is visible while it runs (python -m shopil.stream_service, both modes)."""
from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from _report import RESULTS, Experiment, configure_stdout

SECONDS, INTERVAL, QUEUE_SIZE = 8, 0.2, 8
PROGRESS = re.compile(r"t=\s*([\d.]+)s\s+produced=(\d+)\s+consumed=(\d+)\s+queue=(\d+)/(\d+)")


def run_mode(mode: str, workdir: Path) -> tuple[str, list[tuple[float, int, int, int]]]:
    command = [sys.executable, "-u", "-m", "shopil.stream_service", "--mode", mode, "--seconds", str(SECONDS),
               "--interval", str(INTERVAL), "--queue-size", str(QUEUE_SIZE), "--db", str(workdir / f"{mode}.sqlite")]
    output = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", check=True,
                            env={**os.environ, "PYTHONUTF8": "1"}).stdout
    rows = [(float(m[1]), int(m[2]), int(m[3]), int(m[4])) for m in map(PROGRESS.match, output.splitlines()) if m]
    return output, rows


def main() -> bool:
    configure_stdout()
    folder = RESULTS / "streaming"
    folder.mkdir(parents=True, exist_ok=True)
    exp = Experiment("streaming", "b1_live_progress", "B1 - קליטה רציפה שנראית בזמן הריצה",
                     input_desc="יצרן סינתטי אינסופי של הקורס (זמן אירוע מתקדם 2 שניות לכל מסירה, כולל איחורים וניסיונות חוזרים)",
                     settings={"seconds": SECONDS, "interval_s": INTERVAL, "queue_maxsize": QUEUE_SIZE,
                               "window_seconds": 60, "grace_seconds": 10, "microbatch": "max_batch_size=5, max_wait_s=0.3"})
    with tempfile.TemporaryDirectory() as tmp:
        for mode in ("live", "microbatch"):
            output, rows = run_mode(mode, Path(tmp))
            (folder / f"live_progress_{mode}.log").write_text(output, encoding="utf-8")
            summary = re.search(r"received=(\d+) \| accepted=(\d+)", output)
            midway = [row for row in rows if row[0] < SECONDS and row[2] > 0]
            consumed = [row[2] for row in rows]
            exp.result(f"{mode}: progress lines", len(rows))
            exp.result(f"{mode}: consumed at each line", consumed)
            exp.result(f"{mode}: produced at last line", rows[-1][1])
            exp.result(f"{mode}: max queue depth printed", max(row[3] for row in rows))
            exp.result(f"{mode}: received (final DB summary)", int(summary[1]))
            exp.check(f"{mode}: consumed > 0 in a progress line printed before the run ended (t < {SECONDS}s)", bool(midway))
            exp.check(f"{mode}: consumed grows between progress lines {consumed[:2]}...{consumed[-1:]}",
                      len(set(consumed)) > 3 and consumed == sorted(consumed))
            exp.check(f"{mode}: consumed <= produced and queue depth <= queue_maxsize on every line",
                      all(c <= p and d <= QUEUE_SIZE for _, p, c, d in rows))
            exp.check(f"{mode}: final DB received ({summary[1]}) >= last printed consumed ({rows[-1][2]})",
                      int(summary[1]) >= rows[-1][2])
            exp.check(f"{mode}: windows left open on stop (no finalize)", "finalized=False" in output)
    exp.note("הלוגים המלאים: results/streaming/live_progress_live.log ו-live_progress_microbatch.log (שורה כל שנייה: produced, consumed, עומק תור, תוצאות מצטברות).")
    return exp.save()


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
