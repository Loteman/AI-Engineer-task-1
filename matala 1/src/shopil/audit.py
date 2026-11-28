"""Audit log: a JSONL file separate from the chat history. Rejected drafts live only here.

One record per event: snapshot, draft, decision, final.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import threading
from typing import Any

from .evidence import Evidence
from .llm import Evaluation


class AuditLog:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def _write(self, event: str, snapshot_id: str, **fields: Any) -> None:
        record = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "event": event, "snapshot_id": snapshot_id, **fields}
        with self._lock, self.path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")

    def snapshot(self, evidence: Evidence, question: str, *, injected_first_draft: bool) -> None:
        self._write("snapshot", evidence.snapshot_id, sha256=evidence.sha256, taken_at=evidence.taken_at,
                    stream_checkpoint=evidence.stream_checkpoint, stream_watermark=evidence.stream_watermark,
                    question=question, injected_first_draft=injected_first_draft)

    def draft(self, snapshot_id: str, attempt: int, text: str, *, source: str) -> None:
        self._write("draft", snapshot_id, attempt=attempt, text=text, source=source)  # source: actor | injected

    def decision(self, snapshot_id: str, attempt: int, evaluation: Evaluation) -> None:
        self._write("decision", snapshot_id, attempt=attempt, is_acceptable=evaluation.is_acceptable, feedback=evaluation.feedback)

    def final(self, snapshot_id: str, status: str, attempts: int, error: str | None = None) -> None:
        self._write("final", snapshot_id, status=status, attempts=attempts, error=error)


def read_audit(path: Path | str) -> list[dict[str, Any]]:
    with Path(path).open(encoding="utf-8") as file:
        return [json.loads(line) for line in file]
