"""Shared writer for experiment evidence: one JSON (machine) + one Markdown (human, goes into the Part D table).

    from _report import Experiment
    exp = Experiment("streaming", "b2_record_vs_batch", "רשומה מול קבוצה",
                     input_desc="teaching_fixture(), 17 deliveries, original order", settings={"grace": 10})
    exp.result("produced", 17)                      # what the run produced
    exp.check("same canonical_results", a == b)     # PASS/FAIL line, compared with the run output (never hard-coded blindly)
    exp.table("batch details", rows)                # list[dict] -> markdown table
    exp.save()                                      # -> results/<area>/<name>.json + .md ; returns True if all checks passed
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

RESULTS = Path(__file__).resolve().parent.parent / "results"


class Experiment:
    def __init__(self, area: str, name: str, title: str, *, input_desc: str, settings: dict[str, Any]):
        self.area, self.name, self.title = area, name, title
        self.input_desc, self.settings = input_desc, settings
        self.results: dict[str, Any] = {}
        self.checks: list[tuple[str, bool]] = []
        self.tables: list[tuple[str, list[dict[str, Any]]]] = []
        self.notes: list[str] = []

    def result(self, key: str, value: Any) -> None:
        self.results[key] = value

    def check(self, description: str, ok: bool) -> bool:
        self.checks.append((description, bool(ok)))
        return bool(ok)

    def table(self, caption: str, rows: list[dict[str, Any]]) -> None:
        self.tables.append((caption, rows))

    def note(self, text: str) -> None:
        self.notes.append(text)

    @property
    def passed(self) -> bool:
        return all(ok for _, ok in self.checks)

    def markdown(self) -> str:
        out = [f"### {self.title}", "", f"**קלט:** {self.input_desc}", "",
               "**הגדרות:** `" + json.dumps(self.settings, ensure_ascii=False) + "`", ""]
        if self.results:
            out += ["**תוצאות:**", "", "| מדד | ערך |", "|---|---|"]
            out += [f"| {k} | {v if isinstance(v, (str, int, float)) else json.dumps(v, ensure_ascii=False)} |"
                    for k, v in self.results.items()]
            out.append("")
        for caption, rows in self.tables:
            if rows:
                cols = list(rows[0])
                out += [f"**{caption}**", "", "| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
                out += ["| " + " | ".join(str(r.get(c, "")) for c in cols) + " |" for r in rows]
                out.append("")
        if self.checks:
            out += ["**בדיקות:**", ""] + [f"- {'PASS' if ok else 'FAIL'} - {d}" for d, ok in self.checks] + [""]
        out += [f"- {n}" for n in self.notes] + ([""] if self.notes else [])
        return "\n".join(out)

    def save(self) -> bool:
        folder = RESULTS / self.area
        folder.mkdir(parents=True, exist_ok=True)
        payload = {"title": self.title, "input": self.input_desc, "settings": self.settings, "results": self.results,
                   "checks": [{"check": d, "pass": ok} for d, ok in self.checks],
                   "tables": {c: rows for c, rows in self.tables}, "notes": self.notes, "passed": self.passed}
        (folder / f"{self.name}.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        (folder / f"{self.name}.md").write_text(self.markdown(), encoding="utf-8")
        print(f"[{'PASS' if self.passed else 'FAIL'}] {self.area}/{self.name}")
        return self.passed


def configure_stdout() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
