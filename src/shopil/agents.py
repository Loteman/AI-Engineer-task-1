from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from openai import OpenAI
from pydantic import BaseModel, Field

from shopil.evidence import format_evidence_for_prompt

ROOT = Path(__file__).resolve().parent.parent.parent
load_dotenv(ROOT / ".env")

LOG_FILE = ROOT / "logs" / "chat_audit.jsonl"
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

MODEL_NAME = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
MAX_ATTEMPTS = 3


class Evaluation(BaseModel):
    is_acceptable: bool = Field(description="האם התשובה מדויקת ומבוססת רק על הראיות.")
    feedback: str = Field(description="נימוק קצר, ובמקרה של דחייה — הנחיה קונקרטית לתיקון.")


ACTOR_SYSTEM = """אתה העוזר העסקי של חנות ShopIL.
ענה בעברית קצרה, ברורה ומדויקת אך ורק על בסיס חבילת הראיות (Evidence Pack):
1. ציין במפורש את המקור (Batch או Streaming), את היחידות (ש"ח או אגורות), ואת טווח הזמן / מצב החלון (פתוח או סגור).
2. הפרד בין נתוני Batch ל-Streaming — אל תחבר ביניהם סכומים.
3. אם נתון מבוקש חסר בראיות — אמור זאת במפורש ואל תמציא מספר.
4. אם קיבלת משוב לתיקון מהמעריך, תקן לפיו בלבד."""

CRITIC_SYSTEM = """אתה המעריך (Critic) של ShopIL. בדוק את התשובה המועמדת מול חבילת הראיות.

החזר is_acceptable=True אם:
- המספרים, שמות המוצרים והעובדות בתשובה תואמים לראיות (הבדלי עיצוב כמו פסיק באלפים או עיגול ל-2 ספרות הם תקינים).
- צוין המקור (Batch/Streaming) והיחידות (ש"ח/אגורות).
- אין המצאת מידע ואין חיבור סכומים בין Batch ל-Streaming.

דחה (is_acceptable=False) אך ורק אם יש טעות מספרית אמיתית, סתירה לראיות, ערבוב בין Batch ל-Streaming, או המצאת נתון חסר.
לעולם אל תדחה תשובה נכונה בגלל ניסוח או פירוט יתר."""


def _log_audit(record: dict[str, Any]) -> None:
    with LOG_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def run_actor_critic(
    question: str,
    evidence_pack: dict[str, Any],
    history: list[dict[str, str]] | None = None,
    override_first_draft: str | None = None,
) -> dict[str, Any]:
    """מריץ לולאת Actor-Critic של עד 3 ניסיונות על צילום מצב קבוע."""
    client = OpenAI()
    evidence_text = format_evidence_for_prompt(evidence_pack)
    history_text = json.dumps(history or [], ensure_ascii=False)

    attempts: list[dict[str, Any]] = []
    final_status = "rejected_max_attempts"
    approved_answer: str | None = None

    last_draft: str | None = None
    last_feedback: str | None = None

    for attempt_num in range(1, MAX_ATTEMPTS + 1):
        try:
            if attempt_num == 1 and override_first_draft is not None:
                draft = override_first_draft
            else:
                user_msg = (
                    f"שאלת המשתמש: {question}\n\n"
                    f"היסטוריית שיחה קודמת:\n{history_text}\n\n"
                    f"חבילת הראיות ({evidence_pack['snapshot_id']}):\n{evidence_text}"
                )
                if last_draft and last_feedback:
                    user_msg += (
                        f"\n\nהטיוטה הקודמת שלך נדחתה:\n{last_draft}\n"
                        f"משוב המעריך לתיקון:\n{last_feedback}\n"
                        "כתוב גרסה מתוקנת."
                    )

                actor_resp = client.chat.completions.create(
                    model=MODEL_NAME,
                    temperature=0,
                    messages=[
                        {"role": "system", "content": ACTOR_SYSTEM},
                        {"role": "user", "content": user_msg},
                    ],
                )
                draft = actor_resp.choices[0].message.content or ""

            critic_msg = (
                f"שאלת המשתמש: {question}\n\n"
                f"חבילת הראיות:\n{evidence_text}\n\n"
                f"התשובה המועמדת לבדיקה:\n{draft}"
            )
            critic_resp = client.beta.chat.completions.parse(
                model=MODEL_NAME,
                temperature=0,
                messages=[
                    {"role": "system", "content": CRITIC_SYSTEM},
                    {"role": "user", "content": critic_msg},
                ],
                response_format=Evaluation,
            )
            evaluation = critic_resp.choices[0].message.parsed
            if evaluation is None:
                raise ValueError("פלט הערכה ריק או לא תקין מהמעריך")

            attempts.append({
                "attempt": attempt_num,
                "draft": draft,
                "is_acceptable": evaluation.is_acceptable,
                "feedback": evaluation.feedback,
            })

            if evaluation.is_acceptable:
                approved_answer = draft
                final_status = "approved"
                break

            last_draft = draft
            last_feedback = evaluation.feedback

        except Exception as exc:
            attempts.append({
                "attempt": attempt_num,
                "draft": last_draft,
                "error": str(exc),
            })
            final_status = f"error: {exc}"
            break

    audit_record = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "snapshot_id": evidence_pack["snapshot_id"],
        "captured_at_utc": evidence_pack["captured_at_utc"],
        "stream_checkpoint": evidence_pack["streaming_data"].get("checkpoint"),
        "stream_watermark_ms": evidence_pack["streaming_data"].get("watermark_ms"),
        "question": question,
        "attempts": attempts,
        "final_status": final_status,
    }
    _log_audit(audit_record)

    return {
        "answer": approved_answer
        if approved_answer is not None
        else "לא התקבלה תשובה מאושרת לאחר 3 ניסיונות (או שאירעה שגיאה). ניתן לבדוק את הלוג.",
        "approved": approved_answer is not None,
        "final_status": final_status,
        "snapshot_id": evidence_pack["snapshot_id"],
        "captured_at_utc": evidence_pack["captured_at_utc"],
        "attempts": attempts,
    }