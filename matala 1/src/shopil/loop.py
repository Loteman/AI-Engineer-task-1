"""The bounded improvement loop: Actor drafts, Critic evaluates, a rejection triggers a repair on the SAME evidence."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .audit import AuditLog
from .evidence import Evidence
from .llm import Evaluation, LLMError

REJECTED_MESSAGE = "לא התקבלה תשובה מאושרת: המעריך דחה את כל {attempts} הניסיונות. הטיוטות שנדחו נשמרו ביומן הבדיקה בלבד."
ERROR_MESSAGE = "לא התקבלה תשובה מאושרת: הטיפול בשאלה הסתיים בשגיאה ({error}). פרטים ביומן הבדיקה."


@dataclass(frozen=True)
class Outcome:
    status: str            # approved | rejected_3x | error
    answer: str | None     # approved text only
    attempts: int
    display_text: str      # what the user sees
    error: str | None = None


def _footer(evidence: Evidence) -> str:
    stream = evidence.data["stream"]
    stream_part = (f"נקודת המשך (checkpoint) של הזרם: {evidence.stream_checkpoint}, Watermark: {evidence.stream_watermark}"
                   if stream["available"] else "נתוני זרם: לא זמינים")
    return f"\n\n---\n_צילום מצב `{evidence.snapshot_id}` מ-{evidence.taken_at} (UTC). {stream_part}._"


def answer_question(question: str, history: list[dict], *, evidence: Evidence,
                    actor: Callable[..., str], critic: Callable[..., Evaluation], audit: AuditLog,
                    max_attempts: int = 3, first_draft: str | None = None) -> Outcome:
    """`first_draft` exists only for tests and experiments that inject a deliberately flawed first draft."""
    audit.snapshot(evidence, question, injected_first_draft=first_draft is not None)
    draft = feedback = None
    attempt = 0
    try:
        while attempt < max_attempts:
            attempt += 1
            if attempt == 1 and first_draft is not None:
                draft, source = first_draft, "injected"
            else:
                draft, source = actor(question, history, evidence.json, draft, feedback), "actor"
            audit.draft(evidence.snapshot_id, attempt, draft, source=source)
            evaluation = critic(question, evidence.json, draft)
            audit.decision(evidence.snapshot_id, attempt, evaluation)
            if evaluation.is_acceptable:
                audit.final(evidence.snapshot_id, "approved", attempt)
                return Outcome("approved", draft, attempt, draft + _footer(evidence))
            feedback = evaluation.feedback
    except LLMError as exc:
        audit.final(evidence.snapshot_id, "error", attempt, error=str(exc))
        return Outcome("error", None, attempt, ERROR_MESSAGE.format(error=exc), error=str(exc))
    audit.final(evidence.snapshot_id, "rejected_3x", attempt)
    return Outcome("rejected_3x", None, attempt, REJECTED_MESSAGE.format(attempts=attempt))
