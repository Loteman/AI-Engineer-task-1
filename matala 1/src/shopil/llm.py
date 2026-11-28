"""OpenAI calls for the Actor and the Critic. One call each, no hidden retries: a failure ends the answer in an error state."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv
import openai
from openai import OpenAI
from pydantic import BaseModel

from .prompts import actor_messages, critic_messages

DEFAULT_MODEL = "gpt-5.4-mini"
ROOT = Path(__file__).resolve().parents[2]


class Evaluation(BaseModel):
    is_acceptable: bool  # approve or reject according to the criteria
    feedback: str        # reasoning; on rejection, a concrete fix instruction


class LLMError(Exception):
    """API failure or an invalid evaluation. The message names the stage only (never the provider's text)."""


def _client() -> OpenAI:
    load_dotenv(os.environ.get("SHOPIL_ENV_FILE") or ROOT / ".env")
    return OpenAI(max_retries=0, timeout=120)


def model_name() -> str:
    return os.environ.get("SHOPIL_MODEL", DEFAULT_MODEL)


def make_actor():
    """actor(question, history, evidence_json, previous_draft, feedback) -> answer text."""
    def actor(question: str, history: list[dict], evidence_json: str, previous_draft: str | None, feedback: str | None) -> str:
        try:
            response = _client().chat.completions.create(
                model=model_name(), messages=actor_messages(question, history, evidence_json, previous_draft, feedback))
        except openai.OpenAIError as exc:
            raise LLMError(f"actor call failed: {type(exc).__name__}") from exc
        text = response.choices[0].message.content
        if not text or not text.strip():
            raise LLMError("actor returned an empty answer")
        return text.strip()
    return actor


def make_critic():
    """critic(question, evidence_json, draft) -> Evaluation (structured output)."""
    def critic(question: str, evidence_json: str, draft: str) -> Evaluation:
        try:
            response = _client().chat.completions.parse(
                model=model_name(), messages=critic_messages(question, evidence_json, draft), response_format=Evaluation)
        except (openai.OpenAIError, ValueError) as exc:  # ValueError covers pydantic ValidationError
            raise LLMError(f"critic call failed: {type(exc).__name__}") from exc
        evaluation = response.choices[0].message.parsed
        if evaluation is None:
            raise LLMError("critic returned no parsable evaluation")
        if not evaluation.is_acceptable and not evaluation.feedback.strip():
            raise LLMError("critic rejected without feedback")
        return evaluation
    return critic
