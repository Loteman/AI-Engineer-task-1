"""Gradio chat for the ShopIL assistant. The stream keeps running (background StreamService) while the user chats.

    shopil-chat --warehouse etl/warehouse.duckdb --mode live
    shopil-chat --fake-llm      # FAKE actor/critic (no API call), for UI and end-to-end checks only
"""
from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import gradio as gr

from streaming_lab.reporting import fresh_run_directory, money

from .audit import AuditLog
from .evidence import build_evidence
from .llm import Evaluation, ROOT, make_actor, make_critic
from .loop import answer_question
from .stream_service import StreamService

DEFAULT_WAREHOUSE = ROOT / "etl" / "warehouse.duckdb"
DEFAULT_AUDIT = ROOT / "runs" / "chat_audit.jsonl"


def fake_actor(question: str, history: list[dict], evidence_json: str, previous_draft: str | None, feedback: str | None) -> str:
    return f"[תשובה מדומה - ללא מודל] התקבלה השאלה: {question} (אורך חבילת הראיות: {len(evidence_json)} תווים)."


def fake_critic(question: str, evidence_json: str, draft: str) -> Evaluation:
    return Evaluation(is_acceptable=True, feedback="[מעריך מדומה] אושר ללא בדיקה.")


def render_status(status: dict[str, Any]) -> str:
    if not status.get("consumed"):
        return "### מצב הזרם\nממתין לאירוע הראשון..." if status.get("running") else "### מצב הזרם\nהזרם אינו רץ."
    return "\n".join([
        f"### מצב הזרם ({'רץ' if status['running'] else 'נעצר'}, מצב {status['mode']})",
        f"- נוצרו: **{status['produced']}**, עובדו: **{status['consumed']}**",
        f"- תור: {status['queue_depth']}/{status['queue_maxsize']}",
        f"- checkpoint: **{status['checkpoint']}**",
        f"- Watermark: {status['watermark']}",
        f"- חלונות פתוחים / סגורים: {status['open_windows']} / {status['closed_windows']}",
        f"- הזמנות: {status['orders']}, הכנסה (אגורות/100): **{money(status['revenue_cents'])}**",
        f"- ביקורות: {status['reviews']} (שליליות {status['negative_reviews']}), התראות: {status['alerts']}",
        f"- הזמנות מאוחרות: {status['late_orders']}",
    ])


def build_app(*, service: StreamService, warehouse: Path, audit: AuditLog, actor, critic) -> gr.Blocks:
    """Each question builds ONE new evidence snapshot used by the Actor, the Critic and all repairs.
    The LLM context (`approved`, per session) holds approved answers only; notices of rejection/error are shown but not kept."""
    def respond(message: str, _shown: list, approved: list[dict]):
        evidence = build_evidence(message, approved, warehouse_path=warehouse, stream_db=service.db_path)
        outcome = answer_question(message, approved, evidence=evidence, actor=actor, critic=critic, audit=audit)
        if outcome.status == "approved":
            approved = approved + [{"role": "user", "content": message}, {"role": "assistant", "content": outcome.answer}]
        return outcome.display_text, approved

    with gr.Blocks(title="ShopIL - עוזר עסקי") as demo:
        gr.Markdown("# ShopIL - עוזר עסקי\nנתוני עבר (Batch) ונתוני זרם (Streaming), בנפרד, עם מקור וזמן.")
        approved_state = gr.State([])
        with gr.Row():
            with gr.Column(scale=3):
                gr.ChatInterface(respond, chatbot=gr.Chatbot(rtl=True, height=520), additional_inputs=[approved_state],
                                 additional_outputs=[approved_state], api_name="chat", save_history=False)
            with gr.Column(scale=1):
                status = gr.Markdown(render_status(service.status))
                gr.Timer(1.0).tick(lambda: render_status(service.status), outputs=status)
    return demo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ShopIL chat: batch + live stream, Actor/Critic over one frozen evidence package.")
    parser.add_argument("--warehouse", default=str(DEFAULT_WAREHOUSE), help="DuckDB warehouse built by the ETL")
    parser.add_argument("--db", help="stream SQLite path (default: a fresh runs/chat-... directory)")
    parser.add_argument("--mode", choices=("live", "microbatch"), default="live")
    parser.add_argument("--interval", type=float, default=0.5, help="seconds between produced stream events")
    parser.add_argument("--grace", type=int, default=10, help="grace seconds of the stream windows")
    parser.add_argument("--audit", default=str(DEFAULT_AUDIT), help="audit log (JSONL, separate from the chat history)")
    parser.add_argument("--port", type=int, default=7860)
    parser.add_argument("--fake-llm", action="store_true", help="FAKE actor/critic without API calls (for tests only)")
    args = parser.parse_args(argv)

    db = Path(args.db) if args.db else fresh_run_directory(ROOT / "runs", prefix="chat-") / "stream.sqlite"
    service = StreamService(db, mode=args.mode, config={"grace_seconds": args.grace}, interval_s=args.interval).start()
    actor, critic = (fake_actor, fake_critic) if args.fake_llm else (make_actor(), make_critic())
    demo = build_app(service=service, warehouse=Path(args.warehouse), audit=AuditLog(args.audit), actor=actor, critic=critic)
    try:
        demo.queue().launch(server_port=args.port)
    finally:
        service.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
