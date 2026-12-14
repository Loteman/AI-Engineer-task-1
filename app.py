from __future__ import annotations

import asyncio
import sys
import threading
import time
from datetime import timedelta
from itertools import count
from pathlib import Path

import gradio as gr

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from streaming_lab import Delivery, Event, StreamEngine
from streaming_lab.events import T0
from streaming_lab.reporting import money

from shopil.agents import run_actor_critic
from shopil.evidence import _query_stream, build_evidence_pack

LIVE_DB = ROOT / "data" / "stream" / "live_chat.sqlite"
LIVE_DB.parent.mkdir(parents=True, exist_ok=True)

_event_counter = count(0)
_manual_queue: list[Delivery] = []
_queue_lock = threading.Lock()

CUSTOM_CSS = """
.gradio-container {
    direction: rtl;
    text-align: right;
    max-width: 1150px !important;
    margin: 0 auto !important;
    font-family: 'Segoe UI', Tahoma, Arial, sans-serif;
}
.header-box {
    background: linear-gradient(135deg, #1e3a8a 0%, #2563eb 100%);
    color: white;
    padding: 18px 24px;
    border-radius: 12px;
    margin-bottom: 12px;
}
.header-box h1, .header-box p {
    color: white !important;
    margin: 0 !important;
}
.side-card, .audit-card {
    background: #f8fafc;
    border: 1px solid #e2e8f0;
    border-radius: 10px;
    padding: 14px;
}
code, pre {
    direction: ltr;
    unicode-bidi: embed;
}
"""


def _make_live_delivery(idx: int, amount_cents: int | None = None) -> Delivery:
    cents = amount_cents if amount_cents is not None else (1000 + (idx % 7) * 250)
    ev = Event(
        event_id=f"live-order-{idx}",
        kind="order",
        event_time=T0 + timedelta(seconds=10 * idx),
        product_id=(idx % 8) + 1,
        amount_cents=cents,
    )
    return Delivery(offset=idx, event=ev)


def _background_stream_worker() -> None:
    async def runner() -> None:
        q: asyncio.Queue[Delivery] = asyncio.Queue(maxsize=16)

        async def producer() -> None:
            for _ in range(6):
                idx = next(_event_counter)
                await q.put(_make_live_delivery(idx))
            while True:
                await asyncio.sleep(4.0)
                with _queue_lock:
                    while _manual_queue:
                        await q.put(_manual_queue.pop(0))
                idx = next(_event_counter)
                await q.put(_make_live_delivery(idx))

        async def consumer() -> None:
            with StreamEngine(LIVE_DB, out_of_order_seconds=0, grace_seconds=10, alert_threshold=3) as engine:
                while True:
                    delivery = await q.get()
                    engine.ingest(delivery.event, offset=delivery.offset)
                    q.task_done()

        await asyncio.gather(producer(), consumer())

    asyncio.run(runner())


def inject_live_order() -> str:
    with _queue_lock:
        idx = next(_event_counter)
        _manual_queue.append(_make_live_delivery(idx, amount_cents=2500))
    time.sleep(0.15)
    return get_stream_status()


def get_stream_status() -> str:
    data = _query_stream(LIVE_DB)
    if not data.get("available"):
        return "⏳ מאתחל את הזרם החי..."
    s = data["orders_summary"]
    total_orders = s["closed_orders"] + s["open_orders"]
    total_cents = s["closed_revenue_cents"] + s["open_revenue_cents"]
    return (
        f"### 📡 מצב הזרם החי\n"
        f"- **Checkpoint:** `{data['checkpoint']}`\n"
        f"- **Watermark (ms):** `{data['watermark_ms']}`\n"
        f"- **הזמנות בזרם:** {total_orders} (פתוחות: {s['open_orders']} | סגורות: {s['closed_orders']})\n"
        f"- **הכנסה בזרם:** {money(total_cents)} ({total_cents:,} אגורות)\n"
        f"- **אירועים מאוחרים:** {s['late_orders_count']} | **פסולים:** {data['dead_letters_count']}\n"
        f"- **התראות ביקורת:** {len(data['review_alerts'])}"
    )


def chat_respond(message: str, history: list[dict[str, str]]) -> tuple[str, list[dict[str, str]], str]:
    if not message.strip():
        return "", history, ""

    pack = build_evidence_pack(message, stream_db=LIVE_DB)
    result = run_actor_critic(message, pack, history=history)

    history = history + [
        {"role": "user", "content": message},
        {"role": "assistant", "content": result["answer"]},
    ]

    audit_lines = [
        "### 🔍 יומן אימות (Actor-Critic & Snapshot)",
        f"- **Snapshot ID:** `{result['snapshot_id']}` | **מועד:** `{result['captured_at_utc']}`",
        f"- **סטטוס:** `{result['final_status']}` | **ניסיונות:** {len(result['attempts'])}",
    ]
    for att in result["attempts"]:
        icon = "✅" if att.get("is_acceptable") else "❌"
        fb = att.get("feedback") or att.get("error", "")
        audit_lines.append(f"- **ניסיון {att['attempt']} {icon}:** {fb}")

    return "", history, "\n".join(audit_lines)


def main() -> None:
    if LIVE_DB.exists():
        LIVE_DB.unlink()

    t = threading.Thread(target=_background_stream_worker, daemon=True)
    t.start()
    time.sleep(0.5)

    with gr.Blocks(title="ShopIL AI Assistant") as demo:
        gr.HTML(
            '<div class="header-box">'
            "<h1>🛒 עוזר עסקי חכם – ShopIL</h1>"
            "<p>שילוב נתוני היסטוריה (Batch), זרם חי בזמן אמת (Streaming), ומנגנון בקרה (Actor-Critic)</p>"
            "</div>"
        )

        with gr.Row():
            with gr.Column(scale=7):
                chatbot = gr.Chatbot(label="שיחה עם העוזר", height=440)
                with gr.Row():
                    msg = gr.Textbox(
                        label="שאלה לעוזר",
                        placeholder="כתוב כאן שאלה בעברית ולחץ Enter...",
                        scale=5,
                    )
                    send_btn = gr.Button("שלח", variant="primary", scale=1)
                with gr.Row():
                    q1 = gr.Button("💰 הכנסות Batch וזרם", size="sm")
                    q2 = gr.Button("⭐ מוצרים עם ביקורות שליליות", size="sm")
                    q3 = gr.Button("🛸 הזמנות ממאדים (נתון חסר)", size="sm")
                    clear_btn = gr.Button("🗑️ נקה", size="sm")
                audit_box = gr.Markdown(
                    value="### 🔍 יומן אימות\nשאל שאלה כדי לראות את מזהה צילום המצב והחלטת המעריך.",
                    elem_classes=["audit-card"],
                )

            with gr.Column(scale=3):
                status_box = gr.Markdown(value=get_stream_status, elem_classes=["side-card"])
                refresh_btn = gr.Button("🔄 רענן מצב זרם")
                inject_btn = gr.Button("➕ הזרק הזמנה חיה (₪25.00)", variant="secondary")

        timer = gr.Timer(3.0)
        timer.tick(fn=get_stream_status, outputs=status_box)

        send_btn.click(chat_respond, inputs=[msg, chatbot], outputs=[msg, chatbot, audit_box])
        msg.submit(chat_respond, inputs=[msg, chatbot], outputs=[msg, chatbot, audit_box])
        q1.click(lambda: "מה ההכנסות מהזמנות ששולמו ב-Batch ומה המצב בזרם החי?", outputs=msg)
        q2.click(lambda: "אילו מוצרים קיבלו הכי הרבה ביקורות שליליות ב-Batch?", outputs=msg)
        q3.click(lambda: "כמה הזמנות הגיעו ממאדים?", outputs=msg)
        clear_btn.click(lambda: ([], "### 🔍 יומן אימות\nהשיחה נוקתה."), outputs=[chatbot, audit_box])
        refresh_btn.click(get_stream_status, outputs=status_box)
        inject_btn.click(inject_live_order, outputs=status_box)

    demo.launch(theme=gr.themes.Soft(primary_hue="blue", neutral_hue="slate"), css=CUSTOM_CSS)


if __name__ == "__main__":
    main()