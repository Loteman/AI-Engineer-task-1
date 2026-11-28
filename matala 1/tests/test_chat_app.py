"""The Gradio app end to end over a real local HTTP call (gradio_client), with FAKE actor/critic and a finite stream."""
import os
from pathlib import Path
import tempfile
import unittest

os.environ["GRADIO_ANALYTICS_ENABLED"] = "False"

from gradio_client import Client

from shopil.app import build_app, render_status
from shopil.audit import AuditLog
from shopil.stream_service import StreamService
from streaming_lab import teaching_fixture

from test_chat_fixtures import make_warehouse
from test_chat_loop import ACCEPT, FakeActor, FakeCritic, reject


class AppTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory()
        directory = Path(cls._dir.name)
        # the real StreamService (thread + asyncio queue + SQLite) over the finite teaching fixture
        cls.service = StreamService(directory / "stream.sqlite", mode="live", interval_s=0.001, source=teaching_fixture()).start()
        cls.service.wait(30)
        cls.audit_path = directory / "audit.jsonl"
        cls.actor = FakeActor()
        cls.critic = FakeCritic(ACCEPT, reject("א"), reject("ב"), reject("ג"), ACCEPT)
        app = build_app(service=cls.service, warehouse=make_warehouse(directory / "warehouse.duckdb"),
                        audit=AuditLog(cls.audit_path), actor=cls.actor, critic=cls.critic)
        app.launch(prevent_thread_lock=True, quiet=True)
        cls.app = app
        cls.client = Client(app.local_url, verbose=False)

    @classmethod
    def tearDownClass(cls):
        cls.app.close()
        cls._dir.cleanup()

    def test_chat_answers_and_keeps_only_approved_answers_in_the_history(self):
        answer1 = self.client.predict("מה קורה עם האוזניות?", api_name="/chat")
        self.assertIn("טיוטה 1", answer1[0] if isinstance(answer1, (list, tuple)) else answer1)
        self.assertIn("snap-", str(answer1))
        rejected = self.client.predict("שאלה שתידחה", api_name="/chat")  # three rejections
        self.assertIn("לא התקבלה תשובה מאושרת", str(rejected))
        self.client.predict("שאלת המשך", api_name="/chat")
        history_lengths = [len(call["history"]) for call in self.actor.calls if call["previous_draft"] is None]
        self.assertEqual(history_lengths, [0, 2, 2])  # the rejected question and its notice never entered the history
        self.assertEqual(self.actor.calls[-1]["history"][1]["content"], "טיוטה 1")

    def test_status_panel_shows_the_running_counters(self):
        text = render_status(self.service.status)
        self.assertIn("checkpoint", text)
        self.assertIn(f"**{self.service.status['consumed']}**", text)
        self.assertIn("₪", text)


if __name__ == "__main__":
    unittest.main()
