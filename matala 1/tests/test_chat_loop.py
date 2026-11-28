"""Actor/Critic loop with FAKE actors and critics (marked as such): no network, no API key."""
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import openai

from shopil import llm
from shopil.audit import AuditLog, read_audit
from shopil.evidence import build_evidence
from shopil.llm import Evaluation, LLMError
from shopil.loop import answer_question

from test_chat_fixtures import ingest_next, make_stream, make_warehouse, order_event, review_event

ACCEPT = Evaluation(is_acceptable=True, feedback="התשובה תואמת את הראיות")


def reject(text="תקן את ההכנסה") -> Evaluation:
    return Evaluation(is_acceptable=False, feedback=text)


class FakeActor:
    """FAKE actor: records every call; `during_call` runs while it is 'generating' (e.g. a stream ingestion)."""
    def __init__(self, during_call=None, error=None):
        self.calls, self.during_call, self.error = [], during_call, error

    def __call__(self, question, history, evidence_json, previous_draft, feedback):
        self.calls.append({"evidence_json": evidence_json, "previous_draft": previous_draft, "feedback": feedback, "history": history})
        if self.error:
            raise self.error
        if self.during_call:
            self.during_call()
        return f"טיוטה {len(self.calls)}"


class FakeCritic:
    """FAKE critic: returns the scripted evaluations in order (or raises) and records what it was given."""
    def __init__(self, *script):
        self.script, self.calls = list(script), []

    def __call__(self, question, evidence_json, draft):
        self.calls.append({"question": question, "evidence_json": evidence_json, "draft": draft})
        step = self.script[len(self.calls) - 1]
        if isinstance(step, Exception):
            raise step
        return step


class LoopTests(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.dir = Path(self._dir.name)
        self.warehouse = make_warehouse(self.dir / "warehouse.duckdb")
        self.stream_db = make_stream(self.dir / "stream.sqlite")
        self.audit_path = self.dir / "audit.jsonl"
        self.audit = AuditLog(self.audit_path)

    def evidence(self, question="מה קורה עם האוזניות?"):
        return build_evidence(question, [], warehouse_path=self.warehouse, stream_db=self.stream_db)

    def run_loop(self, actor, critic, question="מה קורה עם האוזניות?", **kwargs):
        evidence = self.evidence(question)
        return evidence, answer_question(question, [], evidence=evidence, actor=actor, critic=critic, audit=self.audit, **kwargs)

    def test_approval_on_the_first_attempt_adds_the_snapshot_footer(self):
        evidence, outcome = self.run_loop(FakeActor(), FakeCritic(ACCEPT))
        self.assertEqual((outcome.status, outcome.attempts, outcome.answer), ("approved", 1, "טיוטה 1"))
        for part in (evidence.snapshot_id, evidence.taken_at, "checkpoint", "16", evidence.stream_watermark):
            self.assertIn(part, outcome.display_text)

    def test_approval_on_attempt_two_repairs_with_draft_feedback_and_the_same_evidence(self):
        actor, critic = FakeActor(), FakeCritic(reject("ההכנסה היא 122.00 ₪"), ACCEPT)
        evidence, outcome = self.run_loop(actor, critic)
        self.assertEqual((outcome.status, outcome.attempts, outcome.answer), ("approved", 2, "טיוטה 2"))
        self.assertEqual((actor.calls[0]["previous_draft"], actor.calls[0]["feedback"]), (None, None))
        self.assertEqual((actor.calls[1]["previous_draft"], actor.calls[1]["feedback"]), ("טיוטה 1", "ההכנסה היא 122.00 ₪"))
        self.assertEqual([call["draft"] for call in critic.calls], ["טיוטה 1", "טיוטה 2"])
        # one frozen package: the very same string object reaches the actor, the critic and the repair
        for call in actor.calls + critic.calls:
            self.assertIs(call["evidence_json"], evidence.json)

    def test_three_rejections_stop_with_the_not_approved_message(self):
        actor, critic = FakeActor(), FakeCritic(reject("א"), reject("ב"), reject("ג"))
        _, outcome = self.run_loop(actor, critic)
        self.assertEqual((outcome.status, outcome.attempts, outcome.answer), ("rejected_3x", 3, None))
        self.assertIn("לא התקבלה תשובה מאושרת", outcome.display_text)
        self.assertEqual((len(actor.calls), len(critic.calls)), (3, 3))  # never a fourth attempt

    def test_audit_log_has_snapshot_drafts_decisions_and_final(self):
        evidence, _ = self.run_loop(FakeActor(), FakeCritic(reject("תקן"), ACCEPT), "שאלה לבדיקה")
        records = read_audit(self.audit_path)
        self.assertEqual([record["event"] for record in records], ["snapshot", "draft", "decision", "draft", "decision", "final"])
        self.assertEqual({record["snapshot_id"] for record in records}, {evidence.snapshot_id})
        snapshot, first_draft, first_decision, _, second_decision, final = records
        self.assertEqual((snapshot["sha256"], snapshot["stream_checkpoint"], snapshot["question"], snapshot["injected_first_draft"]),
                         (evidence.sha256, 16, "שאלה לבדיקה", False))
        self.assertEqual((first_draft["attempt"], first_draft["text"]), (1, "טיוטה 1"))  # the rejected draft lives in the audit log
        self.assertEqual((first_decision["is_acceptable"], first_decision["feedback"]), (False, "תקן"))
        self.assertTrue(second_decision["is_acceptable"])
        self.assertEqual((final["status"], final["attempts"]), ("approved", 2))

    def test_injected_first_draft_is_marked_and_skips_the_actor_on_attempt_one(self):
        actor = FakeActor()
        _, outcome = self.run_loop(actor, FakeCritic(reject("ההכנסה שגויה"), ACCEPT), first_draft="ההכנסה היא 999 ₪")
        self.assertEqual((outcome.status, outcome.attempts), ("approved", 2))
        self.assertEqual(len(actor.calls), 1)
        self.assertEqual((actor.calls[0]["previous_draft"], actor.calls[0]["feedback"]), ("ההכנסה היא 999 ₪", "ההכנסה שגויה"))
        records = read_audit(self.audit_path)
        self.assertTrue(records[0]["injected_first_draft"])
        self.assertEqual([record["source"] for record in records if record["event"] == "draft"], ["injected", "actor"])

    def test_critic_failure_ends_in_a_documented_error_state(self):
        for failure in (LLMError("critic returned no parsable evaluation"), LLMError("critic call failed: APIConnectionError")):
            with self.subTest(failure=str(failure)):
                _, outcome = self.run_loop(FakeActor(), FakeCritic(failure))
                self.assertEqual((outcome.status, outcome.answer, outcome.error), ("error", None, str(failure)))
                self.assertIn("לא התקבלה תשובה מאושרת", outcome.display_text)
                final = read_audit(self.audit_path)[-1]
                self.assertEqual((final["event"], final["status"], final["error"]), ("final", "error", str(failure)))

    def test_actor_failure_ends_in_error_without_asking_the_critic(self):
        critic = FakeCritic()
        _, outcome = self.run_loop(FakeActor(error=LLMError("actor call failed: RateLimitError")), critic)
        self.assertEqual((outcome.status, critic.calls), ("error", []))

    def test_snapshot_is_frozen_when_an_event_is_ingested_while_answering(self):
        """A valid, unique order lands in the stream DB while the actor generates; actor, critic and repair keep one snapshot."""
        ingested = []
        actor = FakeActor(during_call=lambda: ingested or ingested.append(ingest_next(self.stream_db, order_event("order-new", 200, 700))))
        critic = FakeCritic(reject("תקן"), ACCEPT)
        evidence, outcome = self.run_loop(actor, critic)
        self.assertEqual(ingested[0]["status"], "accepted")  # the event really was committed in the meantime
        self.assertEqual(outcome.status, "approved")
        for call in actor.calls + critic.calls:
            self.assertIs(call["evidence_json"], evidence.json)
        self.assertEqual(evidence.data["stream"]["checkpoint"], 16)
        self.assertEqual(evidence.data["stream"]["open_order_windows"]["rows"][0]["orders"], 1)
        self.assertIn("16", outcome.display_text)

        fresh = self.evidence("שאלה חדשה")  # a new question gets a new snapshot that sees the update
        self.assertEqual(fresh.data["stream"]["checkpoint"], 17)
        self.assertEqual(fresh.data["stream"]["counters"]["accepted_orders"], evidence.data["stream"]["counters"]["accepted_orders"] + 1)
        self.assertEqual(fresh.data["stream"]["open_order_windows"]["rows"][0]["orders"], 2)  # the counter of the open window grew
        self.assertNotEqual(fresh.sha256, evidence.sha256)

    def test_new_question_sees_an_alert_or_a_closed_window_after_an_update(self):
        before = self.evidence()
        self.assertEqual(before.data["stream"]["alerts"]["total"], 1)
        self.assertEqual(before.data["stream"]["closed_order_windows"]["total"], 3)
        ingest_next(self.stream_db, order_event("order-far", 400, 100))  # moves the watermark: window 10:03 closes
        after = self.evidence()
        self.assertEqual(after.data["stream"]["closed_order_windows"]["total"], 4)
        self.assertEqual(after.data["stream"]["open_order_windows"]["rows"][0]["window_start"], "2026-11-01T10:06:00.000+00:00")

        alert_db = make_stream(self.dir / "alert.sqlite", deliveries=0)
        for second, key in ((10, "r1"), (12, "r2")):
            ingest_next(alert_db, review_event(key, second, 1))
        mid = build_evidence("שאלה", [], warehouse_path=self.warehouse, stream_db=alert_db)
        self.assertEqual(mid.data["stream"]["alerts"]["total"], 0)
        ingest_next(alert_db, review_event("r3", 15, 1))  # the third negative review in one window
        late = build_evidence("שאלה", [], warehouse_path=self.warehouse, stream_db=alert_db)
        self.assertEqual([(alert["product_id"], alert["negative_reviews"]) for alert in late.data["stream"]["alerts"]["rows"]], [(5, 3)])


class LLMWrapperTests(unittest.TestCase):
    """The real critic/actor wrappers with a FAKE OpenAI client: parse failures and API errors become LLMError."""

    def patched_client(self, **completions):
        client = mock.Mock()
        for name, value in completions.items():
            setattr(client.chat.completions, name, value)
        return mock.patch.object(llm, "_client", return_value=client)

    def parsed(self, evaluation):
        return mock.Mock(return_value=mock.Mock(choices=[mock.Mock(message=mock.Mock(parsed=evaluation))]))

    def test_valid_evaluation_passes_through(self):
        with self.patched_client(parse=self.parsed(Evaluation(is_acceptable=True, feedback="ok"))):
            self.assertEqual(llm.make_critic()("q", "{}", "d"), Evaluation(is_acceptable=True, feedback="ok"))

    def test_unparsable_or_invalid_evaluations_raise(self):
        cases = {"no parsed object": self.parsed(None),
                 "rejection without feedback": self.parsed(Evaluation(is_acceptable=False, feedback="  ")),
                 "schema violation": mock.Mock(side_effect=ValueError("validation error")),
                 "API error": mock.Mock(side_effect=openai.APIConnectionError(request=mock.Mock()))}
        for name, parse in cases.items():
            with self.subTest(name), self.patched_client(parse=parse), self.assertRaises(LLMError):
                llm.make_critic()("q", "{}", "d")

    def test_actor_api_error_and_empty_answer_raise(self):
        empty = mock.Mock(return_value=mock.Mock(choices=[mock.Mock(message=mock.Mock(content=" "))]))
        for create in (mock.Mock(side_effect=openai.APIConnectionError(request=mock.Mock())), empty):
            with self.patched_client(create=create), self.assertRaises(LLMError):
                llm.make_actor()("q", [], "{}", None, None)

    def test_the_client_never_retries_silently(self):
        with mock.patch.object(llm, "OpenAI") as constructor, mock.patch.object(llm, "load_dotenv"):
            llm._client()
        self.assertEqual(constructor.call_args.kwargs["max_retries"], 0)


if __name__ == "__main__":
    unittest.main()
