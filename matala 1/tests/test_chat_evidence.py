import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from shopil.evidence import MAX_WINDOWS, build_evidence
from streaming_lab import StreamEngine, generate_order_fixture

from test_chat_fixtures import PAID_ORDERS, PAID_REVENUE_ILS, make_stream, make_warehouse


class EvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory()
        cls.dir = Path(cls._dir.name)
        cls.warehouse = make_warehouse(cls.dir / "warehouse.duckdb")
        cls.stream_db = make_stream(cls.dir / "stream.sqlite")  # teaching fixture, not finalized

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()

    def build(self, question, history=(), stream_db=None):
        return build_evidence(question, list(history), warehouse_path=self.warehouse, stream_db=stream_db or self.stream_db)

    def test_identity_fields_and_hash(self):
        evidence = self.build("מה קורה עם מוצר 5?")
        self.assertEqual(evidence.sha256, hashlib.sha256(evidence.json.encode("utf-8")).hexdigest())
        self.assertEqual(json.loads(evidence.json), evidence.data)
        self.assertIn("cp16", evidence.snapshot_id)  # the stream checkpoint is part of the id
        self.assertEqual(evidence.data["question"], "מה קורה עם מוצר 5?")
        self.assertNotEqual(self.build("שוב").snapshot_id, evidence.snapshot_id)  # counter/uuid: every question is a new snapshot

    def test_batch_section(self):
        batch = self.build("שאלה").data["batch"]
        self.assertEqual(batch["tables"], ["marts.mart_product_reviews", "marts.fct_orders", "staging.stg_reviews"])
        self.assertEqual(batch["paid_orders_total"], {"paid_orders": PAID_ORDERS, "revenue_ils": PAID_REVENUE_ILS})
        self.assertEqual(batch["time_range"]["paid_orders_order_date"], ["2025-03-01", "2025-03-07"])  # the cancelled order (03-08) is excluded
        self.assertEqual([product["product_id"] for product in batch["products"]], [1, 3, 5, 6])
        headphones = next(product for product in batch["products"] if product["product_id"] == 5)
        self.assertEqual((headphones["negative_share"], headphones["revenue_ils"], headphones["revenue_rank"]), (0.5, 476.0, 2))

    def test_stream_section_matches_the_teaching_reference(self):
        stream = self.build("שאלה").data["stream"]
        self.assertEqual((stream["checkpoint"], stream["watermark"]), (16, "2026-11-01T10:03:15.000+00:00"))
        self.assertEqual(stream["config"], {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3})
        self.assertEqual(stream["totals_accepted"]["revenue_ils"], 122.0)  # course reference: accepted 122.00
        self.assertEqual((stream["late_events"]["order_cents"], stream["late_events"]["order_ils"]), (1300, 13.0))  # late 13.00
        self.assertEqual(stream["dead_letters"]["count"], 1)
        self.assertEqual([(alert["product_id"], alert["negative_reviews"]) for alert in stream["alerts"]["rows"]], [(5, 3)])
        open_window = stream["open_order_windows"]["rows"][0]
        self.assertEqual((open_window["state"], open_window["orders"], open_window["revenue_ils"]), ("open", 1, 12.0))
        self.assertEqual(open_window["closes_when_watermark_reaches"], "2026-11-01T10:04:10.000+00:00")
        closed = stream["closed_order_windows"]["rows"]
        self.assertEqual({window["closure_reason"] for window in closed}, {"watermark"})
        self.assertEqual(sum(window["revenue_cents"] for window in closed) + open_window["revenue_cents"], 12200)

    def test_queries_are_listed_for_rerun(self):
        queries = self.build("מה דעת הלקוחות על האוזניות?").data["queries"]
        self.assertEqual([query["name"] for query in queries],
                         ["product_metrics", "paid_order_totals", "paid_orders_time_range", "reviews_time_range", "product_review_texts"])
        texts = queries[-1]
        self.assertEqual((texts["params"], texts["row_count"]), ([5, 8], 4))
        self.assertIn("FROM staging.stg_reviews", texts["sql"])

    def test_batch_and_stream_are_separate_and_never_summed(self):
        evidence = self.build("כמה הכנסות יש בסך הכל?")
        reconciliation = evidence.data["reconciliation"]
        self.assertFalse(reconciliation["combination_allowed"])
        self.assertTrue(any("payment status" in reason for reason in reconciliation["reasons"]))
        self.assertFalse(reconciliation["time_overlap"]["overlap"])  # 2025 batch vs 2026 stream
        self.assertEqual(reconciliation["product_id_mapping"]["missing_in_batch"], [])
        self.assertNotIn(str(round(PAID_REVENUE_ILS + 122.0, 2)), evidence.json)
        self.assertFalse(any("stream" in key or "revenue_cents" in key for key in evidence.data["batch"]))

    def test_product_without_reviews_has_count_zero_and_null_average(self):
        evidence = self.build("מה הדירוג של המטען?")
        charger = next(product for product in evidence.data["batch"]["products"] if product["product_id"] == 6)
        self.assertEqual((charger["review_count"], charger["avg_rating"], charger["negative_share"]), (0, None, None))
        texts = evidence.data["batch"]["review_texts"]["6"]
        self.assertEqual((texts["clean_reviews_total"], texts["shown"], texts["reviews"]), (0, 0, []))

    def test_review_texts_for_named_products(self):
        evidence = self.build("מה כתבו על מוצר 5 ועל עכבר אלחוטי?")
        self.assertEqual([product["product_id"] for product in evidence.data["mentioned_products"]], [3, 5])
        reviews = evidence.data["batch"]["review_texts"]["5"]["reviews"]
        self.assertEqual([review["review_id"] for review in reviews], [102, 101, 104, 103])  # negative first, then newest
        self.assertEqual(self.build("מה המצב?").data["batch"]["review_texts"], {})  # no product named, none in history

    def test_follow_up_resolves_the_product_from_history(self):
        history = [{"role": "user", "content": "ספר לי על האוזניות"},
                   {"role": "assistant", "content": "לאוזניות יש 4 ביקורות."}]
        evidence = self.build("ומה הדירוג הממוצע שלו?", history)
        self.assertEqual(evidence.data["mentioned_products"], [{"product_id": 5, "product_name": "אוזניות", "found_in": "history"}])
        self.assertIn("5", evidence.data["batch"]["review_texts"])
        named = self.build("ומה לגבי המטען?", history)  # the question itself wins over history
        self.assertEqual([(product["product_id"], product["found_in"]) for product in named.data["mentioned_products"]], [(6, "question")])

    def test_lists_are_bounded_and_truncation_is_flagged(self):
        db = self.dir / "many_windows.sqlite"
        with StreamEngine(db, window_seconds=10, grace_seconds=0) as engine:
            for item in generate_order_fixture(80):
                engine.ingest(item.event, offset=item.offset)
        closed = self.build("שאלה", stream_db=db).data["stream"]["closed_order_windows"]
        self.assertGreater(closed["total"], MAX_WINDOWS)
        self.assertEqual((closed["shown"], len(closed["rows"]), closed["truncated"]), (MAX_WINDOWS, MAX_WINDOWS, True))

    def test_missing_stream_db_is_reported_as_unavailable(self):
        evidence = self.build("שאלה", stream_db=self.dir / "nope.sqlite")
        self.assertFalse(evidence.data["stream"]["available"])
        self.assertFalse(evidence.data["reconciliation"]["combination_allowed"])
        self.assertIn("cpNone", evidence.snapshot_id)


if __name__ == "__main__":
    unittest.main()
