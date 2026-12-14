import asyncio
import sys
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from streaming_lab import (
    Delivery,
    Event,
    StreamEngine,
    batch_truth,
    generate_review_fixture,
    run_live,
    run_microbatch,
    teaching_fixture,
)
from streaming_lab.events import T0
from streaming_lab.reporting import canonical_results, money

STREAM_DIR = ROOT / "data" / "stream"
STREAM_DIR.mkdir(parents=True, exist_ok=True)


def clean_db(name: str) -> Path:
    db_path = STREAM_DIR / f"{name}.sqlite"
    if db_path.exists():
        db_path.unlink()
    return db_path


def test_teaching_fixture() -> None:
    print("\n=== 1. בדיקת 17 משלוחי ההוראה (Grace=10, OOO=0) ===")
    small = teaching_fixture()
    truth = batch_truth(small)
    with StreamEngine(clean_db("teaching"), out_of_order_seconds=0, grace_seconds=10) as engine:
        for item in small:
            engine.ingest(item.event, offset=item.offset)
        result = engine.finalize_demo()

    rev = result["totals"]["revenue_cents"]
    late = result["totals"]["late_order_cents"]
    print(f"הכנסה בחלונות: {money(rev)} | הכנסה מאוחרת: {money(late)} | חישוב מלא: {money(truth['revenue_cents'])}")
    print(f"כפילויות שזוהו: {result['stats']['duplicates']} | רשומות פסולות (dead_letters): {result['stats']['invalid']}")

    assert rev == 12200, f"ציפינו ל-12200 אגורות, התקבל {rev}"
    assert late == 1300, f"ציפינו ל-1300 אגורות, התקבל {late}"
    assert rev + late == truth["revenue_cents"] == 13500
    print("✅ בדיקת 17 המשלוחים עברה בהצלחה!")


def test_review_alerts() -> None:
    print("\n=== 2. בדיקת התראת ביקורות שליליות (מוצר 5, סף=3) ===")
    reviews = generate_review_fixture()
    with StreamEngine(clean_db("reviews"), alert_threshold=3) as engine:
        for item in reviews:
            engine.ingest(item.event, offset=item.offset)
        result = engine.finalize_demo()

    alerts = result["alerts"]
    print(f"סה\"כ ביקורות ייחודיות: {result['totals']['reviews']} | התראות שנוצרו: {len(alerts)}")
    if alerts:
        print(f"פרטי התראה: מוצר={alerts[0]['product_id']}, שליליות בעת ההתראה={alerts[0]['negative_reviews']}")

    assert len(alerts) == 1, f"ציפינו להתראה אחת בלבד, נוצרו {len(alerts)}"
    assert alerts[0]["product_id"] == 5 and alerts[0]["negative_reviews"] == 3
    print("✅ בדיקת התראת הביקורות עברה בהצלחה!")


async def test_live_vs_microbatch() -> None:
    print("\n=== 3. השוואת רשומה בודדת (run_live) מול קבוצות קטנות (run_microbatch) ===")
    paced_orders = [
        Delivery(i, Event(f"order-{i}", "order", T0 + timedelta(seconds=2 * i), 5, amount_cents=1000 + i * 50))
        for i in range(12)
    ]

    def on_progress(snapshot: dict) -> None:
        r = snapshot["stats"]["received"]
        if r % 4 == 0 or r == 12:
            print(f"  [Live] עובדו: {r} | הזמנות: {snapshot['totals']['orders']} | הכנסה: {money(snapshot['totals']['revenue_cents'])}")

    with StreamEngine(clean_db("live_orders"), out_of_order_seconds=0, grace_seconds=10) as engine:
        live_stats = await run_live(
            engine, paced_orders, duration_s=None, interval_s=0.03, queue_maxsize=6, on_snapshot=on_progress
        )
        live_final = engine.finalize_demo()

    with StreamEngine(clean_db("microbatch_orders"), out_of_order_seconds=0, grace_seconds=10) as engine:
        mb_stats = await run_microbatch(
            engine, paced_orders, duration_s=None, interval_s=0.03, max_batch_size=5, max_wait_s=0.5, queue_maxsize=6
        )
        mb_final = engine.finalize_demo()

    print(f"Live: produced={live_stats['produced']}, consumed={live_stats['consumed']}")
    print(f"Microbatch: produced={mb_stats['produced']}, consumed={mb_stats['consumed']}, "
          f"batch_sizes={mb_stats['batch_sizes']}, flush_counts={mb_stats['flush_counts']}")

    assert live_stats["produced"] == live_stats["consumed"] == 12
    assert mb_stats["produced"] == mb_stats["consumed"] == 12
    assert canonical_results(live_final) == canonical_results(mb_final)
    print("✅ שני המסלולים הפיקו בדיוק את אותם canonical_results!")


async def test_partial_batch_timeout() -> None:
    print("\n=== 4. הוכחת שחרור קבוצה חלקית לפי זמן המתנה + final_drain ===")
    slow_orders = [
        Delivery(i, Event(f"slow-{i}", "order", T0 + timedelta(seconds=2 * i), 5, amount_cents=500))
        for i in range(4)
    ]
    with StreamEngine(clean_db("partial_batch"), out_of_order_seconds=0, grace_seconds=10) as engine:
        stats = await run_microbatch(
            engine, slow_orders, duration_s=None, interval_s=0.12, max_batch_size=5, max_wait_s=0.04
        )
        engine.finalize_demo()

    for b in stats["batch_details"]:
        print(f"  קבוצה #{b['index']}: גודל={b['size']}, סיבת שחרור={b['flush_reason']}, זמן איסוף={b['collection_wait_s']:.3f}s")

    assert stats["consumed"] == 4
    assert stats["flush_counts"].get("max_wait", 0) > 0, "ציפינו לשחרור קבוצה חלקית בגלל max_wait"
    print("✅ שחרור קבוצה חלקית בגלל פקיעת זמן הוכח בהצלחה!")


async def main() -> None:
    test_teaching_fixture()
    test_review_alerts()
    await test_live_vs_microbatch()
    await test_partial_batch_timeout()
    print("\n🎉 כל בדיקות שלב 2 (Streaming) עברו בהצלחה!")


if __name__ == "__main__":
    asyncio.run(main())