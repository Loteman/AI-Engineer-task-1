from __future__ import annotations

import asyncio
import json
import sys
from datetime import timedelta
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from streaming_lab import (
    Delivery,
    Event,
    StreamEngine,
    batch_truth,
    generate_order_fixture,
    run_live,
    run_microbatch,
    teaching_fixture,
)
from streaming_lab.events import T0
from streaming_lab.reporting import canonical_results, money

from shopil.agents import run_actor_critic
from shopil.evidence import build_evidence_pack

EXP_DB_DIR = ROOT / "data" / "stream" / "experiments"
EXP_DB_DIR.mkdir(parents=True, exist_ok=True)
REPORT_DIR = ROOT / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)


def fresh_db(name: str) -> Path:
    p = EXP_DB_DIR / f"{name}.sqlite"
    if p.exists():
        p.unlink()
    return p


def exp1_load_and_clean() -> dict:
    print("▶ ניסוי 1: טעינה וניקוי (DuckDB & dbt)...")
    with duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True) as con:
        raw_orders = con.execute("SELECT COUNT(*) FROM raw.orders").fetchone()[0]
        fct_orders = con.execute("SELECT COUNT(*) FROM marts.fct_orders").fetchone()[0]
        paid_cnt, paid_rev = con.execute(
            "SELECT COUNT(*), ROUND(CAST(SUM(amount) AS DOUBLE), 2) FROM marts.fct_orders WHERE status='paid'"
        ).fetchone()
        raw_rev_cnt = con.execute("SELECT COUNT(*) FROM raw.reviews").fetchone()[0]
        rated_cnt = con.execute("SELECT COUNT(*) FROM raw.reviews WHERE rating BETWEEN 1 AND 5").fetchone()[0]
        text_cnt = con.execute(
            "SELECT COUNT(*) FROM raw.reviews WHERE rating BETWEEN 1 AND 5 AND NULLIF(TRIM(text), '') IS NOT NULL"
        ).fetchone()[0]
        clean_rev_cnt = con.execute("SELECT COUNT(*) FROM staging.stg_reviews").fetchone()[0]
        products_cnt = con.execute("SELECT COUNT(*) FROM marts.mart_product_reviews").fetchone()[0]

    assert (raw_orders, fct_orders, paid_cnt) == (600, 549, 402)
    assert abs(paid_rev - 97210.10) < 0.01
    assert (raw_rev_cnt, rated_cnt, text_cnt, clean_rev_cnt, products_cnt) == (310, 304, 298, 289, 8)
    return {
        "raw_orders": raw_orders,
        "fct_orders": fct_orders,
        "paid_orders": paid_cnt,
        "paid_revenue_ils": paid_rev,
        "review_funnel": [raw_rev_cnt, rated_cnt, text_cnt, clean_rev_cnt],
        "mart_products": products_cnt,
    }


async def exp2_record_vs_batch() -> dict:
    print("▶ ניסוי 2: רשומה בודדת מול קבוצות קטנות...")
    events = [
        Delivery(i, Event(f"rb-{i}", "order", T0 + timedelta(seconds=2 * i), 5, amount_cents=1000 + i))
        for i in range(12)
    ]
    with StreamEngine(fresh_db("exp2_live")) as eng:
        s_live = await run_live(eng, events, duration_s=None, interval_s=0.01)
        res_live = canonical_results(eng.finalize_demo())
    with StreamEngine(fresh_db("exp2_mb")) as eng:
        s_mb = await run_microbatch(eng, events, duration_s=None, interval_s=0.01, max_batch_size=5, max_wait_s=0.2)
        res_mb = canonical_results(eng.finalize_demo())

    assert res_live == res_mb
    return {
        "live": {"produced": s_live["produced"], "consumed": s_live["consumed"]},
        "microbatch": {
            "produced": s_mb["produced"],
            "consumed": s_mb["consumed"],
            "batch_sizes": s_mb["batch_sizes"],
            "flush_counts": s_mb["flush_counts"],
        },
        "canonical_equal": res_live == res_mb,
    }


async def exp3_batch_sizes_and_drain() -> dict:
    print("▶ ניסוי 3: שלושת מצבי השחרור (max_size, max_wait, final_drain)...")
    # 1. max_size + final_drain (7 אירועים מהירים, גודל 5 -> [5, 2])
    fast = [Delivery(i, Event(f"f-{i}", "order", T0 + timedelta(seconds=i), 5, amount_cents=500)) for i in range(7)]
    with StreamEngine(fresh_db("exp3_fast")) as eng:
        st_fast = await run_microbatch(eng, fast, duration_s=None, interval_s=0.005, max_batch_size=5, max_wait_s=0.5)
        eng.finalize_demo()

    # 2. max_wait (3 אירועים איטיים, max_wait קטן)
    slow = [Delivery(i, Event(f"s-{i}", "order", T0 + timedelta(seconds=i), 5, amount_cents=500)) for i in range(3)]
    with StreamEngine(fresh_db("exp3_slow")) as eng:
        st_slow = await run_microbatch(eng, slow, duration_s=None, interval_s=0.10, max_batch_size=5, max_wait_s=0.03)
        eng.finalize_demo()

    assert sum(st_fast["batch_sizes"]) == st_fast["consumed"] == 7
    assert sum(st_slow["batch_sizes"]) == st_slow["consumed"] == 3
    assert st_fast["flush_counts"]["max_size"] > 0 and st_fast["flush_counts"]["final_drain"] > 0
    assert st_slow["flush_counts"]["max_wait"] > 0
    return {
        "fast_mode": {"batch_sizes": st_fast["batch_sizes"], "flush_counts": st_fast["flush_counts"], "consumed": st_fast["consumed"]},
        "slow_mode": {"batch_sizes": st_slow["batch_sizes"], "flush_counts": st_slow["flush_counts"], "consumed": st_slow["consumed"]},
    }


def exp4_window_and_late() -> dict:
    print("▶ ניסוי 4: חלון ואיחור (17 משלוחים)...")
    small = teaching_fixture()
    truth = batch_truth(small)
    with StreamEngine(fresh_db("exp4_teach"), out_of_order_seconds=0, grace_seconds=10) as eng:
        for item in small:
            eng.ingest(item.event, offset=item.offset)
        res = eng.finalize_demo()

    assert res["totals"]["revenue_cents"] == 12200
    assert res["totals"]["late_order_cents"] == 1300
    assert res["totals"]["revenue_cents"] + res["totals"]["late_order_cents"] == truth["revenue_cents"] == 13500
    return {
        "revenue_windows": res["revenue_windows"],
        "late_events_count": len(res["late_events"]),
        "accepted_ils": money(res["totals"]["revenue_cents"]),
        "late_ils": money(res["totals"]["late_order_cents"]),
        "batch_truth_ils": money(truth["revenue_cents"]),
    }


def exp5_grace_policy_comparison() -> dict:
    print("▶ ניסוי 5: שינוי מדיניות Grace (0, 10, 120)...")
    orders = generate_order_fixture(n=300, seed=7)
    truth = batch_truth(orders)
    rows = []
    for grace in (0, 10, 120):
        with StreamEngine(fresh_db(f"exp5_g{grace}"), out_of_order_seconds=0, grace_seconds=grace) as eng:
            for item in orders:
                eng.ingest(item.event, offset=item.offset)
            res = eng.finalize_demo()
        assert res["totals"]["revenue_cents"] + res["totals"]["late_order_cents"] == truth["revenue_cents"]
        rows.append({
            "grace_seconds": grace,
            "accepted_orders": res["totals"]["orders"],
            "accepted_ils": money(res["totals"]["revenue_cents"]),
            "late_orders": res["totals"]["late_orders"],
            "late_ils": money(res["totals"]["late_order_cents"]),
        })
    return {"batch_truth_ils": money(truth["revenue_cents"]), "scenarios": rows}


def exp6_duplicates_and_replay() -> dict:
    print("▶ ניסוי 6: כפילות event_id וקריאה חוזרת (replay) אחרי פתיחה מחדש...")
    db_path = fresh_db("exp6_dedup")
    e1 = Event("dup-order-1", "order", T0, 5, amount_cents=2000)
    e1_new_offset = Event("dup-order-1", "order", T0, 5, amount_cents=2000)

    with StreamEngine(db_path) as eng:
        s1 = eng.ingest(e1, offset=0)["status"]
        s2 = eng.ingest(e1_new_offset, offset=1)["status"]
        snap_before = canonical_results(eng.snapshot())

    # פתיחה מחדש של המסד ושידור חוזר (replay) של אותו offset=0
    with StreamEngine(db_path) as eng2:
        s_replay = eng2.ingest(e1, offset=0)["status"]
        snap_after = canonical_results(eng2.snapshot())

    assert snap_before == snap_after
    assert snap_after["totals"]["orders"] == 1 and snap_after["totals"]["revenue_cents"] == 2000
    return {"first": s1, "duplicate_new_offset": s2, "replay_reopened": s_replay, "orders": snap_after["totals"]["orders"], "revenue_cents": snap_after["totals"]["revenue_cents"]}


def exp7_actor_critic_and_repair() -> dict:
    print("▶ ניסוי 7: תשובה קיימת, המשך, חסר, וטיוטה פגומה + תיקון אמיתי (OpenAI)...")
    db_path = EXP_DB_DIR / "exp4_teach.sqlite"

    # א. שאלה על נתון קיים
    p1 = build_evidence_pack("כמה הכנסות היו מהזמנות ששולמו ב-Batch ומה ההכנסות הסגורות בזרם?", db_path)
    r1 = run_actor_critic(p1["question"], p1)

    # ב. שאלת המשך
    hist = [{"role": "user", "content": p1["question"]}, {"role": "assistant", "content": r1["answer"]}]
    p2 = build_evidence_pack("וכמה הזמנות מאוחרות היו בזרם הזה?", db_path)
    r2 = run_actor_critic(p2["question"], p2, history=hist)

    # ג. שאלה על נתון חסר
    p3 = build_evidence_pack("כמה הזמנות היו ממאדים?", db_path)
    r3 = run_actor_critic(p3["question"], p3)

    # ד. טיוטה ראשונה פגומה (בדיקה מדומה לטיוטה #1 בלבד; המעריך והתיקון של היוצר אמיתיים!)
    p4 = build_evidence_pack("מה ההכנסות מהזמנות ששולמו ב-Batch?", db_path)
    r4 = run_actor_critic(
        p4["question"],
        p4,
        override_first_draft="ההכנסות ב-Batch הן 999,999 ש\"ח (מחובר יחד עם הזרם).",
    )
    assert r4["attempts"][0]["is_acceptable"] is False, "המעריך היה צריך לדחות את הטיוטה הפגומה!"
    assert r4["approved"] is True and len(r4["attempts"]) >= 2, "היוצר היה צריך לתקן והמעריך לאשר בניסיון הבא!"

    return {
        "existing_data_status": r1["final_status"],
        "followup_status": r2["final_status"],
        "missing_data_status": r3["final_status"],
        "repair_flow_note": "טיוטה ראשונה פגומה (מדומה) -> דחייה ע\"י מעריך אמיתי -> תיקון ואישור ע\"י יוצר ומעריך אמיתיים",
        "repair_attempts": len(r4["attempts"]),
        "repair_final_status": r4["final_status"],
        "repair_first_feedback": r4["attempts"][0]["feedback"],
    }


def exp8_update_during_query() -> dict:
    print("▶ ניסוי 8: עדכון בזמן שאלה (צילום מצב קבוע מול שאלה חדשה)...")
    db_path = fresh_db("exp8_live_update")
    with StreamEngine(db_path) as eng:
        eng.ingest(Event("u-1", "order", T0, 5, amount_cents=1500), offset=0)

    # צילום מצב לפני אירוע חדש
    pack_before = build_evidence_pack("מה הסכום כרגע בזרם החי?", db_path)
    assert pack_before["streaming_data"]["orders_summary"]["open_revenue_cents"] == 1500

    # אירוע חדש נכנס בזמן יצירת התשובה
    with StreamEngine(db_path) as eng:
        eng.ingest(Event("u-2", "order", T0 + timedelta(seconds=5), 5, amount_cents=2500), offset=1)

    # חבילת הראיות של השאלה הראשונה נשארת קבועה (1500 אגורות)
    res_before = run_actor_critic(pack_before["question"], pack_before)
    assert pack_before["streaming_data"]["orders_summary"]["open_revenue_cents"] == 1500

    # שאלה חדשה רואה צילום מצב מעודכן (4000 אגורות)
    pack_after = build_evidence_pack("מה הסכום העדכני בזרם החי עכשיו?", db_path)
    assert pack_after["streaming_data"]["orders_summary"]["open_revenue_cents"] == 4000
    res_after = run_actor_critic(pack_after["question"], pack_after)

    return {
        "snapshot_before": {"id": pack_before["snapshot_id"], "open_cents": 1500, "status": res_before["final_status"]},
        "snapshot_after": {"id": pack_after["snapshot_id"], "open_cents": 4000, "status": res_after["final_status"]},
    }


async def main() -> None:
    summary = {
        "exp1_load_clean": exp1_load_and_clean(),
        "exp2_record_vs_batch": await exp2_record_vs_batch(),
        "exp3_sizes_and_drain": await exp3_batch_sizes_and_drain(),
        "exp4_window_and_late": exp4_window_and_late(),
        "exp5_grace_policy": exp5_grace_policy_comparison(),
        "exp6_duplicates_replay": exp6_duplicates_and_replay(),
        "exp7_actor_critic_repair": exp7_actor_critic_and_repair(),
        "exp8_update_during_query": exp8_update_during_query(),
    }

    out_json = REPORT_DIR / "experiments_summary.json"
    out_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n🎉 כל 8 הניסויים עברו בהצלחה! התוצאות נשמרו ב-{out_json}")


if __name__ == "__main__":
    asyncio.run(main())