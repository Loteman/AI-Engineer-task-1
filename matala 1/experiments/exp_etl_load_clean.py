"""Part D - loading and cleaning (טעינה וניקוי).

Runs the real ETL (dlt + dbt) inside a TEMP COPY of etl/, so etl/warehouse.duckdb is never opened or changed.

    cd <ROOT> && PYTHONUTF8=1 uv run python experiments/exp_etl_load_clean.py

Writes results/etl/etl_load_clean.{md,json} (fresh load, rerun, metrics, exercise checker)
and results/etl/etl_modified_input.{md,json} (modified-input experiment). Exits non-zero on FAIL.
"""
from __future__ import annotations

import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import duckdb

from _report import Experiment, configure_stdout

ROOT = Path(__file__).resolve().parent.parent
ETL = ROOT / "etl"

# reference values of the assignment (original course snapshot)
REF = {"raw_orders": 600, "stg_orders": 600, "fct_orders": 549, "paid_orders": 402,
       "paid_revenue": Decimal("97210.10"), "reviews": (310, 304, 298, 289), "products": 8}

COUNT_QUERIES = {
    "raw.orders": "select count(*) from raw.orders",
    "raw.customers": "select count(*) from raw.customers",
    "raw.products": "select count(*) from raw.products",
    "raw.reviews": "select count(*) from raw.reviews",
    "staging.stg_orders": "select count(*) from staging.stg_orders",
    "staging.stg_reviews": "select count(*) from staging.stg_reviews",
    "marts.fct_orders": "select count(*) from marts.fct_orders",
    "marts.fct_orders paid": "select count(*) from marts.fct_orders where status = 'paid'",
    "marts.mart_product_reviews": "select count(*) from marts.mart_product_reviews",
    "distinct raw.orders.order_id": "select count(distinct order_id) from raw.orders",
}
ORDERS_CONTENT = ("select order_id, customer_id, product_id, quantity, amount, status, order_date, updated_at "
                  "from raw.orders order by order_id")
MART_SQL = "select * from marts.mart_product_reviews order by product_id"
PAID_FCT = "select coalesce(sum(amount), 0) from marts.fct_orders where status = 'paid'"

# deliberately wrong mart: joins paid orders straight to reviews (the mistake the dbt tests must catch)
NAIVE_MART = """
select p.product_id, p.product_name, p.category,
       count(distinct r.review_id)                 as review_count,
       round(avg(r.rating), 2)                     as avg_rating,
       count(r.review_id) filter (where r.rating <= 2) as negative_reviews,
       count(o.order_id)                           as paid_orders,
       coalesce(sum(o.amount), 0)                  as revenue
from {{ ref('stg_products') }} p
left join {{ ref('stg_reviews') }} r using (product_id)
left join {{ ref('fct_orders') }} o on o.product_id = p.product_id and o.status = 'paid'
group by all
"""


class Sandbox:
    """Temp copy of the etl tree with its own warehouse and dlt state."""

    def __init__(self, base: Path):
        self.dir = base / "etl"
        self.dir.mkdir()
        for name in ("data", "pipelines", "dbt_project", ".dlt"):
            shutil.copytree(ETL / name, self.dir / name,
                            ignore=shutil.ignore_patterns("target", "logs", "pipelines" if name == ".dlt" else "~"))
        (self.dir / "exercises").mkdir()
        shutil.copy(ETL / "exercises" / "check_exercise.py", self.dir / "exercises")
        self.warehouse = self.dir / "warehouse.duckdb"
        self.env = {**os.environ, "PYTHONUTF8": "1", "WAREHOUSE_PATH": str(self.warehouse)}

    def run(self, args: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, *args], cwd=cwd or self.dir, env=self.env,
                              capture_output=True, text=True, encoding="utf-8")

    def dlt_orders(self) -> tuple[int, int]:
        """Run the course pipeline; return (exit code, orders rows written in this run)."""
        p = self.run(["pipelines/02_dlt_pipeline.py", "--offline"])
        m = re.search(r"orders written in this run: (\d+)", p.stdout)
        return p.returncode, int(m.group(1)) if m else 0

    def dlt_reviews(self) -> int:
        return self.run(["pipelines/04_reviews_pipeline.py"]).returncode

    def dbt(self, *select: str) -> subprocess.CompletedProcess:
        args = ["-m", "dbt.cli.main", "build", "--no-use-colors", "--profiles-dir", "."]
        return self.run(args + (["--select", *select] if select else []), cwd=self.dir / "dbt_project")

    def q(self, sql: str) -> list[tuple]:
        con = duckdb.connect(str(self.warehouse), read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def one(self, sql: str):
        return self.q(sql)[0][0]

    def counts(self) -> dict[str, int]:
        return {name: self.one(sql) for name, sql in COUNT_QUERIES.items()}

    def paid(self) -> tuple[int, Decimal]:
        return self.one(COUNT_QUERIES["marts.fct_orders paid"]), self.one(PAID_FCT)

    @property
    def reviews_json(self) -> Path:
        return self.dir / "data" / "raw" / "reviews.json"

    @property
    def orders_csv(self) -> Path:
        return self.dir / "data" / "raw" / "orders.csv"


def dbt_summary(p: subprocess.CompletedProcess) -> str:
    m = re.search(r"Done\. PASS=\d+ WARN=\d+ ERROR=\d+ SKIP=\d+", p.stdout)
    return m.group(0) if m else f"no summary (exit {p.returncode})"


def python_review_rules(reviews: list[dict]) -> tuple[tuple[int, int, int, int], dict[int, dict]]:
    """The cleaning rules re-implemented in plain Python, independent of SQL: counts per rule + retained reviews."""
    after_rating = [r for r in reviews if isinstance(r["rating"], int) and 1 <= r["rating"] <= 5]
    after_text = [r for r in after_rating if r["text"].strip()]
    retained: dict[int, dict] = {}
    for r in after_text:
        if r["review_id"] not in retained or r["created_at"] < retained[r["review_id"]]["created_at"]:
            retained[r["review_id"]] = r
    return (len(reviews), len(after_rating), len(after_text), len(retained)), retained


def python_product_metrics(retained: dict[int, dict]) -> dict[int, tuple[int, float | None, int]]:
    by_product: dict[int, list[int]] = {}
    for r in retained.values():
        by_product.setdefault(r["product"]["id"], []).append(r["rating"])
    return {pid: (len(v), sum(v) / len(v), sum(x <= 2 for x in v)) for pid, v in by_product.items()}


def sql_review_counts(sb: Sandbox) -> tuple[int, int, int, int]:
    valid_text = "nullif(trim(text), '') is not null"
    return tuple(sb.one(f"select {expr} from raw.reviews{where}") for expr, where in (
        ("count(*)", ""),
        ("count(*)", " where rating between 1 and 5"),
        ("count(*)", f" where rating between 1 and 5 and {valid_text}"),
        ("count(distinct review_id)", f" where rating between 1 and 5 and {valid_text}"),
    ))


def mart_rows(sb: Sandbox) -> list[dict]:
    cols = ["product_id", "product_name", "category", "review_count", "avg_rating",
            "negative_reviews", "paid_orders", "revenue"]
    return [dict(zip(cols, row)) for row in sb.q(MART_SQL)]


def write_json(path: Path, data) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")


def fresh_load_and_rerun(sb: Sandbox) -> Experiment:
    exp = Experiment(
        "etl", "etl_load_clean", "טעינה וניקוי",
        input_desc="נתוני הקורס המקוריים (etl/data/raw: customers, orders, products, reviews.json) בעותק זמני של etl/",
        settings={"dlt": "02_dlt_pipeline.py --offline + 04_reviews_pipeline.py", "dbt": "dbt build",
                  "orders": "merge, primary_key=order_id, cursor=updated_at", "reviews": "replace",
                  "warehouse": "עותק זמני - etl/warehouse.duckdb לא נפתח"})

    # (a) fresh load -> counts per layer vs the reference values
    code, first_written = sb.dlt_orders()
    written = first_written
    exp.check("dlt 02_dlt_pipeline.py exit 0", code == 0)
    exp.check("dlt 04_reviews_pipeline.py exit 0", sb.dlt_reviews() == 0)
    p = sb.dbt()
    exp.check("dbt build exit 0 (כל הבדיקות עוברות; אזהרת relationships של לקוחות יתומים מותרת)", p.returncode == 0)
    exp.result("dlt orders rows written (fresh)", written)
    exp.result("dbt build summary (fresh)", dbt_summary(p))

    counts = sb.counts()
    paid_n, paid_rev = sb.paid()
    exp.table("ספירות לפי שכבה מול ערכי הייחוס", [
        {"שכבה": "raw.orders", "ערך ייחוס": REF["raw_orders"], "בפועל": counts["raw.orders"]},
        {"שכבה": "staging.stg_orders", "ערך ייחוס": REF["stg_orders"], "בפועל": counts["staging.stg_orders"]},
        {"שכבה": "marts.fct_orders", "ערך ייחוס": REF["fct_orders"], "בפועל": counts["marts.fct_orders"]},
        {"שכבה": "הזמנות paid", "ערך ייחוס": REF["paid_orders"], "בפועל": paid_n},
        {"שכבה": "הכנסה paid (ש״ח)", "ערך ייחוס": REF["paid_revenue"], "בפועל": paid_rev},
        {"שכבה": "מוצרים ב-mart", "ערך ייחוס": REF["products"], "בפועל": counts["marts.mart_product_reviews"]},
    ])
    exp.check("raw.orders = 600", counts["raw.orders"] == REF["raw_orders"])
    exp.check("dlt כתב 600 הזמנות בטעינה הראשונה", written == REF["raw_orders"])
    exp.check("stg_orders = 600", counts["staging.stg_orders"] == REF["stg_orders"])
    exp.check("fct_orders = 549", counts["marts.fct_orders"] == REF["fct_orders"])
    exp.check("402 הזמנות paid", paid_n == REF["paid_orders"])
    exp.check("הכנסה paid = 97,210.10 ש״ח", paid_rev == REF["paid_revenue"])
    exp.check("raw.customers = 128 ו-raw.products = 8 (replace)", (counts["raw.customers"], counts["raw.products"]) == (128, 8))

    # review counts after each rule: SQL on raw vs plain Python on reviews.json
    reviews = json.loads(sb.reviews_json.read_text(encoding="utf-8"))
    py_counts, retained = python_review_rules(reviews)
    sql_counts = sql_review_counts(sb)
    stg_ids = {r[0] for r in sb.q("select review_id from staging.stg_reviews")}
    labels = ["במקור", "אחרי דירוג 1..5", "אחרי טקסט לא ריק", "אחרי כפילויות"]
    exp.table("ספירת ביקורות אחרי כל כלל", [
        {"שלב": l, "ערך ייחוס": ref, "SQL על raw": s, "Python על reviews.json": py}
        for l, ref, s, py in zip(labels, REF["reviews"], sql_counts, py_counts)])
    exp.check("ספירות SQL = 310/304/298/289", sql_counts == REF["reviews"])
    exp.check("ספירות Python עצמאי = ספירות SQL", py_counts == sql_counts)
    exp.check("stg_reviews = 289 שורות", counts["staging.stg_reviews"] == REF["reviews"][3])
    exp.check("מזהי הביקורות שנשארו ב-stg_reviews = הקבוצה שחושבה ב-Python", stg_ids == set(retained))
    exp.result("review_ids retained", len(stg_ids))
    exp.result("review_ids removed", sorted({r["review_id"] for r in reviews} - stg_ids))

    # the dbt mart vs the independent Python metrics
    rows = mart_rows(sb)
    exp.table("מדדי מוצר (marts.mart_product_reviews)", rows)
    exp.check("8 מוצרים עם product_id ייחודי", len(rows) == 8 and len({r["product_id"] for r in rows}) == 8)
    py_metrics = python_product_metrics(retained)
    exp.check("review_count, avg_rating ו-negative_reviews שווים לחישוב Python עצמאי", all(
        py_metrics[r["product_id"]][0] == r["review_count"]
        and abs(py_metrics[r["product_id"]][1] - float(r["avg_rating"])) < 0.0051
        and py_metrics[r["product_id"]][2] == r["negative_reviews"] for r in rows))

    # (d) revenue is not duplicated; the naive join inflates it
    mart_rev = sb.one("select sum(revenue) from marts.mart_product_reviews")
    mart_paid = sb.one("select sum(paid_orders) from marts.mart_product_reviews")
    exp.result("sum(mart revenue)", str(mart_rev))
    exp.result("sum(fct_orders paid amount)", str(paid_rev))
    exp.check("sum(mart revenue) = sum(fct_orders paid amount)", mart_rev == paid_rev)
    exp.check("sum(mart paid_orders) = מספר הזמנות paid ב-fct_orders", mart_paid == paid_n)
    naive_rows, naive_rev = sb.q("select count(*), sum(o.amount) from marts.fct_orders o "
                                 "join staging.stg_reviews r on r.product_id = o.product_id where o.status = 'paid'")[0]
    expected_naive = sb.one("select sum(revenue * review_count) from marts.mart_product_reviews")
    by_order_rows, by_order_rev = sb.q("select count(*), sum(o.amount) from marts.fct_orders o "
                                       "join staging.stg_reviews r on r.order_id = o.order_id where o.status = 'paid'")[0]
    exp.table("חיבור ישיר של הזמנות לביקורות (שגוי) מול החישוב הנכון", [
        {"חישוב": "נכון: סיכום נפרד לפי מוצר ואז join (ה-mart)", "שורות": mart_paid, "הכנסה (ש״ח)": mart_rev},
        {"חישוב": "שגוי: fct_orders paid join stg_reviews לפי product_id", "שורות": naive_rows, "הכנסה (ש״ח)": naive_rev},
        {"חישוב": "שגוי: fct_orders paid join stg_reviews לפי order_id", "שורות": by_order_rows, "הכנסה (ש״ח)": by_order_rev},
    ])
    exp.check("join ישיר לפי מוצר מנפח את ההכנסה", naive_rev > mart_rev)
    exp.check("ההכנסה המנופחת = סכום (הכנסת מוצר x מספר ביקורות המוצר)", naive_rev == expected_naive)
    exp.check("join ישיר לפי order_id מאבד הזמנות ללא ביקורת (פחות מ-402)", by_order_rows < paid_n)

    # the dbt singular tests catch the naive mart (run on the temp copy only)
    mart_file = sb.dir / "dbt_project" / "models" / "marts" / "mart_product_reviews.sql"
    good_sql = mart_file.read_text(encoding="utf-8")
    mart_file.write_text(NAIVE_MART, encoding="utf-8")
    tests = ("assert_mart_revenue_matches_fct_orders", "assert_mart_revenue_per_product_matches_fct_orders")
    p = sb.dbt("mart_product_reviews", *tests)
    mart_file.write_text(good_sql, encoding="utf-8")
    exp.check("dbt build נכשל כשה-mart מחבר הזמנות לביקורות ישירות", p.returncode != 0)
    for t in tests:
        exp.check(f"הבדיקה {t} נכשלת על ה-mart השגוי", re.search(rf"FAIL\s+\d+\s+{t}", p.stdout) is not None)
    exp.note("בדיקות דמה: ה-mart השגוי נכתב רק בעותק הזמני ושוחזר מיד; ה-mart האמיתי ב-etl/ לא שונה.")
    exp.check("dbt build אחרי שחזור ה-mart (exit 0)", sb.dbt().returncode == 0)

    # (e) the course exercise checker, steps 1-3
    p = sb.run(["exercises/check_exercise.py", "1", "2", "3"])
    summary = re.search(r"(\d+)/(\d+) בדיקות עברו", p.stdout)
    exp.result("check_exercise 1 2 3", summary.group(0) if summary else f"no summary (exit {p.returncode})")
    exp.check("check_exercise שלבים 1-3 עוברים (exit 0)", p.returncode == 0)

    # (b) rerun the same source twice more: nothing changes
    baseline = {"counts": sb.counts(), "orders": sb.q(ORDERS_CONTENT), "mart": sb.q(MART_SQL),
                "stg_ids": stg_ids}
    rerun_rows = []
    for i in (1, 2):
        code, written = sb.dlt_orders()
        ok = code == 0 and sb.dlt_reviews() == 0 and sb.dbt().returncode == 0
        c = sb.counts()
        rerun_rows.append({"ריצה": f"חוזרת {i}", "dlt orders rows written": written,
                           "raw.orders": c["raw.orders"], "מזהי order_id ייחודיים": c["distinct raw.orders.order_id"],
                           "raw.reviews": c["raw.reviews"], "stg_reviews": c["staging.stg_reviews"],
                           "fct_orders": c["marts.fct_orders"]})
        exp.check(f"ריצה חוזרת {i}: dlt ו-dbt הסתיימו בהצלחה", ok)
        exp.check(f"ריצה חוזרת {i}: dlt כתב 0 הזמנות (הסמן updated_at לא מחזיר שורות שנטענו)", written == 0)
        exp.check(f"ריצה חוזרת {i}: כל הספירות זהות לטעינה הראשונה", c == baseline["counts"])
        exp.check(f"ריצה חוזרת {i}: תוכן raw.orders ו-mart_product_reviews זהה", (
            sb.q(ORDERS_CONTENT) == baseline["orders"] and sb.q(MART_SQL) == baseline["mart"]))
    exp.table("הרצה חוזרת של אותו מקור", [{"ריצה": "ראשונה", "dlt orders rows written": first_written,
                                          "raw.orders": baseline["counts"]["raw.orders"],
                                          "מזהי order_id ייחודיים": baseline["counts"]["distinct raw.orders.order_id"],
                                          "raw.reviews": baseline["counts"]["raw.reviews"],
                                          "stg_reviews": baseline["counts"]["staging.stg_reviews"],
                                          "fct_orders": baseline["counts"]["marts.fct_orders"]}] + rerun_rows)
    exp.check("order_id ייחודי ב-raw.orders אחרי כל הריצות",
              sb.one("select count(*) = count(distinct order_id) from raw.orders"))
    return exp


def modified_input(sb: Sandbox) -> Experiment:
    """Runs on the sandbox AFTER the fresh load and reruns, so the dlt cursor already holds the original max updated_at."""
    exp = Experiment(
        "etl", "etl_modified_input", "ניסוי קלט מותאם: עדכון הזמנה, הזמנה חדשה והסרת ביקורות",
        input_desc="עותק זמני של etl/data/raw לאחר טעינה ראשונה ושתי הרצות חוזרות; הקלט שונה כמתואר בהגדרות",
        settings={"orders.csv": "סכום של הזמנה paid אחת שונה ל-1000.00 עם updated_at חדש + הזמנה חדשה 1601 (מוצר 5, paid, 250.00)",
                  "reviews.json": "שלב 1: הסרת ביקורת תקינה אחת; שלב 2: הסרת כל ביקורות מוצר 8"})
    before = sb.counts()
    paid_n_before, paid_rev_before = sb.paid()
    mart_before = {r["product_id"]: r for r in mart_rows(sb)}

    # --- orders: update one paid order (newer updated_at) and add one new order
    victim = sb.q("select order_id, customer_id, product_id, amount from marts.fct_orders "
                  "where status = 'paid' order by order_id limit 1")[0]
    order_id, customer_id, product_id, old_amount = victim
    with open(sb.orders_csv, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fields, orders = reader.fieldnames, list(reader)
    stamp = "2026-12-01T00:00:00"
    exp.check("הסמן החדש מאוחר מכל updated_at במקור", stamp > max(o["updated_at"] for o in orders))
    new_id = max(int(o["order_id"]) for o in orders) + 1
    changed_amount, new_amount = Decimal("1000.00"), Decimal("250.00")
    for o in orders:
        if int(o["order_id"]) == order_id:
            o["amount"], o["updated_at"] = str(changed_amount), stamp
    orders.append({"order_id": new_id, "customer_id": customer_id, "product_id": 5, "quantity": 2,
                   "amount": str(new_amount), "status": "paid", "order_date": "2026-12-01", "updated_at": stamp})
    with open(sb.orders_csv, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(orders)

    exp.note(f"ציפייה לשלב ההזמנות: הזמנה {order_id} (מוצר {product_id}) מתעדכנת מ-{old_amount} ל-{changed_amount}; "
             f"הזמנה {new_id} חדשה. merge מעדכן בדיוק שורה אחת ומוסיף שורה אחת (dlt כותב 2 שורות), "
             f"raw.orders = 601 ללא order_id כפול, fct_orders = {before['marts.fct_orders'] + 1}, "
             f"הכנסת paid = {paid_rev_before} - {old_amount} + {changed_amount} + {new_amount}.")
    other_orders = [r for r in sb.q(ORDERS_CONTENT) if r[0] != str(order_id)]  # raw order_id is text
    code, written = sb.dlt_orders()
    exp.check("dlt exit 0", code == 0)
    exp.check("dbt build exit 0", sb.dbt().returncode == 0)
    after = sb.counts()
    paid_n, paid_rev = sb.paid()
    row = sb.q(f"select amount, updated_at from raw.orders where order_id = {order_id}")[0]
    exp.result("dlt orders rows written", written)
    exp.result(f"raw.orders order {order_id} (amount, updated_at)", list(row))
    exp.check("dlt כתב בדיוק 2 שורות (עדכון + הוספה)", written == 2)
    exp.check("raw.orders = 601", after["raw.orders"] == 601)
    exp.check("אין order_id כפול", after["distinct raw.orders.order_id"] == 601)
    exp.check(f"הזמנה {order_id} עודכנה בשורה אחת: amount = {changed_amount}",
              sb.one(f"select count(*) from raw.orders where order_id = {order_id} and amount = '{changed_amount}'") == 1)
    exp.check("שאר ההזמנות לא השתנו", [r for r in sb.q(ORDERS_CONTENT) if r[0] not in (str(order_id), str(new_id))] == other_orders)
    exp.check(f"fct_orders = {before['marts.fct_orders'] + 1}", after["marts.fct_orders"] == before["marts.fct_orders"] + 1)
    exp.check(f"הזמנות paid = {paid_n_before + 1}", paid_n == paid_n_before + 1)
    expected_rev = paid_rev_before - Decimal(old_amount) + changed_amount + new_amount
    exp.check(f"הכנסת paid = {expected_rev}", paid_rev == expected_rev)
    mart_after = {r["product_id"]: r for r in mart_rows(sb)}
    delta = {pid: Decimal(0) for pid in mart_after}
    delta[product_id] += changed_amount - Decimal(old_amount)
    delta[5] += new_amount
    exp.check("הכנסה לפי מוצר ב-mart זזה בדיוק בדלתא הצפויה, ו-paid_orders של מוצר 5 עלה ב-1", all(
        mart_after[p]["revenue"] == mart_before[p]["revenue"] + delta[p]
        and mart_after[p]["paid_orders"] == mart_before[p]["paid_orders"] + (p == 5) for p in mart_after))
    exp.check("sum(mart revenue) = sum(fct_orders paid) אחרי השינוי",
              sb.one("select sum(revenue) from marts.mart_product_reviews") == paid_rev)

    # --- reviews step 1: remove one valid review (replace -> 309)
    reviews = json.loads(sb.reviews_json.read_text(encoding="utf-8"))
    ids = [r["review_id"] for r in reviews]
    _, retained = python_review_rules(reviews)
    removed = next(r for r in reviews if r["review_id"] in retained and ids.count(r["review_id"]) == 1
                   and r["product"]["id"] != 8)
    reviews = [r for r in reviews if r is not removed]
    write_json(sb.reviews_json, reviews)
    exp.note(f"ציפייה לשלב הביקורות הראשון: הסרת ביקורת {removed['review_id']} (מוצר {removed['product']['id']}, "
             f"דירוג {removed['rating']}) מהקובץ. replace מחליף את הטבלה: raw.reviews = 309, stg_reviews = 288, "
             f"review_count של המוצר יורד ב-1.")
    exp.check("dlt reviews exit 0", sb.dlt_reviews() == 0)
    exp.check("dbt build exit 0", sb.dbt().returncode == 0)
    py_counts, retained = python_review_rules(reviews)
    pid = removed["product"]["id"]
    exp.result("raw.reviews after removing one review", sb.one(COUNT_QUERIES["raw.reviews"]))
    exp.check("raw.reviews = 309 (replace: הביקורת שהוסרה נעלמה מהיעד)", sb.one(COUNT_QUERIES["raw.reviews"]) == 309)
    exp.check(f"אין עוד שורה של review_id {removed['review_id']} ב-raw.reviews",
              sb.one(f"select count(*) from raw.reviews where review_id = {removed['review_id']}") == 0)
    exp.check("stg_reviews = 288 ומזהים = חישוב Python",
              {r[0] for r in sb.q("select review_id from staging.stg_reviews")} == set(retained) and len(retained) == 288)
    exp.check(f"review_count של מוצר {pid} ירד ב-1",
              {r["product_id"]: r for r in mart_rows(sb)}[pid]["review_count"] == mart_before[pid]["review_count"] - 1)

    # --- reviews step 2: remove every review of product 8 -> 0 reviews, NULL average, still in the mart
    reviews = [r for r in reviews if r["product"]["id"] != 8]
    write_json(sb.reviews_json, reviews)
    exp.note(f"ציפייה לשלב הביקורות השני: הסרת כל הביקורות של מוצר 8. raw.reviews = {len(reviews)}; "
             f"במוצר 8: review_count = 0, avg_rating = NULL, negative_reviews = 0, והמוצר נשאר ב-mart "
             f"(8 שורות) עם אותם paid_orders והכנסה כמו קודם.")
    exp.check("dlt reviews exit 0", sb.dlt_reviews() == 0)
    exp.check("dbt build exit 0", sb.dbt().returncode == 0)
    _, retained = python_review_rules(reviews)
    mart8 = {r["product_id"]: r for r in mart_rows(sb)}
    exp.table("שורת מוצר 8 ב-mart אחרי הסרת כל ביקורותיו", [mart8[8]])
    exp.check(f"raw.reviews = {len(reviews)}", sb.one(COUNT_QUERIES["raw.reviews"]) == len(reviews))
    exp.check("stg_reviews = חישוב Python", {r[0] for r in sb.q("select review_id from staging.stg_reviews")} == set(retained))
    exp.check("מוצר 8: review_count = 0", mart8[8]["review_count"] == 0)
    exp.check("מוצר 8: avg_rating = NULL (לא 0)", mart8[8]["avg_rating"] is None)
    exp.check("מוצר 8: negative_reviews = 0", mart8[8]["negative_reviews"] == 0)
    exp.check("מוצר 8: paid_orders והכנסה ללא שינוי", (mart8[8]["paid_orders"], mart8[8]["revenue"])
              == (mart_after[8]["paid_orders"], mart_after[8]["revenue"]))
    exp.check("ה-mart עדיין מכיל 8 מוצרים ייחודיים", len(mart8) == 8)
    return exp


def main() -> int:
    configure_stdout()
    with tempfile.TemporaryDirectory(prefix="exp_etl_", ignore_cleanup_errors=True) as tmp:
        sb = Sandbox(Path(tmp))
        fresh = fresh_load_and_rerun(sb)
        modified = modified_input(sb)
    for exp in (fresh, modified):
        for desc, ok in exp.checks:
            print(f"  {'PASS' if ok else 'FAIL'} - {desc}")
    passed = [fresh.save(), modified.save()]
    return 0 if all(passed) else 1


if __name__ == "__main__":
    sys.exit(main())
