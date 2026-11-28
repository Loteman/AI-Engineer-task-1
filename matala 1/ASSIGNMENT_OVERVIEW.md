# 🛒 Assignment 1 — ShopIL Business Assistant

> AI Systems · Dr. Paul Abrahami · **100 points** · source: `מטלה מספר 1.docx`

**Goal:** a chat assistant that explains the state of a store using **batch history** (dlt → dbt → DuckDB) **and** a **live event stream** (asyncio queue → StreamEngine → SQLite). An **Actor** drafts the answer, a **Critic** checks it, and the user only sees approved answers.

---

## 🏁 Final product

```
 ShopIL files (CSV/JSON)                    Order + review events (endless)
        │                                              │
        ▼                                              ▼
 ┌───────────────────┐                    ┌─────────────────────────────┐
 │ dlt → DuckDB raw  │                    │ bounded asyncio.Queue       │
 │ dbt → staging     │                    │ StreamEngine + SQLite       │
 │       → marts     │                    │ (windows, watermark, grace, │
 └─────────┬─────────┘                    │  late_events, dead_letters) │
           │                              └──────────────┬──────────────┘
           └──────────────┬──────────────────────────────┘
                          ▼
              ┌───────────────────────────┐
              │  📦 EVIDENCE PACKAGE      │  one frozen snapshot per question:
              │  source · time · units    │  rows, tables, ids, checkpoint,
              │  + snapshot id            │  watermark, window state
              └────────┬──────────┬───────┘
                       ▼          ▼
                  ┌────────┐  feedback  ┌────────┐   approved   ┌──────────┐
                  │ ACTOR  │◄───────────│ CRITIC │─────────────►│  Gradio  │
                  │(Hebrew)│───────────►│Pydantic│              │   chat   │
                  └────────┘   draft    └────────┘              └──────────┘
                              max 3 attempts, then "no approved answer"
```

**Key rules to remember**
- 💶 Batch revenue = **paid** orders, **ILS (₪)** · Stream revenue = **agorot**, no payment status → **show separately, never add**
- 🔒 Actor, Critic and every retry get the **same** evidence JSON, even if new events arrive meanwhile
- 🧾 Rejected drafts go to a **separate audit log**, not the chat history
- 🔁 Streaming must **keep running** while the chat answers

---

## 📋 Requirements by part

### Part A — Load & prepare data · **25 pts**
| # | Requirement |
|---|---|
| 1 | dlt loads customers, orders, products → DuckDB `raw`; check dbt `staging` + `marts` |
| 2 | Explain orders = **merge** (key + `updated_at`) vs reviews = **replace**; re-run and **prove no duplicates** |
| 3 | Complete reviews resource: **310 rows** in `raw.reviews`, plus `product__id` and `reviews__tags` |
| 4 | `stg_reviews`: drop rating ∉ 1–5, drop blank text, keep earliest valid per duplicate `review_id`; show count after each rule |
| 5 | `mart_product_reviews`: reviews & paid orders summed **separately** per product, then joined (no fan-out) |

**Reference values:** 600 orders raw · 549 valid in `fct_orders` · 402 paid = **97,210.10 ₪** · reviews **310 → 304 → 298 → 289** · **8** products (unique id)

### Part B — Streaming ingestion · **30 pts**
| Item | Requirement |
|---|---|
| Setup | endless producer + bounded `asyncio.Queue` + SQLite state; show produced/consumed live |
| Contract | `event_id, kind, event_time (with tz), product_id`; order: `amount_cents` (int); review: `rating, text` |
| Bad events | invalid → `dead_letters` (input, position, reason) · valid but after window closed → `late_events` |
| Record mode | `run_live` — one record at a time, in source order |
| Micro-batch | `run_microbatch` — release on `max_batch_size` **or** `max_wait_s`; partial batch released by timeout; `final_drain` at the end |
| Windows | 60 s fixed, out-of-order 0 s, grace 10 s · `watermark = max(prev, max_seen − out_of_order)` · close when `watermark ≥ window_end + grace` |
| Don't | sort input by event time · let wall clock or batch timer move the watermark |

### Part C — Chat with Actor + Critic · **25 pts**
- **Gradio** chat + Python retrieval layer with **predefined SQL queries** (numbers computed in SQL/code, never by the LLM)
- **Evidence package:** question, rows, table names, product/review ids, units, time ranges (+ checkpoint, watermark, window state for stream)
- **Actor:** Hebrew answer, cites source + time range, says when data is missing or a window is still open; fresh data beats old history
- **Critic:** Pydantic `Evaluation(is_acceptable: bool, feedback: str)`; checks numbers, units, sources, time, window state, zero vs missing
- **Loop:** ≤ 3 attempts → approved: show + save · 3 rejections: "no approved answer" · LLM error / bad output: documented error state
- **Log:** snapshot id, every draft, decision, feedback, final status — rejected drafts in a separate audit log
- **Manual check** of 2 approved answers against their queries

### Part D — Experiments & proof · **15 pts**
Each test: input + settings + results table; same input, same order, **fresh DBs**.

| Test | Evidence needed |
|---|---|
| Load & clean | intermediate counts, review ids, product metrics, re-run = no duplication |
| Record vs batch | identical `canonical_results`; produced, consumed, batch_sizes, release reasons |
| Size / time / end | three runs showing `max_size`, `max_wait`, `final_drain`; batch sizes sum = events processed |
| Window & late | manual calc of one window + a boundary case; `late_events`; reconciliation vs batch calc |
| Policy change | two Grace values of {0, 10, 120} on the same input; explain late count + close time |
| Duplicates & replay | same `event_id`, new offset ≠ more revenue; replayed offset changes nothing, even after reopening engine |
| Answer & repair | existing-data Q, follow-up Q, missing-data Q; one wrong draft → rejected → feedback → fixed → re-evaluated |
| Update mid-question | event arrives while answering; one snapshot kept; next question sees the update; stop after 3 rejections |

**Reference (teaching data, 17 deliveries, 60 s, ooo 0, grace 10):** accepted **122.00 ₪** + late **13.00 ₪** = full **135.00 ₪** · product 5 gets **1 alert** at 3 negative reviews; a 4th raises the counter but **no 2nd alert**.
Mock tests must be **clearly marked**; ≥ 1 reject→repair path must use the **real** Actor and Critic.

### Part E — Submission · **5 pts**
Code (mark course-provided vs own) · README (env, ETL, both stream modes, chat, tests, `.env.example` without keys) · test outputs + screenshots · **≤ 3-page report** · architecture diagram (where checkpoint lives, transaction boundary, where the snapshot is created)

---

## 🚦 Status: what exists vs what's left

Legend: ✅ exists (course file, unchanged) · 🟢 written for this project · 🔴 to do · 🟡 exists but not yet run/verified by us

### Part A — 25 pts
| Item | Status |
|---|---|
| dlt pipeline for customers / orders / products (`etl/pipelines/02_dlt_pipeline.py`) | ✅ not yet run (no `warehouse.duckdb`) |
| dbt `stg_customers/orders/products`, `dim_customers`, `fct_orders`, `mart_daily_revenue` + tests | ✅ not yet run |
| Raw data files + `check_exercise.py` | ✅ |
| `04_reviews_pipeline.py` (3 TODOs) | 🔴 |
| `stg_reviews.sql` | 🔴 |
| `mart_product_reviews.sql` | 🔴 |
| `_reviews.yml` dbt tests | 🔴 |
| Run everything, capture counts (600/549/402/310→289/8) | 🔴 |
| Re-run proof + merge-vs-replace explanation | 🔴 |

### Part B — 30 pts
| Item | Status |
|---|---|
| `src/streaming_lab/` engine, live, microbatch, events, reporting | ✅ 🟡 |
| `src/shopil/stream_service.py` (background thread wrapper, status dict) | 🟢 |
| Show live produced/consumed while chat runs | 🔴 (wire into app) |
| Run both modes, collect batch sizes / release reasons | 🔴 |

### Part C — 25 pts
| Item | Status |
|---|---|
| `evidence.py` (frozen snapshot + sha256) | 🔴 |
| `retrieval.py` (predefined SQL queries) | 🔴 |
| `prompts.py` (Hebrew Actor / Critic) | 🔴 |
| `llm.py` (OpenAI client, `.env`) | 🔴 |
| `Evaluation` Pydantic model + `loop.py` (3 attempts) | 🔴 |
| `audit.py` (JSONL draft log) | 🔴 |
| `app.py` (Gradio) | 🔴 |

### Part D — 15 pts
| Item | Status |
|---|---|
| `experiments/_report.py` (PASS/FAIL + md/json writer) | 🟢 |
| 8 experiment scripts | 🔴 |
| `tests/` (unittest) | 🔴 empty |
| `results/` | 🔴 empty |

### Part E — 5 pts
| Item | Status |
|---|---|
| `pyproject.toml`, `.env.example`, `.gitignore`, uv env synced | 🟢 |
| README (currently a one-line placeholder) | 🔴 |
| Report (≤ 3 pages), architecture diagram, screenshots | 🔴 |
| Provenance list (course vs own) | 🔴 |

---

## 📊 Progress

```
Part A  ETL            ██░░░░░░░░  course base only, reviews exercise untouched
Part B  Streaming      ████░░░░░░  engine + service wrapper, no runs yet
Part C  Chat           ░░░░░░░░░░  nothing written
Part D  Experiments    █░░░░░░░░░  report helper only
Part E  Submission     █░░░░░░░░░  config only
```

## 🧭 Suggested order
1. **A** — finish the 4 review files, run dlt + dbt, record counts *(unblocks the chat's batch data)*
2. **C** — evidence → retrieval → Actor/Critic loop → Gradio
3. **B + D** — run both stream modes, then the 8 experiments
4. **E** — README, ≤ 3-page report, diagram, screenshots

> 🟡 Note: statuses come from reading files only; I haven't run any code or tests. Plan details (file ownership, evidence contract) are in `.work/CONTRACTS.md`.
