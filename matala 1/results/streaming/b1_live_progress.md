### B1 - קליטה רציפה שנראית בזמן הריצה

**קלט:** יצרן סינתטי אינסופי של הקורס (זמן אירוע מתקדם 2 שניות לכל מסירה, כולל איחורים וניסיונות חוזרים)

**הגדרות:** `{"seconds": 8, "interval_s": 0.2, "queue_maxsize": 8, "window_seconds": 60, "grace_seconds": 10, "microbatch": "max_batch_size=5, max_wait_s=0.3"}`

**תוצאות:**

| מדד | ערך |
|---|---|
| live: progress lines | 8 |
| live: consumed at each line | [5, 10, 15, 20, 25, 29, 34, 39] |
| live: produced at last line | 39 |
| live: max queue depth printed | 0 |
| live: received (final DB summary) | 39 |
| microbatch: progress lines | 8 |
| microbatch: consumed at each line | [4, 10, 14, 18, 24, 28, 34, 38] |
| microbatch: produced at last line | 38 |
| microbatch: max queue depth printed | 0 |
| microbatch: received (final DB summary) | 38 |

**בדיקות:**

- PASS - live: consumed > 0 in a progress line printed before the run ended (t < 8s)
- PASS - live: consumed grows between progress lines [5, 10]...[39]
- PASS - live: consumed <= produced and queue depth <= queue_maxsize on every line
- PASS - live: final DB received (39) >= last printed consumed (39)
- PASS - live: windows left open on stop (no finalize)
- PASS - microbatch: consumed > 0 in a progress line printed before the run ended (t < 8s)
- PASS - microbatch: consumed grows between progress lines [4, 10]...[38]
- PASS - microbatch: consumed <= produced and queue depth <= queue_maxsize on every line
- PASS - microbatch: final DB received (38) >= last printed consumed (38)
- PASS - microbatch: windows left open on stop (no finalize)

- הלוגים המלאים: results/streaming/live_progress_live.log ו-live_progress_microbatch.log (שורה כל שנייה: produced, consumed, עומק תור, תוצאות מצטברות).
