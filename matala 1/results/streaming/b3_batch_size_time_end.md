### B3 - גודל, זמן וסיום של קבוצות

**קלט:** הזמנות סינתטיות בתוך חלון אחד של 60 שניות (כדי שלא ייסגר חלון עסקי בזמן הריצה), בסדר המקור; מסד חדש לכל תרחיש

**הגדרות:** `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3, "queue_maxsize": 8, "tolerance_s": 0.04}`

**תוצאות:**

| מדד | ערך |
|---|---|
| max_size: batch_sizes / flush_counts | [4, 4, 4] / {'max_size': 3, 'max_wait': 0, 'final_drain': 0} |
| max_wait: batch_sizes / flush_counts | [1, 1, 1, 1] / {'max_size': 0, 'max_wait': 4, 'final_drain': 0} |
| max_wait: collection_wait_s per batch | [0.153021, 0.156187, 0.153707, 0.154234] |
| final_drain: batch_sizes / flush_counts | [3] / {'max_size': 0, 'max_wait': 0, 'final_drain': 1} |
| final_drain: elapsed_s | 0.058863 |
| final_drain: open windows after the run / emitted | 1 / 0 |

**תרחיש max_size (12 אירועים, interval 5ms, max_batch_size=4, max_wait_s=2.0)**

| index | size | flush_reason | collection_wait_s | processing_s | first_offset | last_offset |
|---|---|---|---|---|---|---|
| 1 | 4 | max_size | 0.038786 | 0.003783 | 0 | 3 |
| 2 | 4 | max_size | 0.048409 | 0.00468 | 4 | 7 |
| 3 | 4 | max_size | 0.047199 | 0.008858 | 8 | 11 |

**תרחיש max_wait (4 אירועים, פער הגעה 0.6s, max_batch_size=10, max_wait_s=0.15)**

| index | size | flush_reason | collection_wait_s | processing_s | first_offset | last_offset |
|---|---|---|---|---|---|---|
| 1 | 1 | max_wait | 0.153021 | 0.003049 | 0 | 0 |
| 2 | 1 | max_wait | 0.156187 | 0.001241 | 1 | 1 |
| 3 | 1 | max_wait | 0.153707 | 0.001607 | 2 | 2 |
| 4 | 1 | max_wait | 0.154234 | 0.001474 | 3 | 3 |

**תרחיש final_drain (3 אירועים, max_batch_size=10, max_wait_s=5.0)**

| index | size | flush_reason | collection_wait_s | processing_s | first_offset | last_offset |
|---|---|---|---|---|---|---|
| 1 | 3 | final_drain | 0.055031 | 0.00343 | 0 | 2 |

**בדיקות:**

- PASS - max_size: sum(batch_sizes) 12 == consumed 12 == events 12
- PASS - max_size: checkpoint == 11 (every event committed)
- PASS - max_size: every batch released by the size limit before the timer
- PASS - max_wait: sum(batch_sizes) 4 == consumed 4 == events 4
- PASS - max_wait: checkpoint == 3 (every event committed)
- PASS - max_wait: all flushes are max_wait
- PASS - max_wait: every batch partial (size < max_batch_size)
- PASS - max_wait: collection_wait ~ max_wait_s (>= max_wait_s - tol)
- PASS - max_wait: collection_wait clearly below the arrival gap
- PASS - max_wait: batch flushed before the next event arrived
- PASS - final_drain: sum(batch_sizes) 3 == consumed 3 == events 3
- PASS - final_drain: checkpoint == 2 (every event committed)
- PASS - final_drain: single batch released as final_drain
- PASS - final_drain: partial batch (size < max_batch_size)
- PASS - final_drain: released without waiting for the timer (collection_wait < max_wait_s / 4)
- PASS - final_drain: run ended long before max_wait_s
- PASS - final_drain: no business window closed by final_drain
- PASS - final_drain: finalize_demo then closes it as demo_end_of_input, watermark unchanged
- PASS - stability repeat 1/5: 11 timing invariants hold (waits [0.088, 0.09, 0.092])
- PASS - stability repeat 2/5: 11 timing invariants hold (waits [0.085, 0.091, 0.094])
- PASS - stability repeat 3/5: 11 timing invariants hold (waits [0.093, 0.092, 0.094])
- PASS - stability repeat 4/5: 11 timing invariants hold (waits [0.082, 0.093, 0.091])
- PASS - stability repeat 5/5: 11 timing invariants hold (waits [0.087, 0.092, 0.081])

- הבדיקות מבוססות על שמורים (invariants) עם סבולת של 40ms ולא על גדלי קבוצה מדויקים בתרחיש הזמן; ב-max_wait הפער בין הגעות גדול פי 4 מ-max_wait_s, ובדיקת 'נשלח לפני האירוע הבא' משתמשת בזמני ההגעה שנמדדו בפועל.
