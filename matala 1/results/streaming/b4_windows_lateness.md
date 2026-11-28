### B4 - חלונות, איחור, dead letters ודוח התאמה

**קלט:** teaching_fixture() (17 מסירות) לחישוב ידני ודוח התאמה; שני קלטים קטנים מותאמים (3 הזמנות לכל אחד) למקרי גבול, מסד חדש לכל בדיקה

**הגדרות:** `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}`

**תוצאות:**

| מדד | ערך |
|---|---|
| accepted / late / total cents | 12200 / 1300 / 13500 |
| accepted / late / total ILS | ₪122.00 / ₪13.00 / ₪135.00 |
| boundary a: open windows {start s: (orders, cents)} | {"0.0": [1, 1000], "60.0": [1, 1000]} |

**חלונות הכנסה: חישוב ידני מול המנוע**

| window | hand | engine | equal |
|---|---|---|---|
| 10:00:00 | 2 orders, 2500 cents, watermark@wm+75s | 2 orders, 2500 cents, watermark@wm+75.0s | True |
| 10:01:00 | 2 orders, 5000 cents, watermark@wm+135s | 2 orders, 5000 cents, watermark@wm+135.0s | True |
| 10:02:00 | 2 orders, 3500 cents, watermark@wm+195s | 2 orders, 3500 cents, watermark@wm+195.0s | True |
| 10:03:00 | 1 orders, 1200 cents, demo_end_of_input@wm+195s | 1 orders, 1200 cents, demo_end_of_input@wm+195.0s | True |

**late_events**

| event_id | source_offset | window_start | watermark_at_arrival | amount_cents | reason |
|---|---|---|---|---|---|
| order-late | 9 | 2026-11-01T10:00:00.000+00:00 | 2026-11-01T10:01:15.000+00:00 | 500 | watermark >= window_end + grace |
| order-boundary | 15 | 2026-11-01T10:01:00.000+00:00 | 2026-11-01T10:02:15.000+00:00 | 800 | watermark >= window_end + grace |

**dead_letters**

| source_offset | reason | payload |
|---|---|---|
| 11 | amount_cents must be an integer >= 0 | {"amount_cents": 19.9, "event_id": "bad-money", "event_time": "2026-11-01T10:02:10+00:00", "kind": "order", "product_id": 5} |

**דוח התאמה (בתוך נתוני הזרם)**

| item | orders | cents | ILS |
|---|---|---|---|
| accepted (stream, windows) | 7 | 12200 | ₪122.00 |
| late_events (stream, side output) | 2 | 1300 | ₪13.00 |
| accepted + late | 9 | 13500 | ₪135.00 |
| batch_truth (valid unique events, same input) | 9 | 13500 | ₪135.00 |

**גבול סגירה: watermark == end+grace (70.000 s)**

| watermark_s | window 0 closed | closed_windows returned | probe order at 30 s | emitted_at_watermark_s |
|---|---|---|---|---|
| 70.0 | True | 1 | late | 70.0 |

**גבול סגירה: 1 ms earlier (69.999 s)**

| watermark_s | window 0 closed | closed_windows returned | probe order at 30 s | emitted_at_watermark_s |
|---|---|---|---|---|
| 69.999 | False | 0 | accepted | None |

**בדיקות:**

- PASS - revenue windows: engine rows == hand computation (4 windows, orders, cents, reason, emission watermark)
- PASS - review windows: engine rows == hand computation
- PASS - window 3 stayed open until finalize_demo (1 open order window before it)
- PASS - late_events: rows == hand computation (order-late @offset 9, order-boundary @offset 15)
- PASS - dead_letters: exactly one row, offset 11, reason mentions amount_cents, payload keeps the input
- PASS - checkpoint advanced past the invalid event: offset 11 -> status invalid, checkpoint 11; offset 12 processed next
- PASS - accepted == 12200 cents (122.00 ILS), 7 orders
- PASS - late == 1300 cents (13.00 ILS), 2 orders
- PASS - accepted + late == batch_truth: 13500 cents (135.00 ILS), 9 orders
- PASS - duplicates == 2 (offsets 5 and 14), invalid == 1
- PASS - event at 59.999 s -> window [0,60); event exactly at 60.000 s -> window [60,120) (start inclusive, end exclusive)
- PASS - watermark == window_end + grace (70.000 s) closes window 0; a later order for that window is late
- PASS - watermark 1 ms earlier (69.999 s) does NOT close window 0; a later order for that window is accepted

- דוח ההתאמה הוא שוויון בתוך נתוני הזרם בלבד (מתקבל + מאוחר = חישוב מלא של אותן הזמנות תקינות וייחודיות). אין כאן חיבור להכנסות ההיסטוריות של ה-Batch, שהן הזמנות paid בשקלים ממקור אחר.
