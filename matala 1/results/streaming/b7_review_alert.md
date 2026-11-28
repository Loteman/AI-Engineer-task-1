### B7 - התראת ביקורות שליליות

**קלט:** generate_review_fixture() (5 ביקורות ייחודיות וניסיון חוזר אחד; מוצר 5: דירוגים 1,2,1,1 בחלון הראשון) + מסירה מותאמת נוספת (review-extra, מוצר 5, דירוג 2, שנייה 20) ו-teaching_fixture()

**הגדרות:** `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}`

**מונה השלילות והתראות אחרי כל מסירה**

| offset | event_id | rating | status | product5_negative_in_window0 | alerts |
|---|---|---|---|---|---|
| 0 | review-1 | 1 | accepted | 1 | 0 |
| 1 | review-2 | 2 | accepted | 2 | 0 |
| 2 | review-1 | 1 | duplicate | 2 | 0 |
| 3 | review-3 | 1 | accepted | 3 | 1 |
| 4 | review-4 | 1 | accepted | 4 | 1 |
| 5 | review-5 | 5 | accepted | 4 | 1 |
| 6 | review-extra | 2 | accepted | 5 | 1 |

**review_alerts**

| product_id | window_start | negative_reviews | trigger_event_id | emitted_at_watermark |
|---|---|---|---|---|
| 5 | 2026-11-01T10:00:00.000+00:00 | 3 | review-3 | 2026-11-01T10:00:15.000+00:00 |

**review_windows (after finalize_demo)**

| window_start | product_id | reviews | negative_reviews | closure_reason |
|---|---|---|---|---|
| 2026-11-01T10:00:00.000+00:00 | 5 | 5 | 5 | demo_end_of_input |
| 2026-11-01T10:01:00.000+00:00 | 3 | 1 | 0 | demo_end_of_input |

**בדיקות:**

- PASS - alerts stay 0 while the window holds 1 and 2 negative reviews
- PASS - third negative review (review-3) creates exactly one alert (counter 3)
- PASS - fourth negative review (review-4): counter 4, still one alert
- PASS - extra custom negative review in the same window: counter 5, still one alert
- PASS - the producer retry of review-1 (offset 2) is a duplicate and does not raise the counter
- PASS - exactly one alert row: product 5, window 10:00, trigger review-3, count at trigger 3
- PASS - window counter ends at 5 reviews / 5 negative (alert row keeps the count at trigger time)
- PASS - product 3 (one 5-star review in the next window) has no alert
- PASS - teaching_fixture(): one alert for product 5 (4 negative reviews in window 10:00, review-3 triggered it)
