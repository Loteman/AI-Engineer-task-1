### B5 - מדיניות Grace

**קלט:** generate_order_fixture(300, seed=7): 317 מסירות (300 הזמנות ייחודיות, 17 כפילויות), אותו סדר בכל הריצות, מסד חדש לכל Grace

**הגדרות:** `{"window_seconds": 60, "out_of_order_seconds": 0, "alert_threshold": 3, "grace_seconds": [0, 10, 120], "finalize": "finalize_demo בסוף הקלט"}`

**תוצאות:**

| מדד | ערך |
|---|---|
| mean closing delay (s) per grace | {"0": 0.95, "10": 11.43, "120": 120.69} |

**השוואת מדיניות Grace (אותו קלט, מסדים חדשים)**

| grace_s | accepted | late | accepted_revenue_ILS | late_revenue_ILS | accepted+late | total_cents | duplicates | windows_closed_by_watermark | windows_closed_at_end | closing_delay_s min/mean/max |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 279 | 21 | ₪56,916.90 | ₪4,324.80 | 300 | 6124170 | 17 | 9 | 1 | 0.1 / 0.9 / 2.9 |
| 10 | 286 | 14 | ₪57,954.30 | ₪3,287.40 | 300 | 6124170 | 17 | 9 | 1 | 10.3 / 11.4 / 14.2 |
| 120 | 300 | 0 | ₪61,241.70 | ₪0.00 | 300 | 6124170 | 17 | 7 | 3 | 120.1 / 120.7 / 122.2 |

**בדיקות:**

- PASS - grace 0: accepted/late == README reference 279/21
- PASS - grace 0: accepted revenue == README reference ₪56,916.90
- PASS - grace 0: accepted + late == 300 and total cents == 6124170 (= batch_truth)
- PASS - grace 0: every watermark-closed window was emitted at watermark >= window_end + grace (min delay 0.1s)
- PASS - grace 10: accepted/late == README reference 286/14
- PASS - grace 10: accepted revenue == README reference ₪57,954.30
- PASS - grace 10: accepted + late == 300 and total cents == 6124170 (= batch_truth)
- PASS - grace 10: every watermark-closed window was emitted at watermark >= window_end + grace (min delay 10.3s)
- PASS - grace 120: accepted/late == README reference 300/0
- PASS - grace 120: accepted revenue == README reference ₪61,241.70
- PASS - grace 120: accepted + late == 300 and total cents == 6124170 (= batch_truth)
- PASS - grace 120: every watermark-closed window was emitted at watermark >= window_end + grace (min delay 120.1s)
- PASS - more grace -> fewer late events (21 > 14 > 0)
- PASS - more grace -> later closing (mean emission delay increases with grace)

- הסבר: חלון נסגר רק כש-watermark >= סוף החלון + Grace. Grace גדול יותר משאיר את החלון פתוח זמן אירוע ארוך יותר, ולכן הזמנה שהגיעה באיחור (עד Grace שניות אחרי סוף החלון) עדיין נספרת בחלון שלה ולא נשמרת ב-late_events - פחות איחורים ודיוק גבוה יותר. המחיר: התוצאה של כל חלון מתפרסמת מאוחר יותר (כמעט בדיוק Grace שניות אחרי סוף החלון), כלומר השהיה גדולה יותר עד שהמספר הסופי זמין. Grace קטן מפרסם מהר אך מעביר הזמנות מאוחרות ל-late_events. זה איזון בין שלמות לבין השהיה; כאן Grace 120 תופס את כל ההזמנות (מקסימום האיחור ב-fixture הוא עד 90 שניות בהגעה).
- זמן הסגירה נמדד בזמן אירוע (emitted_at_watermark - window_end) לחלונות שנסגרו בפועל על ידי ה-watermark; חלונות שנותרו פתוחים בסוף הקלט נסגרו ב-finalize_demo ואינם נספרים.
