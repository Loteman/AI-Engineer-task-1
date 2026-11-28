### ניסוי קלט מותאם: עדכון הזמנה, הזמנה חדשה והסרת ביקורות

**קלט:** עותק זמני של etl/data/raw לאחר טעינה ראשונה ושתי הרצות חוזרות; הקלט שונה כמתואר בהגדרות

**הגדרות:** `{"orders.csv": "סכום של הזמנה paid אחת שונה ל-1000.00 עם updated_at חדש + הזמנה חדשה 1601 (מוצר 5, paid, 250.00)", "reviews.json": "שלב 1: הסרת ביקורת תקינה אחת; שלב 2: הסרת כל ביקורות מוצר 8"}`

**תוצאות:**

| מדד | ערך |
|---|---|
| dlt orders rows written | 2 |
| raw.orders order 1003 (amount, updated_at) | ["1000.00", "2026-12-01T00:00:00"] |
| raw.reviews after removing one review | 309 |

**שורת מוצר 8 ב-mart אחרי הסרת כל ביקורותיו**

| product_id | product_name | category | review_count | avg_rating | negative_reviews | paid_orders | revenue |
|---|---|---|---|---|---|---|---|
| 8 | מעמד לטלפון | אביזרים | 0 | None | 0 | 52 | 5248.00 |

**בדיקות:**

- PASS - הסמן החדש מאוחר מכל updated_at במקור
- PASS - dlt exit 0
- PASS - dbt build exit 0
- PASS - dlt כתב בדיוק 2 שורות (עדכון + הוספה)
- PASS - raw.orders = 601
- PASS - אין order_id כפול
- PASS - הזמנה 1003 עודכנה בשורה אחת: amount = 1000.00
- PASS - שאר ההזמנות לא השתנו
- PASS - fct_orders = 550
- PASS - הזמנות paid = 403
- PASS - הכנסת paid = 98401.10
- PASS - הכנסה לפי מוצר ב-mart זזה בדיוק בדלתא הצפויה, ו-paid_orders של מוצר 5 עלה ב-1
- PASS - sum(mart revenue) = sum(fct_orders paid) אחרי השינוי
- PASS - dlt reviews exit 0
- PASS - dbt build exit 0
- PASS - raw.reviews = 309 (replace: הביקורת שהוסרה נעלמה מהיעד)
- PASS - אין עוד שורה של review_id 1 ב-raw.reviews
- PASS - stg_reviews = 288 ומזהים = חישוב Python
- PASS - review_count של מוצר 7 ירד ב-1
- PASS - dlt reviews exit 0
- PASS - dbt build exit 0
- PASS - raw.reviews = 266
- PASS - stg_reviews = חישוב Python
- PASS - מוצר 8: review_count = 0
- PASS - מוצר 8: avg_rating = NULL (לא 0)
- PASS - מוצר 8: negative_reviews = 0
- PASS - מוצר 8: paid_orders והכנסה ללא שינוי
- PASS - ה-mart עדיין מכיל 8 מוצרים ייחודיים

- ציפייה לשלב ההזמנות: הזמנה 1003 (מוצר 8) מתעדכנת מ-59.00 ל-1000.00; הזמנה 1601 חדשה. merge מעדכן בדיוק שורה אחת ומוסיף שורה אחת (dlt כותב 2 שורות), raw.orders = 601 ללא order_id כפול, fct_orders = 550, הכנסת paid = 97210.10 - 59.00 + 1000.00 + 250.00.
- ציפייה לשלב הביקורות הראשון: הסרת ביקורת 1 (מוצר 7, דירוג 4) מהקובץ. replace מחליף את הטבלה: raw.reviews = 309, stg_reviews = 288, review_count של המוצר יורד ב-1.
- ציפייה לשלב הביקורות השני: הסרת כל הביקורות של מוצר 8. raw.reviews = 266; במוצר 8: review_count = 0, avg_rating = NULL, negative_reviews = 0, והמוצר נשאר ב-mart (8 שורות) עם אותם paid_orders והכנסה כמו קודם.
