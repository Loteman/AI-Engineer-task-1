### טעינה וניקוי

**קלט:** נתוני הקורס המקוריים (etl/data/raw: customers, orders, products, reviews.json) בעותק זמני של etl/

**הגדרות:** `{"dlt": "02_dlt_pipeline.py --offline + 04_reviews_pipeline.py", "dbt": "dbt build", "orders": "merge, primary_key=order_id, cursor=updated_at", "reviews": "replace", "warehouse": "עותק זמני - etl/warehouse.duckdb לא נפתח"}`

**תוצאות:**

| מדד | ערך |
|---|---|
| dlt orders rows written (fresh) | 600 |
| dbt build summary (fresh) | Done. PASS=34 WARN=1 ERROR=0 SKIP=0 |
| review_ids retained | 289 |
| review_ids removed | [8, 26, 87, 134, 135, 206, 220, 223, 233, 254, 270] |
| sum(mart revenue) | 97210.10 |
| sum(fct_orders paid amount) | 97210.10 |
| check_exercise 1 2 3 | 14/14 בדיקות עברו |

**ספירות לפי שכבה מול ערכי הייחוס**

| שכבה | ערך ייחוס | בפועל |
|---|---|---|
| raw.orders | 600 | 600 |
| staging.stg_orders | 600 | 600 |
| marts.fct_orders | 549 | 549 |
| הזמנות paid | 402 | 402 |
| הכנסה paid (ש״ח) | 97210.10 | 97210.10 |
| מוצרים ב-mart | 8 | 8 |

**ספירת ביקורות אחרי כל כלל**

| שלב | ערך ייחוס | SQL על raw | Python על reviews.json |
|---|---|---|---|
| במקור | 310 | 310 | 310 |
| אחרי דירוג 1..5 | 304 | 304 | 304 |
| אחרי טקסט לא ריק | 298 | 298 | 298 |
| אחרי כפילויות | 289 | 289 | 289 |

**מדדי מוצר (marts.mart_product_reviews)**

| product_id | product_name | category | review_count | avg_rating | negative_reviews | paid_orders | revenue |
|---|---|---|---|---|---|---|---|
| 1 | אוזניות אלחוטיות | אלקטרוניקה | 29 | 3.69 | 6 | 44 | 19544.00 |
| 2 | מקלדת מכנית | אלקטרוניקה | 36 | 3.78 | 6 | 51 | 26622.00 |
| 3 | בקבוק מים תרמי | בית | 39 | 3.95 | 7 | 42 | 5214.20 |
| 4 | תיק גב למחשב | אביזרים | 33 | 3.7 | 7 | 54 | 16717.00 |
| 5 | מטען מהיר USB-C | אלקטרוניקה | 42 | 3.52 | 8 | 56 | 8925.00 |
| 6 | ספל קרמיקה | בית | 41 | 3.71 | 9 | 56 | 3542.90 |
| 7 | עכבר ארגונומי | אלקטרוניקה | 32 | 3.81 | 6 | 47 | 12338.00 |
| 8 | מעמד לטלפון | אביזרים | 37 | 3.38 | 7 | 52 | 4307.00 |

**חיבור ישיר של הזמנות לביקורות (שגוי) מול החישוב הנכון**

| חישוב | שורות | הכנסה (ש״ח) |
|---|---|---|
| נכון: סיכום נפרד לפי מוצר ואז join (ה-mart) | 402 | 97210.10 |
| שגוי: fct_orders paid join stg_reviews לפי product_id | 14608 | 3354466.70 |
| שגוי: fct_orders paid join stg_reviews לפי order_id | 205 | 51617.10 |

**הרצה חוזרת של אותו מקור**

| ריצה | dlt orders rows written | raw.orders | מזהי order_id ייחודיים | raw.reviews | stg_reviews | fct_orders |
|---|---|---|---|---|---|---|
| ראשונה | 600 | 600 | 600 | 310 | 289 | 549 |
| חוזרת 1 | 0 | 600 | 600 | 310 | 289 | 549 |
| חוזרת 2 | 0 | 600 | 600 | 310 | 289 | 549 |

**בדיקות:**

- PASS - dlt 02_dlt_pipeline.py exit 0
- PASS - dlt 04_reviews_pipeline.py exit 0
- PASS - dbt build exit 0 (כל הבדיקות עוברות; אזהרת relationships של לקוחות יתומים מותרת)
- PASS - raw.orders = 600
- PASS - dlt כתב 600 הזמנות בטעינה הראשונה
- PASS - stg_orders = 600
- PASS - fct_orders = 549
- PASS - 402 הזמנות paid
- PASS - הכנסה paid = 97,210.10 ש״ח
- PASS - raw.customers = 128 ו-raw.products = 8 (replace)
- PASS - ספירות SQL = 310/304/298/289
- PASS - ספירות Python עצמאי = ספירות SQL
- PASS - stg_reviews = 289 שורות
- PASS - מזהי הביקורות שנשארו ב-stg_reviews = הקבוצה שחושבה ב-Python
- PASS - 8 מוצרים עם product_id ייחודי
- PASS - review_count, avg_rating ו-negative_reviews שווים לחישוב Python עצמאי
- PASS - sum(mart revenue) = sum(fct_orders paid amount)
- PASS - sum(mart paid_orders) = מספר הזמנות paid ב-fct_orders
- PASS - join ישיר לפי מוצר מנפח את ההכנסה
- PASS - ההכנסה המנופחת = סכום (הכנסת מוצר x מספר ביקורות המוצר)
- PASS - join ישיר לפי order_id מאבד הזמנות ללא ביקורת (פחות מ-402)
- PASS - dbt build נכשל כשה-mart מחבר הזמנות לביקורות ישירות
- PASS - הבדיקה assert_mart_revenue_matches_fct_orders נכשלת על ה-mart השגוי
- PASS - הבדיקה assert_mart_revenue_per_product_matches_fct_orders נכשלת על ה-mart השגוי
- PASS - dbt build אחרי שחזור ה-mart (exit 0)
- PASS - check_exercise שלבים 1-3 עוברים (exit 0)
- PASS - ריצה חוזרת 1: dlt ו-dbt הסתיימו בהצלחה
- PASS - ריצה חוזרת 1: dlt כתב 0 הזמנות (הסמן updated_at לא מחזיר שורות שנטענו)
- PASS - ריצה חוזרת 1: כל הספירות זהות לטעינה הראשונה
- PASS - ריצה חוזרת 1: תוכן raw.orders ו-mart_product_reviews זהה
- PASS - ריצה חוזרת 2: dlt ו-dbt הסתיימו בהצלחה
- PASS - ריצה חוזרת 2: dlt כתב 0 הזמנות (הסמן updated_at לא מחזיר שורות שנטענו)
- PASS - ריצה חוזרת 2: כל הספירות זהות לטעינה הראשונה
- PASS - ריצה חוזרת 2: תוכן raw.orders ו-mart_product_reviews זהה
- PASS - order_id ייחודי ב-raw.orders אחרי כל הריצות

- בדיקות דמה: ה-mart השגוי נכתב רק בעותק הזמני ושוחזר מיד; ה-mart האמיתי ב-etl/ לא שונה.
