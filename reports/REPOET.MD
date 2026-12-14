# דוח מימוש וניסויים – מטלה מספר 1 (ShopIL)

## 1. תרשים ארכיטקטורת המימוש

```mermaid
flowchart TB
    subgraph SRC["נתוני מקור"]
        F["קבצי ShopIL: customers, orders, products, reviews.json"]
        GEN["מחולל אירועים חי: הזמנות באגורות וביקורות"]
    end

    subgraph BATCH["מסלול Batch (היסטוריה)"]
        DLT["dlt: טעינה גולמית ל-raw (merge להזמנות, replace לביקורות)"]
        DBT["dbt: ניקוי staging וסיכום marts"]
        DUCK[("DuckDB: warehouse.duckdb")]
        F --> DLT --> DUCK
        DUCK <--> DBT
    end

    subgraph STREAM["מסלול Streaming (זמן אמת)"]
        Q["asyncio.Queue מוגבל"]
        ENG["StreamEngine"]
        subgraph TX["גבול טרנזקציה אטומית ב-SQLite"]
            SQL[("SQLite: stream_meta + checkpoint, seen_events, order_state, realtime_revenue, review_alerts, late_events, dead_letters")]
        end
        GEN --> Q --> ENG --> TX
    end

    subgraph RET["שכבת שליפה וראיות (Python)"]
        EV["src/shopil/evidence.py: שליפת SQL ויצירת Snapshot קבוע לשאלה"]
    end

    DUCK --> EV
    SQL --> EV

    subgraph CHAT["צ'אט ומנגנון בקרה (Gradio + OpenAI)"]
        ACT["יוצר (Actor)"]
        CRI["מעריך (Critic + Pydantic Evaluation)"]
        UI["ממשק Gradio (app.py) + לוג logs/chat_audit.jsonl"]
        EV --> ACT
        EV --> CRI
        ACT -->|"טיוטה"| CRI
        CRI -->|"משוב לתיקון (עד 3 ניסיונות)"| ACT
        CRI -->|"אישור (is_acceptable=True)"| UI
    end
```

---

## 2. מדיניות הטעינה (Batch ETL)
- **הזמנות (`orders`) במצב `merge`:** נטענות ל-`DuckDB` לפי המפתח `order_id` ובסיוע עמודת `updated_at`. בהרצה חוזרת ללא שינוי בקלט, `dlt` אינו כותב שורות חדשות (`orders written in this run: 0`) והטבלה נשארת על 600 שורות. אם הזמנה קיימת תתעדכן במקור, היא תתעדכן בלי ליצור כפילות.
- **ביקורות (`reviews`) במצב `replace`:** נטענות כצילום מצב מלא בכל הרצה (310 שורות גולמיות כולל כפילויות וערכים שגויים, עם נרמול `product__id` וטבלת-בת `raw.reviews__tags`). הניקוי נעשה ב-`dbt` בשכבת `staging` (`stg_reviews`: דירוג 1–5, טקסט לא ריק, והשארת המוקדמת ביותר לכל `review_id`) — תהליך שמצמצם `310 -> 304 -> 298 -> 289` ביקורות נקיות.
- **מניעת ניפוח בהצטרפות (`mart_product_reviews`):** ביקורות והזמנות `paid` סוכמו בנפרד לפי `product_id` ורק אז חוברו ב-`LEFT JOIN` לטבלת המוצרים (8 מוצרים, 549 הזמנות תקינות, 402 ששולמו בסך `97,210.10 ש"ח`).

---

## 3. קבוצה מול חלון, `Watermark`, `Grace` ומיגון כפילויות
- **קבוצת עיבוד (`microbatch`) מול חלון (`window`):**
  קבוצה (`max_batch_size`, `max_wait_s`, `final_drain`) היא מנגנון תפעולי של הצרכן לקצב קריאה מהתור; גם בתוך קבוצה, כל אירוע נשמר בטרנזקציה נפרדת. חלון (`60` שניות) הוא כלל צבירה עסקי לפי `event_time`. בניסוי 2 ו-3 הוכחנו ששני המסלולים (`run_live` ו-`run_microbatch`) מפיקים בדיוק את אותם `canonical_results`, ושהקבוצה משתחררת גם חלקית בפקיעת `max_wait`.
- **תפקידי `Watermark` ו-`Grace`:**
  ה-`Watermark` מתקדם רק מאירועים תקינים וייחודיים (`max_seen_event_time - out_of_order_seconds`) ואינו נסוג. פרמטר `Grace` (`10` שניות) מגדיר מרווח חסד לאחר סוף החלון לפני סגירתו (`watermark >= window_end + grace`). אירוע שמגיע לאחר סגירת החלון נשמר ב-`late_events` בלי לשנות חלון סגור (למשל ב-17 המשלוחים: `122.00 ש"ח` בחלונות + `13.00 ש"ח` מאוחרים = `135.00 ש"ח` חישוב מלא). בניסוי 5 ראינו שככל שמגדילים `Grace` (`0 -> 10 -> 120`), יותר הזמנות מאוחרות נכנסות לחלונות על חשבון עיכוב בסגירתם.
- **הגנה מפני ספירה כפולה:**
  כל אירוע נשמר יחד עם ה-`checkpoint` (ה-`offset`), רשומת `seen_events` (לפי `event_id`), והעדכון לחלונות ולמונים בתוך **טרנזקציה אחת ב-SQLite**. בניסוי 6 הוכחנו שגם הגעה חוזרת של אותו `event_id` ב-`offset` חדש וגם `replay` לאחר פתיחה מחדש אינם משנים את הסכומים או ההתראות.

---

## 4. לולאת השיפור (Actor-Critic) ובדיקה ידנית
- **צילום מצב קבוע ותיקון תשובה:**
  לכל שאלה נוצרת חבילת ראיות עם `snapshot_id` ומועד צילום קבוע (`evidence.py`), המפרידה בין Batch (שקלים, `paid`) לזרם (אגורות). בניסוי 8 הוכחנו שאירוע חדש שנכנס בזמן יצירת תשובה אינו משנה את הראיות של השאלה הנוכחית, אך משתקף מיד בשאלה הבאה. בניסוי 7 הזרקנו טיוטה ראשונה פגומה (סכום שגוי ומעורבב); המעריך (`Critic` עם `Pydantic Evaluation`) דחה אותה והחזיר משוב קונקרטי, והיוצר (`Actor`) תיקן את התשובה ואושר בניסיון השני.
- **שתי תשובות שנבדקו ידנית מול הנתונים:**
  1. **הכנסות Batch וזרם (`gardio1.png`):** התשובה ציינה הכנסות Batch של `97,210.1 ש"ח` בטווח `2026-01-01` עד `2026-09-27`, והפרידה מהזרם (`300.0 ש"ח` בחלונות סגורים ו-`42.5 ש"ח` בחלון פתוח) — תואם במדויק לשאילתות ה-SQL על `DuckDB` ו-`SQLite`.
  2. **שאלה על נתון חסר (`snap-6db9602c`, `gardio2.png`):** לשאלה *"כמה הזמנות הגיעו ממאדים?"* התשובה ציינה שאין נתונים כאלה ב-Batch או ב-Streaming (במקום להחזיר `0` או להמציא נתון) — אושרה בניסיון ראשון.