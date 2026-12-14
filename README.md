# ShopIL AI Assistant – מטלה מספר 1

עוזר עסקי חכם לחנות ShopIL המשלב נתוני היסטוריה (**Batch ETL**), אירועים בזמן אמת (**Streaming**), שכבת ראיות אחידה, ומנגנון **Actor-Critic** בממשק **Gradio**.

## חלוקה בין רכיבי הקורס לרכיבים שפותחו עצמאית
- **רכיבים מהקורס:**
  - `pipelines/02_dlt_pipeline.py` (טעינת בסיס של לקוחות, הזמנות, מוצרים ו-GitHub issues)
  - `dbt_project/` מודלי הבסיס (`stg_customers`, `stg_orders`, `stg_products`, `dim_customers`, `fct_orders`, `mart_daily_revenue`)
  - `src/streaming_lab/` (מנוע הזרם `StreamEngine`, חוזי אירועים, מחוללים ופונקציות הרצה)
  - `exercises/check_exercise.py` (בודק תרגיל הביקורות)
- **רכיבים שפותחו עצמאית:**
  - `pipelines/04_reviews_pipeline.py` (טעינת ביקורות עם `dlt` במצב `replace`)
  - `dbt_project/models/staging/stg_reviews.sql`, `dbt_project/models/marts/mart_product_reviews.sql`, `dbt_project/models/marts/_reviews.yml` (ניקוי, דה-דופליקציה, סיכום מדדי מוצר ובדיקות איכות)
  - `pipelines/06_streaming_pipeline.py` (הרצה והשוואת מצבי `run_live` ו-`run_microbatch`, הוכחת `max_wait` ו-`final_drain`, ובדיקת התראות)
  - `src/shopil/evidence.py` (שכבת שליפה מאוחדת מ-DuckDB ו-SQLite עם צילומי מצב קבועים והפרדת יחידות)
  - `src/shopil/agents.py` (יוצר `Actor`, מעריך `Critic` עם פלט `Pydantic`, לולאת שיפור של עד 3 ניסיונות ותיעוד לוגים)
  - `app.py` (ממשק Gradio בעברית עם זרם רקע רציף ב-`asyncio.Queue`)
  - `pipelines/07_experiments.py` (סקריפט הרצת 8 ניסויי הנכונות וייצוא `reports/experiments_summary.json`)

## דרישות מוקדמות והתקנה (Windows / Cursor / uv)
1. ודאו ש-`uv` מותקן.
2. צרו קובץ `.env` על בסיס `.env.example` והכניסו את מפתח ה-API:
   ```env
   OPENAI_API_KEY=your_openai_api_key_here
   ```
3. התקינו את התלויות:
   ```powershell
   uv sync
   ```

## הוראות הרצה שלב אחר שלב

### 1. הכנת נתוני ה-ETL (חלק א')
```powershell
$env:PYTHONUTF8 = "1"
$env:WAREHOUSE_PATH = "$PWD\warehouse.duckdb"

uv run python pipelines/02_dlt_pipeline.py --offline
uv run python pipelines/04_reviews_pipeline.py
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project
uv run python exercises/check_exercise.py 1 2 3
```

### 2. הרצת בדיקות הזרם – שני מצבי העיבוד (חלק ב')
```powershell
uv run python pipelines/06_streaming_pipeline.py
```

### 3. הפעלת ממשק הצ'אט עם זרם חי ברקע (חלק ג')
```powershell
uv run python app.py
```
לאחר ההרצה, פתחו בדפדפן את הכתובת שמופיעה בטרמינל (לרוב `http://127.0.0.1:7860`).

### 4. הרצת 8 הניסויים והפקת דוח תוצאות (חלק ד')
```powershell
uv run python pipelines/07_experiments.py
```
התוצאות נשמרות ב-`reports/experiments_summary.json` ולוגי השיחות ב-`logs/chat_audit.jsonl`.