### B6 - כפילויות וקריאה חוזרת

**קלט:** (א) הזמנה אחת של 2000 אגורות ואותו event_id במיקום חדש; (ב) teaching_fixture() (17 מסירות, כולל 2 כפילויות) עם replay של offsets שכבר נשמרו, לפני ואחרי finalize ולאחר פתיחת קובץ ה-SQLite מחדש

**הגדרות:** `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}`

**תוצאות:**

| מדד | ערך |
|---|---|
| replay statuses (15 offsets, open windows) | ["replayed"] |
| replay statuses after finalize / after reopen | ['replayed'] / ['replayed'] |
| state at the end (checkpoint, accepted cents, late cents, duplicates) | [16, 12200, 1300, 2] |

**אותו event_id במיקום חדש**

| step | revenue_cents | orders | duplicates | checkpoint |
|---|---|---|---|---|
| offset 0: order dup-1, 2000 cents | 2000 | 1 | 0 | 0 |
| offset 1: same event_id | 2000 | 1 | 1 | 1 |

**בדיקות:**

- PASS - same event_id at a new offset: status duplicate
- PASS - revenue and orders unchanged (2000 cents, 1 order)
- PASS - duplicates counter +1 (0 -> 1) and checkpoint advanced 0 -> 1
- PASS - replay of 15 saved offsets mid-stream: all 'replayed', canonical_results identical before/after
- PASS - replay of a saved offset with a different payload is ignored too (state unchanged)
- PASS - replay of all 17 offsets after finalize_demo: all 'replayed', canonical_results identical
- PASS - reopening the SQLite file gives the same canonical_results as before closing
- PASS - replay of all 17 offsets after reopening: all 'replayed', canonical_results identical
- PASS - revenue after replay storms stays 12200 accepted + 1300 late

- replay של offset קטן או שווה ל-checkpoint מחזיר 'replayed' לפני כל עיבוד; כפילות (אותו event_id במיקום חדש) מקדמת את ה-checkpoint ומגדילה רק את מונה duplicates. ניסויי קריסה (before_commit / after_commit) הם הרחבת רשות ולא בוצעו.
