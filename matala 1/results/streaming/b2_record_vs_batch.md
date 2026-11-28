### B2 - רשומה מול קבוצה

**קלט:** teaching_fixture() (17 מסירות) ו-generate_order_fixture(300, seed=7), בסדר המקור ללא מיון; מסד SQLite חדש לכל מסלול

**הגדרות:** `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3, "max_batch_size": 5, "max_wait_s": 0.2, "interval_s": 0.002, "queue_maxsize": 8, "finalize": "finalize_demo / finalize=True"}`

**תוצאות:**

| מדד | ערך |
|---|---|
| teaching: deliveries in input | 17 |
| teaching: live produced/consumed | 17/17 |
| teaching: microbatch produced/consumed | 17/17 |
| teaching: microbatch batch_sizes | [5, 5, 5, 2] |
| teaching: microbatch flush_counts | {"max_size": 3, "max_wait": 0, "final_drain": 1} |
| teaching: stats | {"received": 17, "accepted": 12, "accepted_orders": 7, "accepted_reviews": 5, "duplicates": 2, "late": 2, "invalid": 1, "revenue_windows_emitted": 4, "review_windows_emitted": 2, "alerts_emitted": 1} |
| orders300: deliveries in input | 317 |
| orders300: live produced/consumed | 317/317 |
| orders300: microbatch produced/consumed | 317/317 |
| orders300: microbatch batch_sizes | [5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 2] |
| orders300: microbatch flush_counts | {"max_size": 63, "max_wait": 0, "final_drain": 1} |
| orders300: stats | {"received": 317, "accepted": 286, "accepted_orders": 286, "accepted_reviews": 0, "duplicates": 17, "late": 14, "invalid": 0, "revenue_windows_emitted": 10, "review_windows_emitted": 0, "alerts_emitted": 0} |

**teaching: מדדי ריצה**

| path | produced | consumed | batch_sizes | flush_counts |
|---|---|---|---|---|
| direct engine.ingest loop | - | - | - | - |
| run_live | 17 | 17 | - | - |
| run_microbatch {'max_batch_size': 5, 'max_wait_s': 0.2} | 17 | 17 | [5, 5, 5, 2] | {'max_size': 3, 'max_wait': 0, 'final_drain': 1} |

**teaching: פירוט קבוצות**

| index | size | flush_reason | collection_wait_s | first_offset | last_offset |
|---|---|---|---|---|---|
| 1 | 5 | max_size | 0.061812 | 0 | 4 |
| 2 | 5 | max_size | 0.052835 | 5 | 9 |
| 3 | 5 | max_size | 0.054984 | 10 | 14 |
| 4 | 2 | final_drain | 0.025838 | 15 | 16 |

**orders300: מדדי ריצה**

| path | produced | consumed | batch_sizes | flush_counts |
|---|---|---|---|---|
| direct engine.ingest loop | - | - | - | - |
| run_live | 317 | 317 | - | - |
| run_microbatch {'max_batch_size': 5, 'max_wait_s': 0.2} | 317 | 317 | [5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 2] | {'max_size': 63, 'max_wait': 0, 'final_drain': 1} |

**בדיקות:**

- PASS - teaching: canonical_results direct == run_live
- PASS - teaching: canonical_results direct == run_microbatch
- PASS - teaching: run_live produced == consumed == 17
- PASS - teaching: run_microbatch produced == consumed == 17
- PASS - teaching: sum(batch_sizes) == consumed
- PASS - teaching: checkpoint == 16 in all three paths
- PASS - teaching: no batch larger than max_batch_size
- PASS - teaching: accepted + late cents == batch_truth cents
- PASS - orders300: canonical_results direct == run_live
- PASS - orders300: canonical_results direct == run_microbatch
- PASS - orders300: run_live produced == consumed == 317
- PASS - orders300: run_microbatch produced == consumed == 317
- PASS - orders300: sum(batch_sizes) == consumed
- PASS - orders300: checkpoint == 316 in all three paths
- PASS - orders300: no batch larger than max_batch_size
