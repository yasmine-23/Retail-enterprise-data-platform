# Recovery runbook

How to recover when the Databricks job or a replay test fails.

## 1. Find the failing task

Open **Jobs & Pipelines**, select the job and open the failed run. The failed task and
its error message are shown on the run page. Tasks after a failed task are skipped.

## 2. Common failures

| Task | Symptom | Likely cause | Fix |
|---|---|---|---|
| `bronze_ingestion` | `Set csv_path to the Online Retail II CSV path.` | `csv_path` parameter is empty | Set the job parameter and rerun |
| `bronze_ingestion` | file not found | wrong path or file not uploaded | Check the path in the Databricks volume |
| `bronze_ingestion` | `Expected N source rows, found M` | the file differs from the expected one (truncated, header repeated, worksheets not combined) | Rebuild the CSV as described in the README, or remove `expected_rows` if the change is intended |
| `bronze_ingestion` | `Source: ... Bronze: ...` | the Delta write lost rows | Rerun the job and check the cluster logs |
| `silver_transformation` | missing table or empty `bronze_table` | wrong job parameter | Pass the Bronze table name used by task 1 |
| `silver_transformation` | `Silver classification changed the Bronze input row count.` | a rule produced no type for some rows | Compare the counts by `transaction_type` with the Bronze row count |
| `silver_transformation` | `DataQualityError: [FAIL] ...` | the data broke a rule of `quality.py` (see the failed check in the task output) | Inspect the lines behind the failed check; fix the source file or, if the change is legitimate, adjust the rule and its test |
| `silver_transformation` / `gold_sales_metrics` | `Cannot find src/retail_pipeline` | the notebook is not run from a Databricks Git folder | Point the job task to the notebook in the Git folder |
| `gold_sales_metrics` | `DataQualityError: [FAIL] ...` | the Silver table breaks a Gold rule (duplicate date and country, negative amount, empty table) | Check the Silver table written by task 2 |
| `gold_sales_metrics` | `The saved Gold test table differs from the computed metrics.` | the write was interrupted or the table was modified by another run | Rerun the job |

## 3. Why a rerun is safe

Each job task rebuilds its table with `CREATE OR REPLACE TABLE`, so rerunning the whole job
with the same CSV gives the same result: 1,067,371 rows in Bronze and Silver, 3,237 rows
in Gold with identical totals. The replay tests (notebooks `05`, `06`, `07`) write to
their own `default.*_test_*` tables and never touch the job tables.

To rerun only the part that failed, use **Repair run** in the run page.

## 4. Incremental batches (replay tests)

- A batch is inserted by a single Delta `MERGE`, so it is either fully loaded or not loaded.
- After an interruption, load the same `batch_id` again: if the batch is already in the table, nothing is inserted.
- If a batch was loaded with wrong data, the same `batch_id` is ignored on reload. Delete it first, then load it again:

```sql
DELETE FROM <target_table> WHERE batch_id = '<batch_id>';
```

- The same rows sent under a different `batch_id` are inserted twice. Check the batch ID before loading.

## 5. Checks after a recovery

1. Bronze row count equals the number of rows in the CSV (1,067,371 for the full file).
2. Silver row count equals the Bronze row count.
3. Row counts by `transaction_type` add up to the Silver row count.
4. Gold has one row per invoice date and country, and its totals match the README.

## Not covered

Scheduling, alerting and access control are not set up in this project.
