# Retail Enterprise Data Platform

An end-to-end Databricks pipeline that transforms 1,067,371 retail invoice
lines into 3,237 daily sales aggregates by country using PySpark and Delta Lake.

A Databricks job orchestrates Bronze ingestion, Silver validation and
classification, and Gold aggregation. The full dataset was reloaded with
identical Gold row counts and sales totals. A separate incremental test
verified that replaying a batch did not increase the row count and that
adding a new batch updated the downstream aggregates.

**Stack:** Databricks Free Edition, PySpark, Delta Lake  
**Data:** Online Retail II (https://huggingface.co/datasets/attik/Online-Retail-II-UCI)  and synthetic reference data  
**Deliverables:** Pipeline code, architecture diagram, data quality tests,
and a recovery runbook.
daily_country_rows	gross_sales	cancellation_amount	net_sales
3237	20972594.5680	1527041.4300	19445553.1380

## Quickstart

### 1. Prepare the input data

Download the [Online Retail II dataset](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
from the UCI Machine Learning Repository. Combine the two worksheets into a
single CSV named `online_retail_II.csv`. Keep the original column names and
include the header only once. The combined CSV should contain 1,067,371
data rows, excluding the header.

Upload the CSV to a location your Databricks job can read and copy its
absolute path. The path is supplied as a job parameter.

### 2. Import the notebooks

Import these notebooks into your Databricks workspace:

- [`02_bronze_ingestion.ipynb`](notebooks/02_bronze_ingestion.ipynb)
- [`03_silver_transformation.ipynb`](notebooks/03_silver_transformation.ipynb)
- [`04_gold_sales_metrics.ipynb`](notebooks/04_gold_sales_metrics.ipynb)

This project uses Databricks, PySpark, and Delta Lake. The three notebooks
do not require any additional Python packages. The current notebooks use
dedicated test tables in `workspace.default`. Make sure the job can create
and replace tables in that schema. If your workspace uses another catalog
or schema, update the table names in both the notebooks and the job settings.

### 3. Configure the Databricks job

Create a job with three notebook tasks. Set each dependency as shown below.

| Task | Notebook | Depends on |
|---|---|---|
| `bronze_ingestion` | `02_bronze_ingestion` | — |
| `silver_transformation` | `03_silver_transformation` | `bronze_ingestion` |
| `gold_sales_metrics` | `04_gold_sales_metrics` | `silver_transformation` |

Add these parameters at the job level:

| Parameter | Value |
|---|---|
| `csv_path` | The absolute path to your uploaded `online_retail_II.csv` |
| `batch_id` | `online_retail_ii_full_001` |
| `bronze_table` | `workspace.default.bronze_retail_invoice_lines_job_test` |
| `silver_table` | `workspace.default.silver_retail_invoice_lines_job_test` |

The Gold notebook writes to
`workspace.default.gold_daily_sales_by_country_job_test`.

### 4. Run and verify

Select **Run now**. Open the run details and confirm that all three tasks
show **Succeeded**.

| Layer | Expected output |
|---|---|
| Bronze | 1,067,371 source rows |
| Silver | 1,067,371 typed and classified invoice lines |
| Gold | 3,237 sales aggregates, one row per invoice date and country |

Rerun the job with the same CSV and compare the Gold row count, gross sales,
cancellation amounts, and net sales using the final SQL cell in the Gold
notebook. The full-load job replaces its dedicated test tables on each run.
The separate incremental replay tests are in
[`05_batch_replay_test.ipynb`](notebooks/05_batch_replay_test.ipynb) and
[`06_end_to_end_replay_test.ipynb`](notebooks/06_end_to_end_replay_test.ipynb).

## Pipeline validation

- A Databricks job runs Bronze ingestion, Silver transformation, and Gold aggregation in sequence.
- The full Online Retail II CSV produced 1,067,371 rows in both Bronze and Silver, and 3,237 daily sales aggregates by country in Gold.
- Rerunning the job with the same CSV produced the same Gold row count and identical totals for gross sales, cancellation amounts, and net sales.
- In a separate incremental ingestion test, replaying batch B kept the row count at 6,500. Adding batch C brought the total to 9,502 invoice lines and 21 daily country aggregates.

### Successful Databricks job run

![Successful Databricks job run showing Bronze, Silver, and Gold tasks](docs/images/databricks-job-success.webp)
