# Retail Lakehouse Pipeline on Databricks

![CI](https://github.com/yasmine-23/Retail-enterprise-data-platform/actions/workflows/ci.yml/badge.svg)

A Databricks job turns 1,067,371 Online Retail II invoice lines into 3,237 daily
sales aggregates by country, using PySpark and Delta Lake in a Bronze, Silver and
Gold layout. The three job tasks ran in 18 s, 15 s and 20 s on Databricks
serverless (Free Edition).

| Output | Value |
|---|---:|
| Source invoice lines | 1,067,371 |
| Distinct invoice numbers | 53,628 |
| Gold rows (invoice date × country) | 3,237 |
| Gross sales | 20,972,594.5680 |
| Cancellation amount | 1,527,041.4300 |
| Net sales | 19,445,553.1380 |

Amounts are in the currency of the source file and are not converted.

**Stack:** Databricks Free Edition, PySpark, Delta Lake, pytest, GitHub Actions  
**Data:** [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI Machine Learning Repository)

## Architecture

```mermaid
flowchart LR
    CSV["online_retail_II.csv<br/>1,067,371 rows"] --> B["Bronze<br/>raw strings + source_file,<br/>batch_id, ingested_at"]
    B --> S["Silver<br/>typed columns +<br/>transaction_type"]
    S --> G["Gold<br/>daily sales by country"]
```

- **Bronze** keeps every source row and adds the file name, the batch ID and the ingestion time. Only the `Customer ID` column is renamed `customer_id`.
- **Silver** converts quantity, price and invoice date to typed columns and classifies each line. No row is dropped.
- **Gold** aggregates `sale` and `cancellation` lines by invoice date and country.

A Databricks job runs the three notebooks in sequence:

![Successful Databricks job run showing Bronze, Silver, and Gold tasks](docs/images/databricks-job-success.webp)

## Transaction classification

| Type | Rule | Rows | In Gold |
|---|---|---:|---|
| `sale` | no `C` prefix, quantity > 0, price > 0 | 1,041,670 | yes |
| `cancellation` | `C` prefix, quantity < 0, price > 0 | 19,493 | yes, as a positive amount subtracted from gross sales |
| `zero_price_negative_movement` | no `C` prefix, quantity < 0, price = 0 | 3,457 | no |
| `needs_review` | anything else, including missing or unparseable values | 2,751 | no |
| **Total** | | **1,067,371** | |


The 2,751 `needs_review` lines are 2,745 lines with a positive quantity and a zero price,
5 lines with a positive quantity and a negative price, and invoice `C496350`
(a `C` prefix with a positive quantity). Profiling details are in
[`docs/source-profiling.md`](docs/source-profiling.md).

## Metric definitions

| Metric | Definition |
|---|---|
| `gross_sales` | sum of quantity × unit price over `sale` lines |
| `cancellation_amount` | sum of −(quantity × unit price) over `cancellation` lines, a positive value |
| `net_sales` | `gross_sales` − `cancellation_amount` |
| `units_sold` | sum of quantity over `sale` lines |

- A cancellation is attributed to the date of its own line, not to the date of the original sale, so `net_sales` can be negative on a given day.
- 6,208 lines (3,457 zero-price negative movements and 2,751 lines to review) are not in Gold.
- Lines without a customer ID (22.77% of the rows) stay in the sales by date and country. They would be handled separately in customer-level metrics.

## Reruns and incremental loading

**The job is a full load.** Each run replaces the Bronze, Silver and Gold tables
(`CREATE OR REPLACE TABLE`). Rerunning it with the same CSV gave the same Gold row
count and identical gross sales, cancellation amounts and net sales.

**Incremental loading is tested separately**, in dedicated test tables, with a Delta
`MERGE` that inserts a batch only when its `batch_id` is absent from the target.
Three daily batches are built from Bronze: A (2009-12-01), B (2009-12-02) and C (2009-12-03).

| Step | Rows in the test table | Gold rows |
|---|---:|---:|
| After batch A | 3,223 | |
| After batch B | 6,500 | 15 |
| After replaying batch B | 6,500 | 15, unchanged |
| After batch C | 9,502 | 21 (8 + 7 + 6 per day) |
| After replaying batch C | 9,502 | 21, unchanged |

Before and after each replay, Silver and Gold are recomputed from the test table and compared row by row.

**Limits.**
- Idempotence is per `batch_id`. The same rows sent again under a new batch ID are inserted again (notebook 07 shows it).
- Corrected rows sent under an existing batch ID are ignored.
- The source has no unique line identifier (an invoice has several lines), so no row-level deduplication is attempted.

## Repository layout

```
notebooks/
  01_source_profiling.ipynb      profile the raw CSV
  02_bronze_ingestion.ipynb      job task 1
  03_silver_transformation.ipynb job task 2
  04_gold_sales_metrics.ipynb    job task 3
  05_batch_replay_test.ipynb     replay test on Silver batches
  06_end_to_end_replay_test.ipynb replay test on Bronze batches, Silver and Gold recomputed
  07_new_batch_replay_test.ipynb  replay and new-batch test (batches A, B, C)
src/retail_pipeline/transforms.py Silver and Gold rules as pure PySpark functions
src/retail_pipeline/quality.py    data-quality checks on Silver and Gold
tests/                           pytest unit tests
docs/                            source profiling, runbook, job screenshot
.github/workflows/ci.yml         lint and unit tests on every push and pull request
```

## Quickstart

### 1. Prepare the input data

Download the [Online Retail II dataset](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
from the UCI Machine Learning Repository and check its page for the licence and
citation requirements. Combine the two worksheets into a single CSV named
`online_retail_II.csv`. Keep the original column names and write the header once.
The combined CSV should contain 1,067,371 data rows, excluding the header.

Upload the CSV to a location your Databricks job can read and copy its absolute path.

### 2. Import the notebooks

Import notebooks `02`, `03` and `04` into your Databricks workspace. They do not
need any additional Python package. The default table names are in
`workspace.default` and end with `_job_test`; pass other names as job parameters
if your workspace uses another catalog or schema.

### 3. Configure the Databricks job

Create a job with three notebook tasks:

| Task | Notebook | Depends on |
|---|---|---|
| `bronze_ingestion` | `02_bronze_ingestion` | none |
| `silver_transformation` | `03_silver_transformation` | `bronze_ingestion` |
| `gold_sales_metrics` | `04_gold_sales_metrics` | `silver_transformation` |

Job-level parameters:

| Parameter | Value |
|---|---|
| `csv_path` | absolute path of the uploaded `online_retail_II.csv` |
| `batch_id` | `online_retail_ii_full_001` |
| `bronze_table` | `workspace.default.bronze_retail_invoice_lines_job_test` |
| `silver_table` | `workspace.default.silver_retail_invoice_lines_job_test` |
| `gold_table` (optional) | defaults to `workspace.default.gold_daily_sales_by_country_job_test` |
| `expected_rows` (optional) | `1067371` to fail the job if the file has another row count |

### 4. Run and verify

Select **Run now** and confirm that the three tasks show **Succeeded**.

| Layer | Expected output |
|---|---|
| Bronze | 1,067,371 source rows |
| Silver | 1,067,371 typed and classified invoice lines |
| Gold | 3,237 rows, one per invoice date and country |

Rerun the job with the same CSV and compare the Gold row count and totals with the
final SQL cell of notebook 04.

## Tests

**Unit tests** run locally and in GitHub Actions, with no Databricks workspace. They need Java 17 or later for PySpark.

```bash
pip install -r requirements-dev.txt
pytest
```

They cover the classification rules (including the edge cases found in profiling),
the Gold aggregates, the attribution of cancellations and the data-quality checks.

**Databricks tests.** After a successful job run, notebooks `05`, `06` and `07`
check replays and new batches on dedicated test tables. Notebook `07` imports
`src/retail_pipeline`, so open it from a Databricks Git folder cloned from this repository.

## Data-quality checks

Notebooks `03` and `04` import their rules from `src/retail_pipeline/transforms.py` and run
the checks of `src/retail_pipeline/quality.py` **before** writing a table. A failed `error`
check stops the task, so a bad Silver or Gold table is never saved.

| Table | Check | Severity |
|---|---|---|
| Silver | every Bronze row is kept | error |
| Silver | no non-empty quantity, price or date fails conversion | error |
| Silver | every line has a known `transaction_type` | error |
| Silver | sales and cancellations have a country | error |
| Silver | sales and cancellations fall between 2009-01-01 and tomorrow | error |
| Silver | `needs_review` lines are at most 1% of the rows | warning |
| Gold | not empty, one row per date and country, no null key | error |
| Gold | gross, cancellation and units are never negative | error |
| Gold | net sales equal gross sales minus cancellations | error |

A day with only cancellations has a negative net sales value; this is valid and is not flagged.
Missing `customer_id` is not checked: many lines of this dataset have none, and they are real sales.

## Limitations

- Notebooks `03`, `04` and `07` import `src/retail_pipeline`, so they must be run from a Databricks Git folder cloned from this repository (notebooks imported as single files cannot find the module).
- Tables are named `*_job_test` in `workspace.default`. There is no scheduling, alerting or access control (Free Edition, serverless compute).
- The job processes one CSV file per run and does not read a stream.

## Recovery

See [`docs/runbook.md`](docs/runbook.md).
