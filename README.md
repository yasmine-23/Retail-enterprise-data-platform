# Retail Enterprise Data Platform & Pipeline Orchestration

**Status:** In progress

This project designs a retail lakehouse that combines public sales and return
transactions with a synthetic product catalog and sales targets. The pipeline
will ingest raw data into Bronze, validate and standardize it in Silver, and
publish sales and returns metrics in Gold.

The project will demonstrate incremental loading, pipeline monitoring, and
recovery from a failed batch. A replay test will verify that rerunning a batch
does not create duplicate records.

**Stack:** Databricks Free Edition, PySpark, Delta Lake  
**Data:** Online Retail II (https://huggingface.co/datasets/attik/Online-Retail-II-UCI)  and synthetic reference data  
**Deliverables:** Pipeline code, architecture diagram, data quality tests,
and a recovery runbook.
daily_country_rows	gross_sales	cancellation_amount	net_sales
3237	20972594.5680	1527041.4300	19445553.1380

## Pipeline validation

- A Databricks job runs Bronze ingestion, Silver transformation, and Gold aggregation in sequence.
- The full Online Retail II CSV produced 1,067,371 rows in both Bronze and Silver, and 3,237 daily sales aggregates by country in Gold.
- Rerunning the job with the same CSV produced the same Gold row count and identical totals for gross sales, cancellation amounts, and net sales.
- In a separate incremental ingestion test, replaying batch B kept the row count at 6,500. Adding batch C brought the total to 9,502 invoice lines and 21 daily country aggregates.

### Successful Databricks job run

![Successful Databricks job run showing Bronze, Silver, and Gold tasks](docs/images/databricks-job-success.webp)
