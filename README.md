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
