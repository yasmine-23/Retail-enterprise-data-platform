# Online Retail II Source Profiling
## Reproduce the source profiling

1. Download `online_retail_II.xlsx` from the
   [UCI Online Retail II dataset page](https://archive.ics.uci.edu/dataset/502/online+retail+ii).
2. Combine both worksheets into one UTF-8 CSV named `online_retail_II.csv`.
   Write the header once and preserve all data rows.
3. Upload the CSV to a Databricks volume you can access.
4. Open `notebooks/01_source_profiling.ipynb` in Databricks and set
   `csv_path` to the uploaded file's path.
5. Run all cells. The expected row count is 1,067,371.

## Dataset scope and grain

The imported dataset contains 1,067,371 rows and 53,628 distinct
invoice numbers. Each row represents an invoice line. An invoice
can contain multiple lines, so `Invoice` alone cannot uniquely
identify a row.

## Data completeness

| Column | Missing or blank rows | Share of all rows |
|---|---:|---:|
| Customer ID | 243,007 | 22.77% |
| Description | 4,382 | 0.41% |

No missing or blank values were found in `Invoice`, `StockCode`,
`Quantity`, `InvoiceDate`, `Price`, or `Country`.

## Invoice prefixes and quantities

| Invoice starts with `C` | Quantity sign | Rows |
|---|---|---:|
| No | Positive | 1,044,420 |
| No | Negative | 3,457 |
| Yes | Negative | 19,493 |
| Yes | Positive | 1 |

The four groups account for all 1,067,371 imported rows.

All 3,457 negative-quantity rows without a `C` prefix have a zero
unit price. Their line amount is zero, but including their quantities
in units sold would reduce the reported volume. The available
descriptions do not establish a single business reason for these movements.

The only `C`-prefixed row with a positive quantity belongs to invoice
`C496350`. It has stock code `M`, description `Manual`, quantity `1`,
and unit price `373.57`. The invoice prefix and quantity sign give
conflicting signals, so this row requires review.

## Pipeline decisions

- **Bronze:** Preserve all 1,067,371 imported rows, including rows with
  missing values and atypical transactions.
- **Silver:** Validate and convert quantities, prices, and timestamps
  to the appropriate data types.
- **Silver:** Classify negative-quantity, zero-price rows without a `C`
  prefix as `zero_price_negative_movement` and exclude them from units sold.
- **Silver:** Flag the positive-quantity row on invoice `C496350`
  as `needs_review`.
- **Reporting:** Keep otherwise valid rows with missing customer IDs
  eligible for sales reporting by date and country. Treat them separately
  when calculating customer-level metrics.
