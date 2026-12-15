"""PySpark transformations for the Online Retail II pipeline.

The rules below are the ones used in notebooks 03 (Silver) and 04 (Gold). They
live in a module so that they can be unit-tested locally with pytest and reused
by notebook 07. Every function takes and returns a DataFrame and has no side
effects, so a rule can be checked without a Databricks workspace.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SALE = "sale"
CANCELLATION = "cancellation"
ZERO_PRICE_NEGATIVE_MOVEMENT = "zero_price_negative_movement"
NEEDS_REVIEW = "needs_review"

TRANSACTION_TYPES = (SALE, CANCELLATION, ZERO_PRICE_NEGATIVE_MOVEMENT, NEEDS_REVIEW)


def parse_invoice_lines(df: DataFrame) -> DataFrame:
    """Convert quantity, price and invoice date from strings to typed columns.

    Values that cannot be converted become null (try_cast) and are flagged
    later by `classify_transactions`; no row is dropped.
    """
    return (
        df.withColumn("quantity_num", F.expr("try_cast(trim(`Quantity`) AS INT)"))
        .withColumn("price_num", F.expr("try_cast(trim(`Price`) AS DECIMAL(18, 4))"))
        .withColumn("invoice_ts", F.expr("try_cast(trim(`InvoiceDate`) AS TIMESTAMP)"))
    )


def classify_transactions(df: DataFrame) -> DataFrame:
    """Add `transaction_type` from the invoice prefix, quantity sign and unit price.

    - sale: no "C" prefix, quantity > 0, price > 0
    - cancellation: "C" prefix, quantity < 0, price > 0
    - zero_price_negative_movement: no "C" prefix, quantity < 0, price = 0
    - needs_review: everything else, including missing or unparseable values
    """
    invoice = F.upper(F.trim(F.col("Invoice")))
    has_c_prefix = invoice.startswith("C")
    quantity = F.col("quantity_num")
    price = F.col("price_num")

    return df.withColumn(
        "transaction_type",
        F.when(
            invoice.isNull()
            | (invoice == "")
            | quantity.isNull()
            | price.isNull()
            | F.col("invoice_ts").isNull(),
            NEEDS_REVIEW,
        )
        .when(~has_c_prefix & (quantity > 0) & (price > 0), SALE)
        .when(has_c_prefix & (quantity < 0) & (price > 0), CANCELLATION)
        .when(
            ~has_c_prefix & (quantity < 0) & (price == 0),
            ZERO_PRICE_NEGATIVE_MOVEMENT,
        )
        .otherwise(NEEDS_REVIEW),
    )


def standardize_columns(bronze: DataFrame) -> DataFrame:
    """Rename the source column `Customer ID` to `customer_id` (no other change)."""
    return bronze.withColumnRenamed("Customer ID", "customer_id")


def build_silver(bronze: DataFrame) -> DataFrame:
    """Bronze rows -> Silver rows: same row count, typed columns, transaction type."""
    return classify_transactions(parse_invoice_lines(standardize_columns(bronze)))


def daily_sales_by_country(silver: DataFrame) -> DataFrame:
    """Gold table: one row per invoice date and country.

    Only `sale` and `cancellation` lines are aggregated. Cancellation amounts are
    reported as positive values, attributed to the date of the cancellation line,
    and subtracted from gross sales to give net sales.
    """
    is_sale = F.col("transaction_type") == SALE
    is_cancellation = F.col("transaction_type") == CANCELLATION
    line_amount = F.col("quantity_num") * F.col("price_num")

    return (
        silver.filter(is_sale | is_cancellation)
        .withColumn("invoice_date", F.to_date("invoice_ts"))
        .groupBy("invoice_date", "Country")
        .agg(
            F.sum(F.when(is_sale, line_amount).otherwise(0)).alias("gross_sales"),
            F.sum(F.when(is_cancellation, -line_amount).otherwise(0)).alias(
                "cancellation_amount"
            ),
            F.sum(F.when(is_sale, F.col("quantity_num")).otherwise(0)).alias("units_sold"),
        )
        .withColumn("net_sales", F.col("gross_sales") - F.col("cancellation_amount"))
    )


def count_by_transaction_type(silver: DataFrame) -> dict[str, int]:
    """Row count per transaction type (0 for a type that does not occur)."""
    counts = {t: 0 for t in TRANSACTION_TYPES}
    for row in silver.groupBy("transaction_type").count().collect():
        counts[row["transaction_type"]] = row["count"]
    return counts
