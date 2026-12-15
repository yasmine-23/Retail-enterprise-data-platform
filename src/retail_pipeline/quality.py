"""Data-quality checks for the Silver and Gold tables.

Each check returns a `CheckResult`. A failed check with severity `error` must stop
the pipeline (`assert_no_errors` raises); a failed `warning` is reported but does
not stop it. The checks run on DataFrames, so they work in the Databricks job and
in local pytest runs.

Not checked on purpose: missing `customer_id`. In this dataset a large share of
lines has no customer, and those lines are legitimate sales.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from retail_pipeline.transforms import CANCELLATION, NEEDS_REVIEW, SALE, TRANSACTION_TYPES

ERROR = "error"
WARNING = "warning"

# Online Retail II covers 2009-12-01 to 2011-12-09. The default window is wider so
# that new batches pass, but it still catches values such as 1970 or 2099.
DEFAULT_MIN_DATE = date(2009, 1, 1)
DEFAULT_MAX_REVIEW_RATIO = 0.01


class DataQualityError(Exception):
    """Raised when at least one check with severity `error` failed."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    severity: str
    detail: str

    def __str__(self) -> str:
        status = "PASS" if self.passed else ("FAIL" if self.severity == ERROR else "WARN")
        return f"[{status}] {self.name}: {self.detail}"


def _result(name: str, passed: bool, severity: str, detail: str) -> CheckResult:
    return CheckResult(name, bool(passed), severity, detail)


def check_silver(
    silver: DataFrame,
    bronze_rows: int | None = None,
    min_date: date = DEFAULT_MIN_DATE,
    max_date: date | None = None,
    max_review_ratio: float = DEFAULT_MAX_REVIEW_RATIO,
) -> list[CheckResult]:
    """Checks on the Silver table built by `build_silver`."""
    max_date = max_date or (date.today() + timedelta(days=1))
    counted = F.col("transaction_type").isin(SALE, CANCELLATION)

    def failed_parse(source: str, parsed: str):
        return F.when((F.trim(F.col(source)) != "") & F.col(parsed).isNull(), 1)

    stats = silver.agg(
        F.count("*").alias("rows"),
        F.count(F.when(F.col("transaction_type") == NEEDS_REVIEW, 1)).alias("needs_review"),
        F.count(
            F.when(
                F.col("transaction_type").isNull()
                | ~F.col("transaction_type").isin(*TRANSACTION_TYPES),
                1,
            )
        ).alias("unknown_type"),
        F.count(failed_parse("Quantity", "quantity_num")).alias("bad_quantity"),
        F.count(failed_parse("Price", "price_num")).alias("bad_price"),
        F.count(failed_parse("InvoiceDate", "invoice_ts")).alias("bad_date"),
        F.count(
            F.when(counted & (F.col("Country").isNull() | (F.trim(F.col("Country")) == "")), 1)
        ).alias("missing_country"),
        F.count(
            F.when(
                counted
                & (
                    (F.to_date("invoice_ts") < F.lit(min_date))
                    | (F.to_date("invoice_ts") > F.lit(max_date))
                ),
                1,
            )
        ).alias("date_out_of_range"),
    ).first()

    results = []
    if bronze_rows is not None:
        results.append(
            _result(
                "silver_keeps_every_bronze_row",
                stats["rows"] == bronze_rows,
                ERROR,
                f"bronze={bronze_rows:,} silver={stats['rows']:,}",
            )
        )
    parse_failures = stats["bad_quantity"] + stats["bad_price"] + stats["bad_date"]
    results += [
        _result(
            "no_parse_failures",
            parse_failures == 0,
            ERROR,
            f"quantity={stats['bad_quantity']:,} price={stats['bad_price']:,} "
            f"date={stats['bad_date']:,} non-empty values could not be converted",
        ),
        _result(
            "known_transaction_types",
            stats["unknown_type"] == 0,
            ERROR,
            f"{stats['unknown_type']:,} lines with a null or unknown transaction_type",
        ),
        _result(
            "country_present_on_counted_lines",
            stats["missing_country"] == 0,
            ERROR,
            f"{stats['missing_country']:,} sale/cancellation lines without a country",
        ),
        _result(
            "invoice_date_in_range",
            stats["date_out_of_range"] == 0,
            ERROR,
            f"{stats['date_out_of_range']:,} sale/cancellation lines outside "
            f"{min_date} .. {max_date}",
        ),
    ]
    ratio = stats["needs_review"] / stats["rows"] if stats["rows"] else 0.0
    results.append(
        _result(
            "needs_review_share_is_small",
            ratio <= max_review_ratio,
            WARNING,
            f"{stats['needs_review']:,} lines ({ratio:.2%}); threshold {max_review_ratio:.0%}",
        )
    )
    return results


def check_gold(gold: DataFrame) -> list[CheckResult]:
    """Checks on the Gold table built by `daily_sales_by_country`."""
    stats = gold.agg(
        F.count("*").alias("rows"),
        F.countDistinct("invoice_date", "Country").alias("distinct_grain"),
        F.count(
            F.when(F.col("invoice_date").isNull() | F.col("Country").isNull(), 1)
        ).alias("null_keys"),
        F.count(
            F.when(
                (F.col("gross_sales") < 0)
                | (F.col("cancellation_amount") < 0)
                | (F.col("units_sold") < 0),
                1,
            )
        ).alias("negative_amounts"),
        F.count(
            F.when(
                F.col("net_sales") != F.col("gross_sales") - F.col("cancellation_amount"), 1
            )
        ).alias("net_mismatch"),
    ).first()

    # A day with only cancellations has a negative net_sales: that is valid, so
    # net_sales itself is not required to be positive.
    return [
        _result("gold_is_not_empty", stats["rows"] > 0, ERROR, f"{stats['rows']:,} rows"),
        _result(
            "one_row_per_date_and_country",
            stats["rows"] == stats["distinct_grain"],
            ERROR,
            f"rows={stats['rows']:,} distinct (date, country)={stats['distinct_grain']:,}",
        ),
        _result(
            "no_null_keys",
            stats["null_keys"] == 0,
            ERROR,
            f"{stats['null_keys']:,} rows with a null date or country",
        ),
        _result(
            "no_negative_gross_cancellation_or_units",
            stats["negative_amounts"] == 0,
            ERROR,
            f"{stats['negative_amounts']:,} rows",
        ),
        _result(
            "net_equals_gross_minus_cancellations",
            stats["net_mismatch"] == 0,
            ERROR,
            f"{stats['net_mismatch']:,} rows differ",
        ),
    ]


def format_report(results: list[CheckResult]) -> str:
    return "\n".join(str(r) for r in results)


def assert_no_errors(results: list[CheckResult]) -> None:
    """Raise `DataQualityError` listing every failed check of severity `error`."""
    failures = [r for r in results if not r.passed and r.severity == ERROR]
    if failures:
        raise DataQualityError("\n".join(str(r) for r in failures))
