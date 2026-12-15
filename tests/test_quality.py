from datetime import date
from decimal import Decimal

import pytest
from conftest import row
from pyspark.sql import Row

from retail_pipeline.quality import (
    ERROR,
    WARNING,
    DataQualityError,
    assert_no_errors,
    check_gold,
    check_silver,
)
from retail_pipeline.transforms import build_silver, daily_sales_by_country

MAX_DATE = date(2012, 1, 1)  # fixed, so the tests do not depend on today's date


def silver_checks(make_bronze, *rows, **kwargs):
    kwargs.setdefault("max_date", MAX_DATE)
    results = check_silver(build_silver(make_bronze(list(rows))), **kwargs)
    return {r.name: r for r in results}


def test_clean_data_passes_every_check(make_bronze, spark):
    bronze = make_bronze([row("1001", "2", "3.00"), row("C1002", "-1", "3.00")])
    silver = build_silver(bronze)
    results = check_silver(silver, bronze_rows=2, max_date=MAX_DATE)
    results += check_gold(daily_sales_by_country(silver))
    assert all(r.passed for r in results), [str(r) for r in results if not r.passed]
    assert_no_errors(results)  # must not raise


def test_row_count_mismatch_is_an_error(make_bronze):
    result = silver_checks(make_bronze, row("1001", "2", "3.00"), bronze_rows=5)
    check = result["silver_keeps_every_bronze_row"]
    assert not check.passed and check.severity == ERROR


def test_unparseable_quantity_is_an_error(make_bronze):
    result = silver_checks(make_bronze, row("1001", "two", "3.00"))
    assert not result["no_parse_failures"].passed


def test_empty_source_values_are_not_parse_failures(make_bronze):
    # An empty value is "missing" (needs_review), not "failed to convert".
    result = silver_checks(make_bronze, row("1001", "", "3.00"))
    assert result["no_parse_failures"].passed


def test_missing_country_on_a_sale_is_an_error(make_bronze):
    result = silver_checks(make_bronze, row("1001", "2", "3.00", country=" "))
    assert not result["country_present_on_counted_lines"].passed


def test_missing_country_on_a_needs_review_line_is_ignored(make_bronze):
    result = silver_checks(make_bronze, row("1001", "2", "0", country=""))  # zero price
    assert result["country_present_on_counted_lines"].passed


@pytest.mark.parametrize("bad_date", ["1970-01-01 00:00:00", "2099-01-01 00:00:00"])
def test_implausible_date_on_a_sale_is_an_error(make_bronze, bad_date):
    result = silver_checks(make_bronze, row("1001", "2", "3.00", date=bad_date))
    assert not result["invoice_date_in_range"].passed


def test_many_needs_review_lines_only_warn(make_bronze):
    result = silver_checks(
        make_bronze,
        row("1001", "2", "3.00"),
        row("1002", "2", "0"),  # positive quantity, zero price -> needs_review
    )
    check = result["needs_review_share_is_small"]
    assert not check.passed and check.severity == WARNING
    assert_no_errors(list(result.values()))  # a warning does not stop the pipeline


def test_assert_no_errors_lists_the_failed_checks(make_bronze):
    result = silver_checks(make_bronze, row("1001", "two", "3.00"))
    with pytest.raises(DataQualityError, match="no_parse_failures"):
        assert_no_errors(list(result.values()))


def gold_frame(spark, rows):
    columns = "invoice_date date, Country string, gross_sales decimal(18,4), "
    columns += "cancellation_amount decimal(18,4), units_sold long, net_sales decimal(18,4)"
    return spark.createDataFrame(rows, columns)


def gold_row(day=date(2009, 12, 1), country="France", gross="10", cancel="4", units=2, net="6"):
    return Row(day, country, Decimal(gross), Decimal(cancel), units, Decimal(net))


def test_gold_checks_pass_on_a_valid_table(spark):
    results = check_gold(gold_frame(spark, [gold_row(), gold_row(country="Spain")]))
    assert all(r.passed for r in results)


def test_gold_allows_a_negative_net_when_a_day_has_only_cancellations(spark):
    only_cancellation = gold_row(gross="0", cancel="4", units=0, net="-4")
    assert all(r.passed for r in check_gold(gold_frame(spark, [only_cancellation])))


def test_gold_duplicate_grain_is_an_error(spark):
    results = {r.name: r for r in check_gold(gold_frame(spark, [gold_row(), gold_row()]))}
    assert not results["one_row_per_date_and_country"].passed


def test_gold_null_key_is_an_error(spark):
    results = {r.name: r for r in check_gold(gold_frame(spark, [gold_row(country=None)]))}
    assert not results["no_null_keys"].passed


def test_gold_negative_units_is_an_error(spark):
    results = {r.name: r for r in check_gold(gold_frame(spark, [gold_row(units=-1)]))}
    assert not results["no_negative_gross_cancellation_or_units"].passed


def test_gold_inconsistent_net_is_an_error(spark):
    results = {r.name: r for r in check_gold(gold_frame(spark, [gold_row(net="99")]))}
    assert not results["net_equals_gross_minus_cancellations"].passed


def test_empty_gold_is_an_error(spark):
    results = {r.name: r for r in check_gold(gold_frame(spark, []))}
    assert not results["gold_is_not_empty"].passed
