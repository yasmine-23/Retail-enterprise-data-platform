import pytest
from conftest import row

from retail_pipeline.transforms import (
    TRANSACTION_TYPES,
    build_silver,
    count_by_transaction_type,
)


def classify(make_bronze, *rows):
    silver = build_silver(make_bronze(list(rows)))
    return [r["transaction_type"] for r in silver.orderBy("Invoice").collect()]


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (row("489434", "12", "6.95"), "sale"),
        (row("C489449", "-12", "6.75"), "cancellation"),
        (row("489600", "-3", "0.00"), "zero_price_negative_movement"),
        # invoice prefix and quantity sign disagree (the C496350 case in the data)
        (row("C496350", "1", "373.57"), "needs_review"),
        # positive quantity with a zero price
        (row("489700", "5", "0.00"), "needs_review"),
        # negative unit price
        (row("489701", "4", "-2.50"), "needs_review"),
        # values that cannot be parsed
        (row("489702", "abc", "1.00"), "needs_review"),
        (row("489703", "1", "abc"), "needs_review"),
        (row("489704", "1", "1.00", date="not a date"), "needs_review"),
        # blank invoice number
        (row("  ", "1", "1.00"), "needs_review"),
    ],
)
def test_transaction_type(make_bronze, line, expected):
    assert classify(make_bronze, line) == [expected]


def test_prefix_is_case_and_whitespace_insensitive(make_bronze):
    assert classify(make_bronze, row(" c489800 ", "-1", "2.00")) == ["cancellation"]


def test_no_row_is_dropped(make_bronze):
    rows = [
        row("489434", "12", "6.95"),
        row("C489449", "-12", "6.75"),
        row("489600", "-3", "0.00"),
        row("C496350", "1", "373.57"),
        row("489702", "abc", "1.00"),
    ]
    silver = build_silver(make_bronze(rows))
    assert silver.count() == len(rows)


def test_every_row_gets_exactly_one_known_type(make_bronze):
    rows = [row("489434", "12", "6.95"), row("C489449", "-12", "6.75"), row("489702", "x", "1")]
    types = {r["transaction_type"] for r in build_silver(make_bronze(rows)).collect()}
    assert types <= set(TRANSACTION_TYPES)


def test_customer_id_is_renamed_and_blank_ids_are_kept(make_bronze):
    silver = build_silver(make_bronze([row("489434", "1", "1.00", customer="")]))
    assert "customer_id" in silver.columns
    assert "Customer ID" not in silver.columns
    assert silver.count() == 1


def test_count_by_transaction_type_covers_all_rows(make_bronze):
    rows = [
        row("489434", "12", "6.95"),
        row("489435", "2", "1.00"),
        row("C489449", "-12", "6.75"),
        row("489600", "-3", "0.00"),
        row("C496350", "1", "373.57"),
    ]
    silver = build_silver(make_bronze(rows))
    counts = count_by_transaction_type(silver)
    assert counts == {
        "sale": 2,
        "cancellation": 1,
        "zero_price_negative_movement": 1,
        "needs_review": 1,
    }
    assert sum(counts.values()) == len(rows)


def test_count_by_transaction_type_reports_zero_for_absent_types(make_bronze):
    silver = build_silver(make_bronze([row("489434", "12", "6.95")]))
    counts = count_by_transaction_type(silver)
    assert counts["cancellation"] == 0
    assert set(counts) == set(TRANSACTION_TYPES)
