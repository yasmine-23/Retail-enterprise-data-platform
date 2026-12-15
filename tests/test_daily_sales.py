from decimal import Decimal

from conftest import row

from retail_pipeline.transforms import build_silver, daily_sales_by_country


def gold(make_bronze, *rows):
    result = daily_sales_by_country(build_silver(make_bronze(list(rows))))
    return {(r["invoice_date"].isoformat(), r["Country"]): r for r in result.collect()}


def test_amounts_for_one_day_and_country(make_bronze):
    result = gold(
        make_bronze,
        row("1001", "12", "6.95"),            # 83.40
        row("1002", "2", "1.00"),             # 2.00
        row("C1003", "-1", "5.00"),           # cancelled 5.00 the same day
    )
    day = result[("2009-12-01", "United Kingdom")]
    assert day["gross_sales"] == Decimal("85.40")
    assert day["cancellation_amount"] == Decimal("5.00")
    assert day["net_sales"] == Decimal("80.40")
    assert day["units_sold"] == 14


def test_cancellation_is_attributed_to_its_own_date(make_bronze):
    result = gold(
        make_bronze,
        row("1001", "1", "10.00", date="2009-12-01 09:00:00", country="France"),
        row("C1002", "-1", "4.00", date="2009-12-02 09:00:00", country="France"),
    )
    assert result[("2009-12-01", "France")]["net_sales"] == Decimal("10.00")
    second_day = result[("2009-12-02", "France")]
    assert second_day["gross_sales"] == 0
    assert second_day["cancellation_amount"] == Decimal("4.00")
    assert second_day["net_sales"] == Decimal("-4.00")


def test_other_transaction_types_are_excluded(make_bronze):
    result = gold(
        make_bronze,
        row("1001", "1", "10.00"),
        row("1002", "-3", "0.00"),            # zero_price_negative_movement
        row("1003", "5", "0.00"),             # needs_review
        row("C1004", "1", "373.57"),          # needs_review
    )
    day = result[("2009-12-01", "United Kingdom")]
    assert day["gross_sales"] == Decimal("10.00")
    assert day["units_sold"] == 1
    assert day["cancellation_amount"] == 0


def test_net_sales_is_gross_minus_cancellations(make_bronze):
    result = gold(
        make_bronze,
        row("1001", "3", "2.00", country="Germany"),
        row("C1002", "-1", "2.00", country="Germany"),
    )
    for line in result.values():
        assert line["net_sales"] == line["gross_sales"] - line["cancellation_amount"]


def test_one_row_per_date_and_country(make_bronze, spark):
    silver = build_silver(
        make_bronze(
            [
                row("1001", "1", "1.00", country="France"),
                row("1002", "1", "1.00", country="France"),
                row("1003", "1", "1.00", country="Germany"),
                row("1004", "1", "1.00", date="2009-12-02 10:00:00", country="France"),
            ]
        )
    )
    table = daily_sales_by_country(silver)
    assert table.count() == 3
    assert table.select("invoice_date", "Country").distinct().count() == 3


def test_same_input_gives_same_result(make_bronze):
    rows = [row("1001", "2", "3.00"), row("C1002", "-1", "3.00"), row("1003", "4", "1.50")]
    first = sorted(daily_sales_by_country(build_silver(make_bronze(rows))).collect())
    second = sorted(daily_sales_by_country(build_silver(make_bronze(rows))).collect())
    assert first == second
