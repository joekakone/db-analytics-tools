"""
Tests for ETL.generate_date_range (pure date logic: no database needed).
"""
from db_analytics_tools.integration import ETL


def test_hourly_range_covers_each_hour_of_the_stop_day():
    dates = ETL.generate_date_range("2026-01-01", "2026-01-01", "h")

    assert len(dates) == 24
    assert dates[0] == "2026-01-01 00:00:00"
    assert dates[-1] == "2026-01-01 23:00:00"


def test_hourly_frequency_is_case_insensitive():
    assert ETL.generate_date_range("2026-01-01", "2026-01-01", "H") == \
        ETL.generate_date_range("2026-01-01", "2026-01-01", "h")


def test_daily_range_is_inclusive():
    assert ETL.generate_date_range("2026-01-30", "2026-02-02", "d") == [
        "2026-01-30", "2026-01-31", "2026-02-01", "2026-02-02",
    ]


def test_monthly_range_keeps_first_day_of_each_month():
    assert ETL.generate_date_range("2026-01-15", "2026-04-01", "m") == [
        "2026-02-01", "2026-03-01", "2026-04-01",
    ]


def test_hourly_range_stops_at_the_given_hour():
    # db_cli --freq h passes datetimes: the range must not run 23 hours past the stop
    dates = ETL.generate_date_range("2026-01-01 08:00:00", "2026-01-01 10:00:00", "h")

    assert dates == ["2026-01-01 08:00:00", "2026-01-01 09:00:00", "2026-01-01 10:00:00"]


def test_hourly_range_accepts_date_objects():
    import datetime
    dates = ETL.generate_date_range(datetime.date(2026, 1, 1), datetime.date(2026, 1, 1), "h")

    assert len(dates) == 24
