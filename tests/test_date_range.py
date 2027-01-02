"""
Tests for ETL.generate_date_range (pure date logic: no database needed).
"""
import pytest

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


def _recording_etl(engine="postgres"):
    from db_analytics_tools.utils import Client

    client = Client.__new__(Client)  # skip __init__: no real connection
    client.engine = engine
    client.queries = []
    client.execute = client.queries.append
    return ETL(client), client


def test_run_with_a_list_of_dates_on_postgres():
    # With dates=[...] there is no frequency: the query used to fail on freq.upper()
    etl, client = _recording_etl()

    etl.run("dwh.load_sales", dates=["2026-01-01", "2026-01-02 08:00:00"])

    assert client.queries == [
        "select dwh.load_sales('2026-01-01'::date);",
        "select dwh.load_sales('2026-01-02 08:00:00'::timestamp);",
    ]


def test_run_multiple_with_a_list_of_dates_on_postgres():
    etl, client = _recording_etl("greenplum")

    etl.run_multiple(["dwh.a", "dwh.b"], dates=["2026-01-01"], mode="procedure")

    assert client.queries == ["call dwh.a('2026-01-01'::date);", "call dwh.b('2026-01-01'::date);"]


@pytest.mark.parametrize("start, stop, freq", [
    ("2026-02-02", "2026-01-01", "d"),   # start after stop
    ("2026-01-15", "2026-01-20", "m"),   # no first day of a month in the range
    ("2026-01-02 10:00:00", "2026-01-02 08:00:00", "h"),
])
def test_empty_range_is_a_clear_error(start, stop, freq):
    # It used to fail with "IndexError: list index out of range"
    with pytest.raises(ValueError, match="No date to run"):
        ETL.generate_date_range(start, stop, freq)


def test_reverse_does_not_reorder_the_callers_list():
    dates = ["2026-01-01", "2026-01-03", "2026-01-02"]

    assert ETL.generate_date_range(None, None, None, dates=dates, reverse=True) == ["2026-01-03", "2026-01-02", "2026-01-01"]
    assert dates == ["2026-01-01", "2026-01-03", "2026-01-02"]
