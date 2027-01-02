"""
Tests for the ETL runner in db_analytics_tools.integration (no database needed: the client's
execute() is replaced by a recorder).
"""
from unittest import mock

import pytest

import db_analytics_tools.integration as integration
from db_analytics_tools.integration import ETL, create_etl
from db_analytics_tools.utils import Client


def fake_client(engine="postgres", fail=0):
    """A Client that records the queries instead of sending them; the first `fail` calls raise."""
    client = Client.__new__(Client)  # skip __init__: no real connection
    client.engine = engine
    client.queries = []
    failures = {"left": fail}

    def execute(query):
        if failures["left"]:
            failures["left"] -= 1
            raise RuntimeError("connection lost")
        client.queries.append(query)

    client.execute = execute
    return client


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    monkeypatch.setattr(ETL, "retry_delay", 0)
    monkeypatch.setattr(integration.time, "sleep", lambda seconds: None)


class FakeStreamlit:
    def __init__(self):
        self.writes = []
        self.placeholder = mock.Mock()

    def write(self, text, **kwargs):
        self.writes.append(text)

    def empty(self):
        return self.placeholder


# ---------------------------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------------------------
def test_etl_needs_a_client():
    with pytest.raises(Exception):
        ETL("not a client")


def test_create_etl_builds_a_client_with_the_given_settings(monkeypatch):
    created = {}

    def fake_init(self, **kwargs):
        created.update(kwargs)

    monkeypatch.setattr(Client, "__init__", fake_init)

    etl = create_etl("db.local", 5432, "dwh", "etl_user", "secret", "postgres", keep_connection=True)

    assert isinstance(etl, ETL)
    assert created == {
        "host": "db.local", "port": 5432, "database": "dwh", "username": "etl_user",
        "password": "secret", "engine": "postgres", "keep_connection": True,
    }


# ---------------------------------------------------------------------------------------------
# Query building
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("engine", ["postgres", "greenplum"])
@pytest.mark.parametrize("mode, freq, expected", [
    ("function", "d", "select dwh.load_sales('2026-01-01'::date);"),
    ("function", "m", "select dwh.load_sales('2026-01-01'::date);"),
    ("function", "h", "select dwh.load_sales('2026-01-01'::timestamp);"),
    ("function", "H", "select dwh.load_sales('2026-01-01'::timestamp);"),
    ("procedure", "d", "call dwh.load_sales('2026-01-01'::date);"),
])
def test_postgres_queries(engine, mode, freq, expected):
    etl = ETL(fake_client(engine))

    assert etl.build_run_query(mode, "dwh.load_sales", "2026-01-01", freq) == expected


def test_mssql_procedure_query():
    etl = ETL(fake_client("mssql"))

    assert etl.build_run_query("procedure", "dbo.load_sales", "2026-01-01", "d") == "EXEC dbo.load_sales '2026-01-01';"


def test_mssql_functions_are_not_supported():
    etl = ETL(fake_client("mssql"))

    with pytest.raises(Exception, match="not supported for MSSQL"):
        etl.build_run_query("function", "dbo.load_sales", "2026-01-01", "d")


def test_unknown_mode_is_rejected():
    etl = ETL(fake_client("postgres"))

    with pytest.raises(NotImplementedError, match="Mode not supported"):
        etl.build_run_query("trigger", "dwh.load_sales", "2026-01-01", "d")


def test_unknown_engine_is_rejected():
    etl = ETL(fake_client("oracle"))

    with pytest.raises(NotImplementedError):
        etl.build_run_query("function", "dwh.load_sales", "2026-01-01", "d")


# ---------------------------------------------------------------------------------------------
# Retries
# ---------------------------------------------------------------------------------------------
def test_query_runs_once_when_it_succeeds():
    client = fake_client()

    ETL(client).execute_with_retries("select 1;", retries=3)

    assert client.queries == ["select 1;"]


def test_failed_query_is_retried():
    client = fake_client(fail=2)

    ETL(client).execute_with_retries("select 1;", retries=2)

    assert client.queries == ["select 1;"]


def test_error_is_raised_when_retries_are_exhausted():
    client = fake_client(fail=3)

    with pytest.raises(Exception, match="connection lost"):
        ETL(client).execute_with_retries("select 1;", retries=2)

    assert client.queries == []


def test_no_retry_by_default_in_run():
    client = fake_client(fail=1)

    with pytest.raises(Exception, match="connection lost"):
        ETL(client).run("dwh.load_sales", "2026-01-01", "2026-01-02", "d")

    assert client.queries == []


def test_retries_wait_between_attempts(monkeypatch):
    waits = []
    monkeypatch.setattr(integration.time, "sleep", waits.append)
    monkeypatch.setattr(ETL, "retry_delay", 7)

    ETL(fake_client(fail=2)).execute_with_retries("select 1;", retries=2)

    assert waits == [7, 7]


# ---------------------------------------------------------------------------------------------
# run / run_multiple
# ---------------------------------------------------------------------------------------------
def test_run_calls_the_function_for_each_date(capsys):
    client = fake_client()

    ETL(client).run("dwh.load_sales", "2026-01-01", "2026-01-03", "d")

    assert client.queries == [
        "select dwh.load_sales('2026-01-01'::date);",
        "select dwh.load_sales('2026-01-02'::date);",
        "select dwh.load_sales('2026-01-03'::date);",
    ]
    out = capsys.readouterr().out
    assert "Function    : dwh.load_sales" in out
    assert "[1/3] [2026-01-01] [dwh.load_sales]" in out
    assert "[Prog.100.00%]" in out


def test_run_in_reverse_order():
    client = fake_client()

    ETL(client).run("dwh.load_sales", "2026-01-01", "2026-01-03", "d", reverse=True)

    assert [q[len("select dwh.load_sales('"):][:10] for q in client.queries] == ["2026-01-03", "2026-01-02", "2026-01-01"]


def test_run_with_a_list_of_dates_and_procedures():
    client = fake_client("mssql")

    ETL(client).run("dbo.load_sales", dates=["2026-03-01", "2026-01-01"], mode="procedure")

    assert client.queries == ["EXEC dbo.load_sales '2026-03-01';", "EXEC dbo.load_sales '2026-01-01';"]


def test_run_with_a_single_date():
    client = fake_client()

    ETL(client).run("dwh.load_sales", "2026-01-01", freq="d")

    assert client.queries == ["select dwh.load_sales('2026-01-01'::date);"]


def test_run_hourly_uses_timestamps():
    client = fake_client()

    ETL(client).run("dwh.load_hour", "2026-01-01 08:00:00", "2026-01-01 09:00:00", "h")

    assert client.queries == [
        "select dwh.load_hour('2026-01-01 08:00:00'::timestamp);",
        "select dwh.load_hour('2026-01-01 09:00:00'::timestamp);",
    ]


def test_run_pauses_before_each_call(monkeypatch):
    waits = []
    monkeypatch.setattr(integration.time, "sleep", waits.append)

    ETL(fake_client()).run("dwh.load_sales", "2026-01-01", "2026-01-02", "d", pause=3)

    assert waits == [3, 3]


def test_run_multiple_runs_every_function_for_each_date(capsys):
    client = fake_client()

    ETL(client).run_multiple(["dwh.load_sales", "dwh.load_stock"], "2026-01-01", "2026-01-02", "d")

    assert client.queries == [
        "select dwh.load_sales('2026-01-01'::date);",
        "select dwh.load_stock('2026-01-01'::date);",
        "select dwh.load_sales('2026-01-02'::date);",
        "select dwh.load_stock('2026-01-02'::date);",
    ]
    out = capsys.readouterr().out
    assert "[1/4] [2026-01-01] [dwh.load_sales]" in out
    assert "[4/4] [2026-01-02] [dwh.load_stock]" in out


def test_run_multiple_stops_at_the_first_failure():
    client = fake_client()
    calls = []

    def execute(query):
        calls.append(query)
        if "load_stock" in query:
            raise RuntimeError("function does not exist")

    client.execute = execute

    with pytest.raises(Exception, match="function does not exist"):
        ETL(client).run_multiple(["dwh.load_sales", "dwh.load_stock", "dwh.load_orders"], "2026-01-01", "2026-01-02", "d")

    assert calls == ["select dwh.load_sales('2026-01-01'::date);", "select dwh.load_stock('2026-01-01'::date);"]


# ---------------------------------------------------------------------------------------------
# Streamlit progress
# ---------------------------------------------------------------------------------------------
def test_run_reports_progress_to_streamlit(monkeypatch):
    st = FakeStreamlit()
    monkeypatch.setattr(integration, "st", st)

    ETL(fake_client()).run("dwh.load_sales", "2026-01-01", "2026-01-02", "d", streamlit=True)

    assert any("Iterations  : 2" in text for text in st.writes)
    assert any("Function    : dwh.load_sales" in text for text in st.writes)
    last = st.placeholder.write.call_args_list[-1].args[0]
    assert "[2/2] [2026-01-02] [dwh.load_sales]" in last and "Prog.100.00%" in last


def test_run_multiple_reports_progress_to_streamlit(monkeypatch):
    st = FakeStreamlit()
    monkeypatch.setattr(integration, "st", st)

    ETL(fake_client()).run_multiple(["dwh.a", "dwh.b"], "2026-01-01", freq="d", streamlit=True)

    assert any("Functions   : ['dwh.a', 'dwh.b']" in text for text in st.writes)
    last = st.placeholder.write.call_args_list[-1].args[0]
    assert "[2/2] [2026-01-01] [dwh.b]" in last


@pytest.mark.parametrize("kwargs", [
    {"start_date": "2026-01-01", "stop_date": "2026-01-02", "freq": "d"},
    {"start_date": "2026-01-01", "freq": "d"},
    {"start_date": None, "stop_date": None, "freq": None, "dates": ["2026-01-01"]},
])
def test_date_range_reports_to_streamlit(monkeypatch, kwargs):
    st = FakeStreamlit()
    monkeypatch.setattr(integration, "st", st)

    ETL.generate_date_range(streamlit=True, **kwargs)

    assert len(st.writes) == 1 and "Iterations" in st.writes[0]


def test_streamlit_progress_needs_streamlit(monkeypatch):
    class Missing:
        def __getattr__(self, name):
            raise ImportError("streamlit=True needs Streamlit")

    monkeypatch.setattr(integration, "st", Missing())

    with pytest.raises(ImportError, match="needs Streamlit"):
        ETL(fake_client()).run("dwh.load_sales", "2026-01-01", freq="d", streamlit=True)


# ---------------------------------------------------------------------------------------------
# Date ranges (complements test_date_range.py)
# ---------------------------------------------------------------------------------------------
def test_weekly_range_keeps_one_date_every_seven_days():
    assert ETL.generate_date_range("2026-01-01", "2026-01-20", "w") == ["2026-01-01", "2026-01-08", "2026-01-15"]


def test_list_of_dates_can_be_sorted_recent_first():
    assert ETL.generate_date_range(None, None, None, dates=["2026-01-02", "2026-01-03", "2026-01-01"], reverse=True) == \
        ["2026-01-03", "2026-01-02", "2026-01-01"]


def test_list_of_dates_keeps_the_given_order():
    assert ETL.generate_date_range(None, None, None, dates=["2026-01-02", "2026-01-01"]) == ["2026-01-02", "2026-01-01"]


@pytest.mark.parametrize("freq", ["y", "q", "minute"])
def test_unknown_frequency_is_rejected(freq):
    with pytest.raises(NotImplementedError, match="Frequency not supported"):
        ETL.generate_date_range("2026-01-01", "2026-01-02", freq)


@pytest.mark.parametrize("kwargs", [
    {"start_date": "2026-01-01", "stop_date": "2026-01-02", "freq": None},          # no frequency
    {"start_date": None, "stop_date": None, "freq": None},                           # nothing
    {"start_date": "2026-01-01", "stop_date": "2026-01-02", "freq": "d", "dates": ["2026-01-01"]},  # both
])
def test_range_and_list_of_dates_are_exclusive(kwargs):
    with pytest.raises(AssertionError):
        ETL.generate_date_range(**kwargs)
