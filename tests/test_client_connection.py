"""
Connection lifecycle of db_analytics_tools.utils.Client.

psycopg2.connect (DBAPI side) and create_engine (SQLAlchemy side) are redirected to
the same SQLite database file, so the tests run without a PostgreSQL server while
exercising the real Client code paths.
"""
import sqlite3
import sys
from unittest import mock

import psycopg2
import pytest
import sqlalchemy

import db_analytics_tools.utils as utils


@pytest.fixture
def sqlite_backend(tmp_path, monkeypatch):
    db_file = tmp_path / "warehouse.db"
    with sqlite3.connect(db_file) as conn:
        conn.execute("create table sales (amount int)")

    monkeypatch.setattr(psycopg2, "connect", lambda **kwargs: sqlite3.connect(db_file))
    monkeypatch.setattr(utils, "create_engine", lambda uri, **kwargs: sqlalchemy.create_engine(f"sqlite:///{db_file}"))

    def count_rows():
        with sqlite3.connect(db_file) as conn:
            return conn.execute("select count(*) from sales").fetchone()[0]

    return count_rows


def make_client(keep_connection):
    return utils.Client("localhost", 5432, "warehouse", "user", "pw", engine="postgres",
                        keep_connection=keep_connection)


def test_execute_commits_with_keep_connection(sqlite_backend):
    client = make_client(keep_connection=True)

    client.execute("insert into sales values (1)")

    assert sqlite_backend() == 1
    client.close()


def test_execute_commits_without_keep_connection(sqlite_backend):
    client = make_client(keep_connection=False)

    client.execute("insert into sales values (1)")

    assert sqlite_backend() == 1


@pytest.mark.parametrize("keep_connection", [True, False])
def test_chunked_read_works_after_execute(sqlite_backend, keep_connection):
    client = make_client(keep_connection=keep_connection)
    client.execute("insert into sales values (1)")
    client.execute("insert into sales values (2)")

    chunks = list(client.read_sql("select amount from sales order by amount", chunksize=1))

    assert [chunk["amount"].tolist() for chunk in chunks] == [[1], [2]]


class RecordingConnection:
    """A sqlite3 connection that records rollback() and close() calls."""

    def __init__(self, conn, calls):
        self._conn, self._calls = conn, calls

    def __getattr__(self, name):
        if name in ("rollback", "close", "commit"):
            self._calls.append(name)
        return getattr(self._conn, name)


@pytest.fixture
def recorded_calls(sqlite_backend, tmp_path, monkeypatch):
    calls = []
    connect = psycopg2.connect
    monkeypatch.setattr(psycopg2, "connect", lambda **kwargs: RecordingConnection(connect(**kwargs), calls))
    return calls


@pytest.mark.parametrize("keep_connection", [False, True])
def test_failed_statement_is_rolled_back(recorded_calls, keep_connection):
    client = make_client(keep_connection=keep_connection)
    recorded_calls.clear()

    with pytest.raises(sqlite3.OperationalError):
        client.execute("insert into missing_table values (1)")

    assert "rollback" in recorded_calls
    assert "commit" not in recorded_calls
    # The client is still usable
    client.execute("insert into sales values (1)")


def test_connection_is_closed_after_a_failed_statement(recorded_calls):
    client = make_client(keep_connection=False)
    recorded_calls.clear()

    with pytest.raises(sqlite3.OperationalError):
        client.execute("insert into missing_table values (1)")

    assert recorded_calls[-1] == "close"


def test_execute_binds_parameters(sqlite_backend):
    client = make_client(keep_connection=False)

    client.execute("insert into sales values (?)", params=(42,))

    assert sqlite_backend() == 1


def test_context_manager_closes_every_connection(sqlite_backend):
    with make_client(keep_connection=True) as client:
        client.execute("insert into sales values (1)")
        list(client.read_sql("select amount from sales", chunksize=10))
        assert client.conn is not None

    assert client.conn is None


@pytest.mark.parametrize("keep_connection", [False, True])
def test_client_can_be_closed_twice_and_reused(sqlite_backend, keep_connection):
    client = make_client(keep_connection=keep_connection)
    client.close()
    client.close()

    client.execute("insert into sales values (1)")
    assert [len(chunk) for chunk in client.read_sql("select amount from sales", chunksize=10)] == [1]
    assert sqlite_backend() == 1


def test_no_connection_is_left_open_without_keep_connection(sqlite_backend):
    client = make_client(keep_connection=False)
    client.execute("insert into sales values (1)")

    assert client.conn is None
    assert client._sa_engine.pool.checkedout() == 0


def test_connection_error_gives_the_cause(monkeypatch):
    def refuse(**kwargs):
        raise psycopg2.OperationalError("password authentication failed for user \"user\"")
    monkeypatch.setattr(psycopg2, "connect", refuse)

    with pytest.raises(ConnectionError, match="password authentication failed") as error:
        make_client(keep_connection=False)

    assert "localhost:5432" in str(error.value)
    assert "pw" not in str(error.value).replace("password", "")


class FakePyodbc:
    """Records the ODBC connection strings."""

    def __init__(self):
        self.connection_strings = []

    def drivers(self):
        return ["ODBC Driver 18 for SQL Server"]

    def connect(self, connection_string):
        self.connection_strings.append(connection_string)
        return mock.MagicMock()


@pytest.mark.parametrize("trust, expected", [(None, False), (False, False), (True, True), ("yes", False)])
def test_sql_server_certificate_is_validated_by_default(monkeypatch, trust, expected):
    fake = FakePyodbc()
    monkeypatch.setitem(sys.modules, "pyodbc", fake)
    monkeypatch.setattr(utils.Client, "generate_uri", lambda self: None)
    kwargs = {} if trust is None else {"trust_server_certificate": trust}

    utils.Client("sqlserver", 1433, "dwh", "user", "pw", engine="mssql", **kwargs)

    assert ("TrustServerCertificate=yes" in fake.connection_strings[0]) is expected


def test_db_to_csv_writes_one_header_in_utf8(sqlite_backend, tmp_path):
    client = make_client(keep_connection=False)
    client.execute("create table labels (label text)")
    for label in ("Lomé", "Kara", "Sokodé", "Atakpamé", "Dapaong"):
        client.execute("insert into labels values (?)", params=(label,))
    output = tmp_path / "labels.csv"

    utils.db_to_csv("select label from labels", client, str(output), chunksize=2)

    assert output.read_text(encoding="utf-8").splitlines() == ["label", "Lomé", "Kara", "Sokodé", "Atakpamé", "Dapaong"]


def test_chunked_read_releases_its_connection(sqlite_backend):
    client = make_client(keep_connection=True)
    client.execute("insert into sales values (1)")

    chunks = client.read_sql("select amount from sales", chunksize=1)
    next(chunks)
    assert client._sa_engine.pool.checkedout() == 1  # Open while the result is being read
    list(chunks)

    assert client._sa_engine.pool.checkedout() == 0
