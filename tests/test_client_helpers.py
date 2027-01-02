"""
Tests for the rest of db_analytics_tools.utils: SQL Server driver selection, unsupported engines,
verbose output, locked sessions, client factories, configuration files and the transfer helpers
(csv_to_db, db_to_db, db_to_csv, truncate_table) on SQLite.
"""
import json
import sqlite3
import sys
import types

import pandas as pd
import psycopg2
import pytest
import sqlalchemy

import db_analytics_tools.utils as utils
from db_analytics_tools.utils import Client


@pytest.fixture
def sqlite_backend(tmp_path, monkeypatch):
    """Every Client connection (DB-API and SQLAlchemy) goes to one SQLite file with a 'sales' table."""
    db_file = tmp_path / "warehouse.db"
    with sqlite3.connect(db_file) as conn:
        conn.execute("create table sales (region text, amount int)")
        conn.executemany("insert into sales values (?, ?)", [("north", 1), ("south", 2), ("east", 3)])

    monkeypatch.setattr(psycopg2, "connect", lambda **kwargs: sqlite3.connect(db_file))
    monkeypatch.setattr(utils, "create_engine", lambda uri, **kwargs: sqlalchemy.create_engine(f"sqlite:///{db_file}"))

    def rows(sql):
        with sqlite3.connect(db_file) as conn:
            return conn.execute(sql).fetchall()

    return rows


def make_client(keep_connection=False):
    client = Client("localhost", 5432, "warehouse", "user", "pw", engine="postgres", keep_connection=keep_connection)
    # pandas builds its own engine from a URI string: read and write through the SQLite engine instead
    client.uri = client._sa_engine
    return client


def bare_client(engine):
    """A Client without a connection, for code that fails before using it."""
    client = Client.__new__(Client)
    client.engine = engine
    client.host, client.port, client.database = "localhost", 1, "db"
    client.username, client.password, client.trust_server_certificate = "user", "pw", False
    client.keep_connection = False
    client.conn = client.cursor = None
    return client


# ---------------------------------------------------------------------------------------------
# SQL Server driver selection (pyodbc is faked)
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def fake_pyodbc(monkeypatch):
    module = types.SimpleNamespace(installed=[], failing=set(), attempts=[])
    module.drivers = lambda: list(module.installed)

    def connect(connection_string):
        driver = connection_string.split("}", 1)[0].split("{", 1)[1]
        module.attempts.append(driver)
        if driver in module.failing:
            raise RuntimeError(f"[{driver}] login timeout")
        return types.SimpleNamespace(cursor=lambda: "cursor")

    module.connect = connect
    monkeypatch.setitem(sys.modules, "pyodbc", module)
    return module


def mssql_client():
    return bare_client("mssql")


def test_sql_server_drivers_are_tried_in_order(fake_pyodbc, capsys):
    fake_pyodbc.installed = ["SQL Server", "ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server"]
    fake_pyodbc.failing = {"ODBC Driver 17 for SQL Server"}
    client = mssql_client()

    client.connect(verbose=1)

    assert fake_pyodbc.attempts == ["ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server"]
    assert client.driver == "ODBC Driver 18 for SQL Server"
    assert client.cursor == "cursor"
    assert "Successfully connected using driver: ODBC Driver 18 for SQL Server" in capsys.readouterr().out


def test_odbc_pooling_is_off_before_connecting(fake_pyodbc):
    """SQLAlchemy pools the connections: ODBC pooling would hand out sessions killed meanwhile."""
    fake_pyodbc.installed = ["ODBC Driver 18 for SQL Server"]
    fake_pyodbc.pooling = True
    seen = []
    connect = fake_pyodbc.connect
    fake_pyodbc.connect = lambda connection_string: (seen.append(fake_pyodbc.pooling), connect(connection_string))[1]

    mssql_client().connect()

    assert seen == [False]


def test_no_sql_server_driver(fake_pyodbc):
    fake_pyodbc.installed = ["SQL Server", "PostgreSQL Unicode"]

    with pytest.raises(ValueError, match="No compatible ODBC driver"):
        mssql_client().connect()


def test_every_sql_server_driver_fails(fake_pyodbc):
    fake_pyodbc.installed = ["ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server"]
    fake_pyodbc.failing = set(fake_pyodbc.installed)

    with pytest.raises(RuntimeError, match=r"Last error: \[ODBC Driver 18 for SQL Server\] login timeout"):
        mssql_client().connect()


# ---------------------------------------------------------------------------------------------
# Unsupported engines
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("call", [
    lambda c: c.connect(),
    lambda c: c.generate_uri(),
    lambda c: c.sample_table("sales"),
    lambda c: c.cancel_all_queries(),
    lambda c: c.cancel_query(12),
    lambda c: utils.truncate_table(c, "sales", "truncate"),
], ids=["connect", "generate_uri", "sample_table", "cancel_all_queries", "cancel_query", "truncate_table"])
def test_unsupported_engine(call):
    with pytest.raises(NotImplementedError):
        call(bare_client("oracle"))


def test_unsupported_engine_at_creation():
    with pytest.raises(ConnectionError, match="Engine not supported"):
        Client("localhost", 1521, "orcl", "user", "pw", engine="oracle")


# ---------------------------------------------------------------------------------------------
# Verbose output
# ---------------------------------------------------------------------------------------------
def test_verbose_output(sqlite_backend, capsys):
    client = make_client(keep_connection=True)

    client.connect(verbose=1)
    client.execute("insert into sales values ('west', 4)", verbose=1)
    client.read_sql("select * from sales", verbose=1)
    client.close(verbose=1)

    out = capsys.readouterr().out
    assert "Connection established successfully !" in out
    assert out.count("Execution time:") == 2
    assert "Connection closed successfully!" in out


def test_quiet_by_default(sqlite_backend, capsys):
    client = make_client()
    capsys.readouterr()  # Creating a client tests the connection and says so

    client.execute("insert into sales values ('west', 4)")
    client.read_sql("select * from sales")
    client.close()

    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("method", ["grant", "revoke"])
def test_grant_and_revoke_verbose(method, monkeypatch, capsys):
    client = bare_client("postgres")
    queries = []
    monkeypatch.setattr(client, "_run", queries.append, raising=False)

    getattr(client, method)("sales", "bob", "select", verbose=1)

    assert len(queries) == 1
    assert "Execution time:" in capsys.readouterr().out


# ---------------------------------------------------------------------------------------------
# Locked sessions
# ---------------------------------------------------------------------------------------------
def test_cancel_locked_queries_cancels_the_waiting_sessions(monkeypatch, capsys):
    client = bare_client("postgres")
    sessions = pd.DataFrame({
        "session_id": [11, 12, 13],
        "waiting": [True, False, True],
        "query": ["update sales set amount = 0 where region = 'north'", "select 1", "delete from sales"],
    })
    cancelled = []
    monkeypatch.setattr(client, "show_sessions", lambda: sessions, raising=False)
    monkeypatch.setattr(client, "cancel_query", lambda session_id, verbose=0: cancelled.append(session_id), raising=False)

    client.cancel_locked_queries()

    assert cancelled == [11, 13]
    out = capsys.readouterr().out
    assert "Canceling session ID: 11 ... 'update sales set amount ='" in out
    assert out.count("Canceled !") == 2


# ---------------------------------------------------------------------------------------------
# Client factories and configuration files
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def created(monkeypatch):
    calls = []
    monkeypatch.setattr(utils, "Client", lambda **kwargs: calls.append(kwargs) or "client")
    return calls


def test_create_client(created):
    assert utils.create_client("db", 5432, "dwh", "etl", "pw", "postgres", True, trust_server_certificate=True) == "client"

    assert created == [{"host": "db", "port": 5432, "database": "dwh", "username": "etl", "password": "pw",
                        "engine": "postgres", "keep_connection": True, "trust_server_certificate": True}]


def test_create_client_from_config_with_defaults(created):
    utils.create_client_from_config({"host": "db", "port": 1433, "database": "dwh", "username": "etl",
                                     "password": "pw", "engine": "mssql"})

    assert created[0]["keep_connection"] is False
    assert created[0]["trust_server_certificate"] is False
    assert created[0]["engine"] == "mssql"


def test_create_client_from_config(created):
    utils.create_client_from_config({"host": "db", "port": 1433, "database": "dwh", "username": "etl",
                                     "password": "pw", "engine": "mssql", "keep_connection": True,
                                     "trust_server_certificate": True, "name": "ignored"})

    assert created[0]["keep_connection"] is True and created[0]["trust_server_certificate"] is True
    assert "name" not in created[0]


def test_get_config(tmp_path):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"database_instances": [{"name": "dwh", "port": 5432}]}))

    assert utils.get_config(str(path)) == {"database_instances": [{"name": "dwh", "port": 5432}]}


def test_get_config_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        utils.get_config(str(tmp_path / "missing.json"))


# ---------------------------------------------------------------------------------------------
# truncate_table
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("if_exists", ["append", "replace", "fail"])
def test_truncate_table_passes_other_modes_through(if_exists):
    assert utils.truncate_table(bare_client("postgres"), "sales", if_exists) == if_exists


@pytest.mark.parametrize("engine, expected", [("postgres", 'TRUNCATE TABLE dwh."Sales 2026";'),
                                              ("mssql", "TRUNCATE TABLE dwh.[Sales 2026];")])
def test_truncate_table_then_append(engine, expected):
    client = bare_client(engine)
    queries = []
    client.execute = lambda query: queries.append(query)

    assert utils.truncate_table(client, "dwh.Sales 2026", "truncate") == "append"
    assert queries == [expected]


def test_truncate_table_error_names_the_table():
    client = bare_client("postgres")

    def execute(query):
        raise RuntimeError('relation "dwh.sales" does not exist')

    client.execute = execute

    with pytest.raises(Exception, match="Failed to truncate table dwh.sales.*does not exist"):
        utils.truncate_table(client, "dwh.sales", "truncate")


# ---------------------------------------------------------------------------------------------
# Transfers on SQLite
# ---------------------------------------------------------------------------------------------
def test_csv_to_db(sqlite_backend, tmp_path, capsys):
    csv = tmp_path / "sales.csv"
    csv.write_text("region;amount\nwest;4\nnorth;5\n", encoding="utf-8")

    utils.csv_to_db(str(csv), make_client(), "sales", verbose=1)

    assert sqlite_backend("select region, amount from sales where amount > 3 order by amount") == [("west", 4), ("north", 5)]
    assert "Execution time:" in capsys.readouterr().out


def test_csv_to_db_with_another_separator_and_replace(sqlite_backend, tmp_path):
    csv = tmp_path / "sales.csv"
    csv.write_text("region,amount\nwest,4\n", encoding="utf-8")

    utils.csv_to_db(str(csv), make_client(), "sales", sep=",", if_exists="replace")

    assert sqlite_backend("select region, amount from sales") == [("west", 4)]


@pytest.fixture
def destination(sqlite_backend, tmp_path):
    """A client writing to another SQLite file (SQLite locks a file read by chunks while it is written)."""
    client = make_client()
    client.uri = sqlalchemy.create_engine(f"sqlite:///{tmp_path / 'destination.db'}")

    def rows(sql):
        with client.uri.connect() as connection:
            return connection.exec_driver_sql(sql).fetchall()

    client.rows = rows
    return client


@pytest.mark.parametrize("chunksize", [None, 2])
def test_db_to_db(destination, chunksize, capsys):
    utils.db_to_db("select * from sales", make_client(), destination, "sales_copy", chunksize=chunksize, verbose=1)

    assert destination.rows("select region, amount from sales_copy order by amount") == [("north", 1), ("south", 2), ("east", 3)]
    out = capsys.readouterr().out
    assert "Execution time:" in out
    assert ("Progression : 3 lines" in out) is bool(chunksize)


def test_db_to_db_replace_applies_to_the_first_chunk_only(destination):
    source = make_client()
    utils.db_to_db("select * from sales", source, destination, "sales_copy")

    utils.db_to_db("select * from sales", source, destination, "sales_copy", if_exists="replace", chunksize=1)

    assert len(destination.rows("select * from sales_copy")) == 3


def test_db_to_csv_by_chunks_reports_progress(sqlite_backend, tmp_path, capsys):
    output = tmp_path / "sales.csv"

    utils.db_to_csv("select * from sales order by amount", make_client(), str(output), chunksize=2, verbose=1)

    assert output.read_text(encoding="utf-8").splitlines() == ["region;amount", "north;1", "south;2", "east;3"]
    out = capsys.readouterr().out
    assert "Step : 000" in out and "Step : 001" in out and "Progression : 3 lines" in out


def test_dataframe_to_csv_appends_without_header(tmp_path, capsys):
    output = tmp_path / "out.csv"
    frame = pd.DataFrame({"a": [1], "b": ["é"]})

    utils.dataframe_to_csv(frame, str(output))
    utils.dataframe_to_csv(frame, str(output), mode="a", header=False, sep="|", verbose=1)

    assert output.read_text(encoding="utf-8").splitlines() == ["a;b", "1;é", "1|é"]
    assert "Execution time:" in capsys.readouterr().out
