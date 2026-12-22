"""
Connection lifecycle of db_analytics_tools.utils.Client.

psycopg2.connect (DBAPI side) and create_engine (SQLAlchemy side) are redirected to
the same SQLite database file, so the tests run without a PostgreSQL server while
exercising the real Client code paths.
"""
import sqlite3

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
