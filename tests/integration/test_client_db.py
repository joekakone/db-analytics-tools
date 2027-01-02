"""
Client against a real PostgreSQL / SQL Server.
"""
import pandas as pd
import pytest

from db_analytics_tools import utils


def create_and_fill(client, table, n=3):
    client.execute(f"CREATE TABLE {table} (id INT, label VARCHAR(20))")
    values = ", ".join(f"({i}, 'row {i}')" for i in range(n))
    client.execute(f"INSERT INTO {table} (id, label) VALUES {values}")


def count(client, table):
    return int(client.read_sql(f"SELECT COUNT(*) AS n FROM {table}")["n"].iloc[0])


@pytest.mark.parametrize("keep_connection", [False, True])
def test_execute_then_read(make_client, table, keep_connection):
    client = make_client(keep_connection=keep_connection)

    create_and_fill(client, table)

    # Seen by the same client and by another connection: the inserts are committed
    assert count(client, table) == 3
    assert count(make_client(), table) == 3


@pytest.mark.parametrize("keep_connection", [False, True])
def test_read_by_chunks_after_execute(make_client, table, keep_connection):
    client = make_client(keep_connection=keep_connection)
    create_and_fill(client, table, n=10)

    chunks = list(client.read_sql(f"SELECT id FROM {table} ORDER BY id", chunksize=4))

    assert [len(chunk) for chunk in chunks] == [4, 4, 2]


def test_metadata_queries(make_client, table):
    client = make_client()
    create_and_fill(client, table)

    tables = client.get_tables()
    assert isinstance(tables, pd.DataFrame)
    assert table.split(".")[1] in set(tables.astype(str).stack())
    for method in (client.get_views, client.get_functions, client.get_roles, client.show_sessions):
        assert isinstance(method(), pd.DataFrame)


def test_sample_table(make_client, table):
    client = make_client()
    create_and_fill(client, table, n=5)

    assert len(client.sample_table(table, n=2)) == 2


def test_cancel_all_queries_keeps_the_current_session(make_client):
    client = make_client(keep_connection=True)

    client.cancel_all_queries()

    # The client's connections survived
    assert client.read_sql("SELECT 1 AS one")["one"].iloc[0] == 1
    client.execute("SELECT 1")


def test_dataframe_to_db_with_many_columns(make_client, table):
    # 30 columns x 1000 rows: more bind parameters than one statement accepts
    client = make_client()
    df = pd.DataFrame({f"c{i}": range(1000) for i in range(30)})

    utils.dataframe_to_db(df, client, table, if_exists="replace", chunksize=50000)

    assert count(client, table) == 1000


@pytest.mark.parametrize("if_exists, expected_rows", [("append", 4), ("truncate", 2), ("replace", 2)])
def test_dataframe_to_db_if_exists(make_client, table, if_exists, expected_rows):
    client = make_client()
    df = pd.DataFrame({"id": [1, 2], "label": ["a", "b"]})
    utils.dataframe_to_db(df, client, table, if_exists="replace")

    utils.dataframe_to_db(df, client, table, if_exists=if_exists)

    assert count(client, table) == expected_rows


def test_dataframe_to_db_fail_keeps_the_table(make_client, table):
    client = make_client()
    df = pd.DataFrame({"id": [1, 2]})
    utils.dataframe_to_db(df, client, table, if_exists="replace")

    with pytest.raises(ValueError):
        utils.dataframe_to_db(df, client, table, if_exists="fail")
    assert count(client, table) == 2


def test_kept_connection_survives_a_failed_statement(make_client, table):
    client = make_client(keep_connection=True)
    create_and_fill(client, table)

    with pytest.raises(Exception):
        client.execute(f"INSERT INTO {table} (id, missing_column) VALUES (1, 'x')")

    # Without a rollback, PostgreSQL refuses everything else: "current transaction is aborted"
    client.execute(f"INSERT INTO {table} (id, label) VALUES (99, 'after error')")
    assert count(make_client(), table) == 4


def session_id(client):
    query = "SELECT pg_backend_pid() AS id" if client.engine == "postgres" else "SELECT @@SPID AS id"
    client.cursor.execute(query)
    return int(client.cursor.fetchone()[0])


def test_cancel_query_terminates_another_session(make_client):
    victim = make_client(keep_connection=True)
    victim_id = session_id(victim)

    make_client().cancel_query(victim_id)

    with pytest.raises(Exception):
        victim.execute("SELECT 1")


def test_cancel_all_queries_terminates_the_other_sessions(make_client):
    other = make_client(keep_connection=True)
    client = make_client(keep_connection=True)

    client.cancel_all_queries()

    with pytest.raises(Exception):
        other.execute("SELECT 1")
    client.execute("SELECT 1")


def test_client_recovers_after_cancel_all_queries(make_client):
    """
    "Terminate all sessions" (cancel_all_queries) also kills the idle connections that the other
    clients keep in their pools: their next statements and queries must still work.
    """
    client = make_client()
    other = make_client(keep_connection=True)
    for _ in range(2):
        assert client.read_sql("SELECT 1 AS n")["n"].tolist() == [1]
        assert next(iter(client.read_sql("SELECT 1 AS n", chunksize=1)))["n"].tolist() == [1]
        client.execute("SELECT 1")
        other.cancel_all_queries()


def test_execute_with_autocommit(make_client, engine):
    client = make_client(keep_connection=True)
    statement = "VACUUM" if engine == "postgres" else "DBCC FREEPROCCACHE"  # refused inside a transaction (VACUUM)

    client.execute(statement, autocommit=True)
    client.execute("SELECT 1")  # back to transactional mode
    assert client.conn.autocommit is False
