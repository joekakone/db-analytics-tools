"""
Table actions of the web UI (rename, change schema, truncate) on real servers: the statements
differ between PostgreSQL and SQL Server. See conftest.py for the environment variables.
"""
import uuid

from db_analytics_tools.webapp import DBAnalyticsUI


def tables(client):
    return set(client.get_tables(include_all=True)["full_tablename"])


def test_rename_move_and_truncate(make_client, engine):
    client = make_client()
    schema, other = ("public", f"dbat_s_{uuid.uuid4().hex[:8]}") if engine == "postgres" else ("dbo", f"dbat_s_{uuid.uuid4().hex[:8]}")
    name = f"dbat_test_{uuid.uuid4().hex[:12]}"
    client.execute(f"CREATE SCHEMA {other}")
    client.execute(f"CREATE TABLE {schema}.{name} (id int)")
    client.execute(f"INSERT INTO {schema}.{name} VALUES (1)")
    try:
        client.execute(DBAnalyticsUI.rename_table_sql(engine, f"{schema}.{name}", f"{name}_2"))
        assert f"{schema}.{name}_2" in tables(client)

        client.execute(DBAnalyticsUI.move_table_sql(engine, f"{schema}.{name}_2", other))
        assert f"{other}.{name}_2" in tables(client)

        client.execute(DBAnalyticsUI.truncate_table_sql(f"{other}.{name}_2"))
        assert client.read_sql(f"select count(*) as n from {other}.{name}_2")["n"].tolist() == [0]
    finally:
        for table in (f"{schema}.{name}", f"{schema}.{name}_2", f"{other}.{name}_2"):
            client.execute(f"DROP TABLE IF EXISTS {table}")
        client.execute(f"DROP SCHEMA {other}")
