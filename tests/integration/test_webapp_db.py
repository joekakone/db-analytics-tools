"""
The database pages of the web UI, connected to real servers: the metadata queries must return
the columns the pages use. See conftest.py for the environment variables.
"""
from streamlit.testing.v1 import AppTest

import db_analytics_tools.webapp as webapp
from db_analytics_tools.integration import ETL


def ui_app(config):
    from db_analytics_tools.webapp import DBAnalyticsUI

    DBAnalyticsUI(config).run()


def test_database_pages(make_client, table, monkeypatch):
    monkeypatch.setenv(webapp.INSECURE_NO_AUTH_ENV, "1")
    client = make_client(keep_connection=True)
    client.execute(f"CREATE TABLE {table} (id int, name varchar(20))")
    client.execute(f"INSERT INTO {table} VALUES (1, 'a')")
    app = AppTest.from_function(ui_app, args=({"auth_config": {"auth_enabled": False}},), default_timeout=120)
    app.session_state["current_client"] = client
    app.session_state["etl"] = ETL(client)
    app.session_state["pipelines"] = {}
    app.session_state["current_server_name"] = "test"
    app.session_state["active_module"] = "DB"

    app.run()

    assert not app.exception, app.exception
    metrics = {metric.label: int(metric.value) for metric in app.metric}
    assert metrics["Total Tables"] >= 1 and metrics["Total Sessions"] >= 1
    tables = app.session_state["db_metadatas"]["tables"]
    assert table in set(tables["full_tablename"])

    # Preview the table, then query it from the console
    next(s for s in app.selectbox if s.label == "Select a table for action").set_value(table)
    app.run()
    next(b for b in app.button if b.label == "👀 Show Preview").click().run()
    assert app.session_state["table_preview_df"]["id"].tolist() == [1]

    app.text_area[0].input(f"select id, name from {table}")
    next(b for b in app.button if b.label == "Run query").click().run()
    assert not app.exception, app.exception
    assert app.session_state["query_result_df_cached"]["name"].tolist() == ["a"]
