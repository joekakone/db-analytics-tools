"""
Pipelines run in the background get their own database client.
"""
from db_analytics_tools import Client
from db_analytics_tools import webapp


def test_background_etl_uses_a_new_client_with_the_same_settings(monkeypatch):
    # Client() tests the connection when it is created: no database here
    monkeypatch.setattr(Client, "test_connection", lambda self, *args, **kwargs: None)
    monkeypatch.setattr(Client, "generate_uri", lambda self, *args, **kwargs: None)
    client = Client(host="db", port=5432, database="dwh", username="etl", password="pw",
                    engine="mssql", keep_connection=False, trust_server_certificate=True)

    etl = webapp.DBAnalyticsUI.background_etl(client)

    assert etl.client is not client
    for attribute in ("host", "port", "database", "username", "password", "engine", "keep_connection",
                      "trust_server_certificate"):
        assert getattr(etl.client, attribute) == getattr(client, attribute)
