"""
Tests for the db_cli command (database client and ETL are mocked).
"""
import sys
from unittest import mock

import pytest

import db_analytics_tools
import db_analytics_tools.cli as cli
import db_analytics_tools.integration as dbi


BASE_ARGS = ["db_cli", "--engine", "postgres", "--host", "dbhost", "--port", "5432", "--database", "dwh",
             "--username", "etl_user", "--start", "3", "--stop", "1", "--freq", "d",
             "--functions", "prod.fn_a", "prod.fn_b"]


@pytest.fixture
def etl_mocks(monkeypatch):
    client_cls = mock.Mock(name="Client")
    etl_cls = mock.Mock(name="ETL")
    monkeypatch.setattr(db_analytics_tools, "Client", client_cls)
    monkeypatch.setattr(dbi, "ETL", etl_cls)
    return client_cls, etl_cls


def run_cli(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", list(args))
    cli.main()


def test_runs_the_pipelines_in_process(monkeypatch, etl_mocks):
    client_cls, etl_cls = etl_mocks
    password = "pa'ss\"word; import os"  # quotes and code-like text must not matter

    with mock.patch("subprocess.run") as subprocess_run:
        run_cli(monkeypatch, *BASE_ARGS, "--password", password)

    subprocess_run.assert_not_called()
    assert client_cls.call_args.kwargs["password"] == password
    etl_cls.return_value.run_multiple.assert_called_once()
    kwargs = etl_cls.return_value.run_multiple.call_args.kwargs
    assert kwargs["functions"] == ["prod.fn_a", "prod.fn_b"]
    assert kwargs["start_date"] < kwargs["stop_date"]
