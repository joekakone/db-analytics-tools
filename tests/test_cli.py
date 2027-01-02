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


def test_password_from_environment(monkeypatch, etl_mocks):
    client_cls, _ = etl_mocks
    monkeypatch.setenv("DB_PASSWORD", "from-env")

    run_cli(monkeypatch, *BASE_ARGS)

    assert client_cls.call_args.kwargs["password"] == "from-env"


def test_password_from_file(monkeypatch, tmp_path, etl_mocks):
    client_cls, _ = etl_mocks
    monkeypatch.setenv("DB_PASSWORD", "ignored")
    secret = tmp_path / "db_password"
    secret.write_text("from-file\n", encoding="utf-8")

    run_cli(monkeypatch, *BASE_ARGS, "--password-file", str(secret))

    assert client_cls.call_args.kwargs["password"] == "from-file"


def test_password_option_still_works_with_a_warning(monkeypatch, capsys, etl_mocks):
    client_cls, _ = etl_mocks

    run_cli(monkeypatch, *BASE_ARGS, "--password", "legacy")

    assert client_cls.call_args.kwargs["password"] == "legacy"
    assert "--password is deprecated" in capsys.readouterr().err


def test_missing_password_without_terminal_is_an_error(monkeypatch, capsys, etl_mocks):
    monkeypatch.delenv("DB_PASSWORD", raising=False)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: False, raising=False)

    with pytest.raises(SystemExit) as exit_info:
        run_cli(monkeypatch, *BASE_ARGS)

    assert exit_info.value.code == 2
    assert "DB_PASSWORD" in capsys.readouterr().err


def test_password_prompt_on_a_terminal(monkeypatch, etl_mocks):
    client_cls, _ = etl_mocks
    monkeypatch.delenv("DB_PASSWORD", raising=False)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: "typed")

    run_cli(monkeypatch, *BASE_ARGS)

    assert client_cls.call_args.kwargs["password"] == "typed"


@pytest.mark.parametrize("bad_args", [["--freq", "x"], ["--start", "three"]])
def test_invalid_arguments_are_rejected_before_connecting(monkeypatch, etl_mocks, bad_args):
    client_cls, _ = etl_mocks
    monkeypatch.setenv("DB_PASSWORD", "pw")

    with pytest.raises(SystemExit) as exit_info:
        run_cli(monkeypatch, *BASE_ARGS, *bad_args)

    assert exit_info.value.code == 2
    client_cls.assert_not_called()


def test_frequency_is_case_insensitive(monkeypatch, etl_mocks):
    _, etl_cls = etl_mocks
    monkeypatch.setenv("DB_PASSWORD", "pw")

    run_cli(monkeypatch, *BASE_ARGS, "--freq", "D")

    assert etl_cls.return_value.run_multiple.call_args.kwargs["freq"] == "d"


def test_compute_dates_rejects_unknown_frequency():
    with pytest.raises(ValueError, match="Invalid frequency"):
        cli.compute_dates("x", 3, 1)


@pytest.mark.parametrize("today, start, stop, expected", [
    ("2026-03-01", 1, 1, ("2026-02-01", "2026-02-01")),  # 30 days before was 2026-01-30
    ("2026-03-31", 1, 1, ("2026-02-28", "2026-02-28")),  # clamped to the end of February
    ("2026-12-22", 3, 1, ("2026-09-22", "2026-11-22")),
])
def test_monthly_offsets_use_calendar_months(today, start, stop, expected):
    import datetime
    assert cli.compute_dates("m", start, stop, today=datetime.date.fromisoformat(today)) == expected


def test_monthly_run_on_the_first_of_the_month_targets_last_month():
    import datetime
    start_date, stop_date = cli.compute_dates("m", 1, 1, today=datetime.date(2026, 3, 1))

    assert dbi.ETL.generate_date_range(start_date, stop_date, "m") == ["2026-02-01"]


def test_hourly_offsets_are_whole_hours():
    import datetime
    now = datetime.datetime(2026, 1, 1, 10, 37, 12)

    assert cli.compute_dates("h", 3, 1, now=now) == ("2026-01-01 07:00:00", "2026-01-01 09:00:00")


@pytest.mark.parametrize("extra, expected", [([], False), (["--trust-server-certificate"], True)])
def test_trust_server_certificate_option(monkeypatch, etl_mocks, extra, expected):
    client_cls, _ = etl_mocks
    monkeypatch.setenv("DB_PASSWORD", "pw")

    run_cli(monkeypatch, *BASE_ARGS, *extra)

    assert client_cls.call_args.kwargs["trust_server_certificate"] is expected


def test_weekly_offsets_are_whole_weeks():
    import datetime

    assert cli.compute_dates("w", 3, 1, today=datetime.date(2026, 1, 22)) == ("2026-01-01", "2026-01-15")
