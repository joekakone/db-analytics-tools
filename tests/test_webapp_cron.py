"""
Tests for the scheduler (cron) section of the web UI.
"""
from unittest import mock

import pytest
from streamlit.testing.v1 import AppTest

import db_analytics_tools.webapp as webapp


@pytest.fixture
def cron_manager(monkeypatch):
    # Serve the UI without a login page (the env variable is needed when authentication is mandatory)
    monkeypatch.setenv("DB_TOOLS_INSECURE_NO_AUTH", "1")
    with mock.patch.object(webapp, "CronManager") as manager_cls:
        manager_cls.return_value.read.return_value = webapp.pd.DataFrame()
        yield manager_cls


def run_app(config):
    config = {"auth_config": {"auth_enabled": False}, **config}
    script = (
        "from db_analytics_tools.webapp import DBAnalyticsUI\n"
        f"DBAnalyticsUI({config!r}).run()\n"
    )
    return AppTest.from_string(script, default_timeout=30).run()


@pytest.mark.parametrize("config", [{}, {"cron_enabled": False}, {"cron_enabled": "true"}])
def test_scheduler_is_disabled_by_default(cron_manager, config):
    app = run_app(config)

    assert not app.exception
    cron_manager.assert_not_called()
    assert any("scheduler is disabled" in info.value for info in app.info)


def test_scheduler_can_be_enabled(cron_manager):
    app = run_app({"cron_enabled": True})

    assert not app.exception
    cron_manager.assert_called_once()
    assert not any("scheduler is disabled" in info.value for info in app.info)


def schedule_job(app, command):
    inputs = {widget.label: widget for widget in app.text_input}
    inputs["Command to Schedule"].input(command)
    inputs["Cron Schedule"].input("0 2 * * *")
    inputs["Unique Job Comment (ID)"].input("daily")
    next(button for button in app.button if button.label == "Schedule Job").click()
    return app.run()


def test_scheduler_only_accepts_db_cli_commands(cron_manager):
    app = schedule_job(run_app({"cron_enabled": True}), "db_cli --freq d; rm -rf ~")

    assert not app.exception
    cron_manager.return_value.create.assert_not_called()
    assert any("shell operators" in error.value for error in app.error)


def test_scheduler_creates_db_cli_jobs(cron_manager):
    app = schedule_job(run_app({"cron_enabled": True}), "db_cli --freq d --functions prod.fn_a")

    assert not app.exception
    cron_manager.return_value.create.assert_called_once_with(
        "db_cli --freq d --functions prod.fn_a", "0 2 * * *", comment="daily"
    )
