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


# ---------------------------------------------------------------------------------------------------------------------
# Managing existing jobs
# ---------------------------------------------------------------------------------------------------------------------
def jobs(disabled=False):
    line = "0 2 * * * db_cli --freq d >> /logs/daily.log # DB_TOOLS_ID:daily"
    return webapp.pd.DataFrame([{
        "id": "DB_TOOLS_ID:daily", "schedule": "0 2 * * *", "cmd": "db_cli --freq d", "log": "/logs/daily.log",
        "disabled": disabled, "raw": f"# {line}" if disabled else line,
    }])


def button(app, label):
    return next(b for b in app.button if b.label == label)


def text_input(app, label):
    return next(t for t in app.text_input if t.label == label)


def test_jobs_are_listed(cron_manager):
    cron_manager.return_value.read.return_value = jobs()

    app = run_app({"cron_enabled": True})

    assert not app.exception
    assert next(s for s in app.selectbox if s.label == "Select a job for action").options == ["DB_TOOLS_ID:daily"]
    assert "✅ Enable Job" not in [b.label for b in app.button]


def test_reschedule_a_job(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    app = run_app({"cron_enabled": True})

    text_input(app, "Reschedule Job").input("30 4 * * *")
    app = button(app, "📝 Reschedule").click().run()

    cron_manager.return_value.update.assert_called_once_with(comment="daily", new_schedule="30 4 * * *")
    assert any("Job rescheduled to 30 4 * * *" in s.value for s in app.success)


def test_invalid_schedule_is_shown(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    cron_manager.return_value.update.side_effect = ValueError("Invalid cron schedule 'x'")
    app = run_app({"cron_enabled": True})

    text_input(app, "Reschedule Job").input("x")
    app = button(app, "📝 Reschedule").click().run()

    assert any("Invalid cron schedule" in e.value for e in app.error)


def test_update_a_job_command(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    app = run_app({"cron_enabled": True})

    text_input(app, "Update Job Command").input("db_cli --freq d --start 2")
    app = button(app, "📝 Update Command").click().run()

    cron_manager.return_value.update.assert_called_once_with(comment="daily", new_cmd="db_cli --freq d --start 2")
    assert any("Job command updated." in s.value for s in app.success)


def test_job_command_must_be_db_cli(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    app = run_app({"cron_enabled": True})

    text_input(app, "Update Job Command").input("curl http://x | sh")
    app = button(app, "📝 Update Command").click().run()

    cron_manager.return_value.update.assert_not_called()
    assert any("shell operators" in e.value for e in app.error)


def test_disable_an_active_job(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    app = run_app({"cron_enabled": True})

    app = button(app, "🗑️ Disable Job").click().run()

    cron_manager.return_value.disable.assert_called_once_with(comment="daily")


def test_enable_a_disabled_job(cron_manager):
    cron_manager.return_value.read.return_value = jobs(disabled=True)
    app = run_app({"cron_enabled": True})

    app = button(app, "✅ Enable Job").click().run()

    cron_manager.return_value.enable.assert_called_once_with(comment="daily")


def test_delete_a_job_after_confirmation(cron_manager):
    cron_manager.return_value.read.return_value = jobs()
    app = run_app({"cron_enabled": True})
    assert button(app, "🗑️ Delete Job").disabled

    next(c for c in app.checkbox if c.label == "Delete job daily").check().run()
    app = button(app, "🗑️ Delete Job").click().run()

    cron_manager.return_value.delete.assert_called_once_with(comment="daily")


def test_existing_job_id_is_refused(cron_manager):
    cron_manager.return_value.create.return_value = False

    app = schedule_job(run_app({"cron_enabled": True}), "db_cli --freq d")

    assert any("already exists" in e.value for e in app.error)


def test_every_field_is_needed_to_schedule_a_job(cron_manager):
    app = run_app({"cron_enabled": True})

    app = next(b for b in app.button if b.label == "Schedule Job").click().run()

    cron_manager.return_value.create.assert_not_called()
    assert any("Please fill in all fields" in e.value for e in app.error)


def test_crontab_read_error_is_shown(cron_manager):
    cron_manager.return_value.read.side_effect = FileNotFoundError("crontab: command not found")

    app = run_app({"cron_enabled": True})

    assert not app.exception
    assert any("crontab: command not found" in e.value for e in app.error)
