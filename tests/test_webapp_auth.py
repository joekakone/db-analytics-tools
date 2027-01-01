"""
The UI must not be served without authentication unless explicitly started with --insecure-no-auth.
"""
import json
import sys
from unittest import mock

import pytest
from streamlit.testing.v1 import AppTest

import db_analytics_tools.webapp as webapp


AUTH_DISABLED = {"auth_config": {"auth_enabled": False}}
AUTH_ENABLED = {"auth_config": {"auth_enabled": True, "secret_answer": "answer", "allowed_users": ["alice"]}}


# ---------------------------------------------------------------------------------------------------------------------
# check_auth_config
# ---------------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("config", [AUTH_DISABLED, {}, {"auth_config": {}}])
def test_disabled_auth_is_refused_by_default(config):
    errors = webapp.check_auth_config(config)

    assert len(errors) == 1
    assert "--insecure-no-auth" in errors[0]


def test_disabled_auth_is_accepted_with_insecure_no_auth():
    assert webapp.check_auth_config(AUTH_DISABLED, allow_no_auth=True) == []


def test_enabled_auth_is_accepted():
    assert webapp.check_auth_config(AUTH_ENABLED) == []


@pytest.mark.parametrize("auth_config, expected", [
    ({"auth_enabled": True, "allowed_users": ["alice"]}, "secret_answer"),
    ({"auth_enabled": True, "secret_answer": "  ", "allowed_users": ["alice"]}, "secret_answer"),
    ({"auth_enabled": True, "secret_answer": "answer"}, "allowed_users"),
    ({"auth_enabled": True, "secret_answer": "answer", "allowed_users": []}, "allowed_users"),
    ({"auth_enabled": True, "secret_answer": "answer", "allowed_users": [""]}, "allowed_users"),
])
def test_enabled_auth_requires_an_answer_and_users(auth_config, expected):
    errors = webapp.check_auth_config({"auth_config": auth_config})

    assert len(errors) == 1
    assert expected in errors[0]


def test_legacy_enabled_key_is_rejected():
    errors = webapp.check_auth_config({"auth_config": {"enabled": True, "secret_answer": "a", "allowed_users": ["u"]}})

    assert errors == ['auth_config.enabled is not a supported key: rename it to "auth_enabled".']


@pytest.mark.parametrize("value", ["true", "yes", 1, None])
def test_auth_enabled_must_be_a_boolean(value):
    errors = webapp.check_auth_config({"auth_config": {"auth_enabled": value}}, allow_no_auth=True)

    assert len(errors) == 1
    assert "JSON boolean" in errors[0]


def test_unknown_keys_only_warn(caplog):
    config = {"auth_config": dict(AUTH_ENABLED["auth_config"], admin_users=["alice"])}

    assert webapp.check_auth_config(config) == []
    assert "admin_users" in caplog.text


# ---------------------------------------------------------------------------------------------------------------------
# db_tools start (main)
# ---------------------------------------------------------------------------------------------------------------------
def run_main(tmp_path, monkeypatch, config, *extra_args):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["db_tools", "start", "--config", str(config_file), *extra_args])
    monkeypatch.delenv(webapp.INSECURE_NO_AUTH_ENV, raising=False)
    with mock.patch.object(webapp.subprocess, "run") as run:
        webapp.main()
    return run


def test_main_refuses_to_start_without_auth(tmp_path, monkeypatch, capsys):
    with pytest.raises(SystemExit) as exit_info:
        run_main(tmp_path, monkeypatch, AUTH_DISABLED)

    assert exit_info.value.code == 2
    assert "--insecure-no-auth" in capsys.readouterr().err


def test_main_starts_without_auth_with_the_flag(tmp_path, monkeypatch):
    run = run_main(tmp_path, monkeypatch, AUTH_DISABLED, "--insecure-no-auth")

    run.assert_called_once()
    assert run.call_args.kwargs["env"][webapp.INSECURE_NO_AUTH_ENV] == "1"


def test_main_starts_with_auth_enabled(tmp_path, monkeypatch):
    run = run_main(tmp_path, monkeypatch, AUTH_ENABLED)

    run.assert_called_once()
    assert webapp.INSECURE_NO_AUTH_ENV not in run.call_args.kwargs["env"]


# ---------------------------------------------------------------------------------------------------------------------
# Streamlit app (defense in depth: the app re-checks the configuration)
# ---------------------------------------------------------------------------------------------------------------------
def run_app(config):
    script = (
        "from db_analytics_tools.webapp import DBAnalyticsUI\n"
        f"DBAnalyticsUI({config!r}).run()\n"
    )
    return AppTest.from_string(script, default_timeout=30).run()


def test_app_refuses_to_serve_without_auth(monkeypatch):
    monkeypatch.delenv(webapp.INSECURE_NO_AUTH_ENV, raising=False)

    app = run_app(AUTH_DISABLED)

    assert any("--insecure-no-auth" in error.value for error in app.error)
    assert len(app.sidebar.button) == 0  # nothing of the UI is rendered


def test_app_serves_guest_mode_with_insecure_no_auth(monkeypatch):
    monkeypatch.setenv(webapp.INSECURE_NO_AUTH_ENV, "1")

    app = run_app(AUTH_DISABLED)

    # (Other errors may come from the environment, e.g. no crontab binary on Windows.)
    assert not any("--insecure-no-auth" in error.value for error in app.error)
    assert any("full access" in warning.value for warning in app.warning)


def test_app_shows_login_form_when_auth_is_enabled(monkeypatch):
    monkeypatch.delenv(webapp.INSECURE_NO_AUTH_ENV, raising=False)

    app = run_app(AUTH_ENABLED)

    assert not app.error
    assert [button.label for button in app.button] == ["Login"]


# ---------------------------------------------------------------------------------------------------------------------
# Login form
# ---------------------------------------------------------------------------------------------------------------------
def login(app, user, answer):
    app.text_input[0].input(user)
    app.text_input[1].input(answer)
    app.checkbox[0].check()
    return app.button[0].click().run()


@pytest.mark.parametrize("user, answer, accepted", [
    ("alice", "answer", True),
    ("alice", "ANSWER", True),   # answers are case-insensitive
    ("alice", "wrong", False),
    ("mallory", "answer", False),
])
def test_login(monkeypatch, user, answer, accepted):
    monkeypatch.delenv(webapp.INSECURE_NO_AUTH_ENV, raising=False)
    app = run_app(AUTH_ENABLED)

    app = login(app, user, answer)

    assert app.session_state["auth_status"] is accepted


def test_answer_is_compared_in_constant_time():
    with mock.patch.object(webapp.hmac, "compare_digest", return_value=True) as compare:
        assert webapp.secret_answer_matches("Answer", "answer")
    compare.assert_called_once_with(b"answer", b"answer")


def test_main_listens_on_localhost_by_default(tmp_path, monkeypatch):
    run = run_main(tmp_path, monkeypatch, AUTH_ENABLED)

    command = run.call_args.args[0]
    assert command[command.index("--server.address") + 1] == "127.0.0.1"


def test_user_name_and_logo_are_html_escaped(monkeypatch):
    monkeypatch.setenv(webapp.INSECURE_NO_AUTH_ENV, "1")
    config = dict(AUTH_DISABLED, app_logo='x.png" onerror="alert(1)')

    app = run_app(config)

    sidebar_html = " ".join(markdown.value for markdown in app.sidebar.markdown)
    assert 'onerror="alert(1)"' not in sidebar_html
    assert "x.png&quot; onerror=&quot;alert(1)" in sidebar_html


def test_logout_clears_the_whole_session(monkeypatch):
    monkeypatch.delenv(webapp.INSECURE_NO_AUTH_ENV, raising=False)
    app = login(run_app(AUTH_ENABLED), "alice", "answer")
    app.session_state["query_result_df_cached"] = "rows from alice's last query"

    logout = next(button for button in app.sidebar.button if button.label == "Logout")
    app = logout.click().run()

    assert app.session_state["auth_status"] is False
    assert "query_result_df_cached" not in app.session_state


# ---------------------------------------------------------------------------------------------------------------------
# Configuration handed to the Streamlit app
# ---------------------------------------------------------------------------------------------------------------------
def test_main_runs_the_packaged_app_with_the_config_path(tmp_path, monkeypatch):
    with mock.patch("tempfile.NamedTemporaryFile") as named_temporary_file:
        run = run_main(tmp_path, monkeypatch, AUTH_ENABLED)

    named_temporary_file.assert_not_called()
    command = run.call_args.args[0]
    assert command[:5] == [sys.executable, "-m", "streamlit", "run", webapp.STREAMLIT_APP]
    assert run.call_args.kwargs["env"][webapp.CONFIG_PATH_ENV] == str(tmp_path / "config.json")


def test_packaged_app_reads_the_config_file(tmp_path, monkeypatch):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(AUTH_ENABLED), encoding="utf-8")
    monkeypatch.setenv(webapp.CONFIG_PATH_ENV, str(config_file))

    app = AppTest.from_file(webapp.STREAMLIT_APP, default_timeout=30).run()

    assert not app.exception
    assert app.text_input  # Login form


def test_packaged_app_folder_does_not_shadow_other_packages():
    # Streamlit inserts the folder of the script on sys.path: it must not be db_analytics_tools/,
    # whose airflow.py would hide the real apache-airflow package
    import os
    app_dir = os.path.dirname(webapp.STREAMLIT_APP)

    assert sorted(f for f in os.listdir(app_dir) if f.endswith(".py")) == ["__init__.py", "streamlit_app.py"]
