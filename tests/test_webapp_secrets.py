"""
The web UI must never write secrets from its configuration to stdout / logs.
"""
import logging

from db_analytics_tools.webapp import DBAnalyticsUI


CONFIG = {
    "auth_config": {"auth_enabled": True, "secret_answer": "answer-secret", "allowed_users": ["alice"]},
    "email_support": {
        "email_host": "smtp.example.com",
        "email_port": 587,
        "email_user": "user@example.com",
        "email_password": "smtp-password-secret",
        "email_use_tls": True,
    },
}


def test_init_does_not_print_secrets(capsys, caplog):
    caplog.set_level(logging.DEBUG)

    DBAnalyticsUI(CONFIG)

    captured = capsys.readouterr()
    output = captured.out + captured.err + caplog.text
    assert "smtp-password-secret" not in output
    assert "answer-secret" not in output
