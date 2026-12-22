"""
Tests for MailSender (SMTP is mocked: no mail server needed).
"""
from unittest import mock

import pytest

from db_analytics_tools.mail import MailSender


class FakeSMTP:
    def __init__(self, *args, **kwargs):
        self.args, self.kwargs = args, kwargs
        self.sent = []

    def starttls(self):
        pass

    def login(self, user, password):
        pass

    def sendmail(self, sender, recipients, message):
        self.sent.append((sender, recipients, message))

    def quit(self):
        pass


def make_sender(**kwargs):
    options = dict(email_host="smtp.example.com", email_port=587, email_user="me@example.com", email_password="pw")
    options.update(kwargs)
    return MailSender(**options)


def test_bcc_recipients_are_hidden_but_delivered():
    sender = make_sender()
    sender.session = FakeSMTP()

    sender.send_mail("to@example.com", "Subject", "<b>Hi</b>", cc_addresses="cc@example.com",
                     bcc_addresses="hidden@example.com")

    _, recipients, message = sender.session.sent[0]
    assert "hidden@example.com" in recipients  # delivered (SMTP envelope)
    assert "hidden@example.com" not in message  # not visible in the message itself
    assert "Cc: cc@example.com" in message


def test_smtp_connection_has_a_timeout():
    with mock.patch("db_analytics_tools.mail.smtplib.SMTP", side_effect=FakeSMTP) as smtp:
        with make_sender(email_timeout=7):
            pass
    assert smtp.call_args.kwargs["timeout"] == 7


def test_smtp_ssl_connection_has_a_default_timeout():
    with mock.patch("db_analytics_tools.mail.smtplib.SMTP_SSL", side_effect=FakeSMTP) as smtp_ssl:
        with make_sender(email_port=465, email_use_ssl=True, email_use_tls=False):
            pass
    assert smtp_ssl.call_args.kwargs["timeout"] == 30


@pytest.mark.parametrize("value, expected", [
    (True, True), (False, False), (None, False), (1, True), (0, False),
    ("yes", True), ("True", True), (" on ", True), ("no", False), ("false", False), ("0", False), ("", False),
])
def test_tls_flag_accepts_booleans_and_strings(value, expected):
    assert make_sender(email_use_tls=value).email_use_tls is expected


def test_invalid_flag_is_rejected():
    with pytest.raises(ValueError, match="email_use_tls"):
        make_sender(email_use_tls="maybe")


def test_ssl_and_tls_are_mutually_exclusive():
    with pytest.raises(ValueError, match="mutually exclusive"):
        make_sender(email_use_tls=True, email_use_ssl=True)


def test_string_no_disables_starttls():
    with mock.patch("db_analytics_tools.mail.smtplib.SMTP", side_effect=FakeSMTP):
        with mock.patch.object(FakeSMTP, "starttls") as starttls:
            with make_sender(email_use_tls="no"):
                pass
    starttls.assert_not_called()
