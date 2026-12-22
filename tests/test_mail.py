"""
Tests for MailSender (SMTP is mocked: no mail server needed).
"""
from unittest import mock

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
