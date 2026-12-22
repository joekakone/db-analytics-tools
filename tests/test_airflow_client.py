"""
Tests for the Airflow REST API clients (no Airflow server needed: HTTP calls are mocked).
"""
from unittest import mock

import pytest

import db_analytics_tools.airflow as af


def _response(status_code=200, payload=None):
    response = mock.Mock()
    response.status_code = status_code
    response.json.return_value = payload if payload is not None else {}
    response.text = ""
    response.raise_for_status.return_value = None
    return response


@pytest.fixture
def http():
    """Mock requests.get / requests.post as used by the airflow module."""
    with mock.patch.object(af.requests, "post") as post, mock.patch.object(af.requests, "get") as get:
        post.return_value = _response(payload={"access_token": "token-123"})
        get.return_value = _response(payload={"dags": []})
        yield mock.Mock(get=get, post=post)


def make_client(username="alice", password="s3cret"):
    return af.AirflowRESTAPI("http://airflow:8080", "api/v2/", username, password)


def test_get_does_not_send_credentials(http):
    client = make_client(password="s3cret")

    client.get("dags")

    _, kwargs = http.get.call_args
    assert "data" not in kwargs and "json" not in kwargs
    assert "s3cret" not in repr(http.get.call_args)
    assert kwargs["headers"]["Authorization"] == "Bearer token-123"


def test_headers_are_not_shared_between_instances(http):
    http.post.side_effect = [
        _response(payload={"access_token": "token-alice"}),
        _response(payload={"access_token": "token-bob"}),
    ]

    alice = make_client(username="alice")
    bob = make_client(username="bob")

    assert alice.headers["Authorization"] == "Bearer token-alice"
    assert bob.headers["Authorization"] == "Bearer token-bob"
    assert "Authorization" not in af.AirflowRESTAPI.headers


def test_v1_headers_are_not_shared_between_instances():
    first = af.AirflowRESTAPIV1("http://airflow:8080/api/v1/", "alice", "pw")
    first.headers["X-Test"] = "1"

    assert "X-Test" not in af.AirflowRESTAPIV1("http://airflow:8080/api/v1/", "bob", "pw").headers
    assert "X-Test" not in af.AirflowRESTAPIV1.headers
