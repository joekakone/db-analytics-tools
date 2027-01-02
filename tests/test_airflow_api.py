"""
Tests for the Airflow helpers in db_analytics_tools.airflow_api: REST API clients (HTTP mocked),
connection lookup (Airflow modules faked) and table transfers (hooks faked).
"""
import sys
import types
from unittest import mock

import pandas as pd
import pytest

import db_analytics_tools.airflow_api as af


def _response(status_code=200, payload=None, text=""):
    response = mock.Mock()
    response.status_code = status_code
    response.json.return_value = payload if payload is not None else {}
    response.text = text
    response.raise_for_status.return_value = None
    return response


DAGS = [
    {"dag_id": "sales_daily", "description": "Sales", "fileloc": "/dags/sales.py", "owners": ["alice"],
     "is_active": True, "is_paused": False, "timetable_description": "Daily", "last_parsed_time": "t",
     "next_dagrun": "n", "next_dagrun_logical_date": "n", "tags": [{"name": "sales"}, {"name": "daily"}],
     "extra": "dropped"},
    {"dag_id": "hr_monthly", "description": "HR", "fileloc": "/dags/hr.py", "owners": ["bob"],
     "is_active": True, "is_paused": True, "timetable_description": "Monthly", "last_parsed_time": "t",
     "next_dagrun": "n", "next_dagrun_logical_date": "n", "tags": []},
    {"dag_id": "a_shared", "description": "", "fileloc": "/dags/a.py", "owners": ["bob", "alice"],
     "is_active": True, "is_paused": False, "timetable_description": "", "last_parsed_time": "t",
     "next_dagrun": "n", "next_dagrun_logical_date": "n", "tags": []},
]
TASKS = {"tasks": [{"task_id": "extract", "operator_name": "PythonOperator", "owner": "alice"},
                   {"task_id": "load", "operator_name": "SQLExecuteQueryOperator", "owner": "alice"}]}


@pytest.fixture
def http():
    with mock.patch.object(af.requests, "post") as post, mock.patch.object(af.requests, "get") as get:
        post.return_value = _response(payload={"access_token": "token-123"})
        get.return_value = _response(payload={"dags": DAGS})
        yield mock.Mock(get=get, post=post)


def v1():
    return af.AirflowRESTAPIV1("http://airflow:8080/api/v1/", "alice", "s3cret")


def v2():
    return af.AirflowRESTAPI("http://airflow:8080", "api/v2/", "alice", "s3cret")


def answer_by_url(http, answers):
    http.get.side_effect = lambda url, **kwargs: _response(payload=answers[url.rsplit("/api/", 1)[1]])


@pytest.fixture(params=[v1, v2], ids=["v1", "v2"])
def client(request, http):
    return request.param()


# ---------------------------------------------------------------------------------------------
# HTTP calls
# ---------------------------------------------------------------------------------------------
def test_v2_gets_a_bearer_token(http):
    client = v2()

    url, = http.post.call_args.args
    assert url == "http://airflow:8080/auth/token"
    assert '"username": "alice"' in http.post.call_args.kwargs["data"]
    assert client.token == "token-123"
    assert client.headers["Authorization"] == "Bearer token-123"


def test_v2_login_error_is_raised(http):
    http.post.return_value.raise_for_status.side_effect = af.requests.HTTPError("401 Unauthorized")

    with pytest.raises(af.requests.HTTPError):
        v2()


def test_v2_answer_without_token(http, capsys):
    http.post.return_value = _response(payload={"detail": "nope"})

    assert v2().token is None
    assert "access_token' not found" in capsys.readouterr().out


def test_v1_uses_basic_auth(http):
    v1().get("dags")

    assert http.get.call_args.kwargs["auth"] == af.HTTPBasicAuth("alice", "s3cret")


def test_get_joins_the_endpoint_to_the_api_url(client, http):
    assert client.get("dags?limit=1000") == {"dags": DAGS}

    assert http.get.call_args.args[0].endswith("/api/v1/dags?limit=1000") or \
        http.get.call_args.args[0] == "http://airflow:8080/api/v2/dags?limit=1000"


def test_get_error_returns_an_empty_dict(client, http, capsys):
    http.get.return_value = _response(404, text="DAG not found")

    assert client.get("dags/unknown") == {}
    assert "Error 404: DAG not found" in capsys.readouterr().out


@pytest.mark.parametrize("status", [200, 201])
def test_post_returns_the_answer(client, http, status):
    http.post.return_value = _response(status, payload={"state": "queued"})

    assert client.post("dags/x/dagRuns", data={"conf": {}}) == {"state": "queued"}
    assert http.post.call_args.kwargs["json"] == {"conf": {}}


def test_post_error_returns_an_empty_dict(client, http, capsys):
    http.post.return_value = _response(409, text="already exists")

    assert client.post("dags/x/dagRuns", data={}) == {}
    assert "Error 409: already exists" in capsys.readouterr().out


# ---------------------------------------------------------------------------------------------
# DAGs and tasks
# ---------------------------------------------------------------------------------------------
def test_dags_of_the_current_user(client):
    dags = client.get_dags_list()

    assert list(dags["dag_id"]) == ["a_shared", "sales_daily"]
    assert "extra" not in dags.columns


def test_all_dags(client):
    dags = client.get_dags_list(include_all=True)

    assert list(dags["dag_id"]) == ["a_shared", "hr_monthly", "sales_daily"]
    assert dags.set_index("dag_id").loc["sales_daily", "tags"] == ["sales", "daily"]


def test_no_dags(client, http, capsys):
    http.get.return_value = _response(payload={"dags": []})

    dags = client.get_dags_list()

    assert dags.empty and "dag_id" in dags.columns
    assert "No DAGs found." in capsys.readouterr().out


def test_dag_tasks(client, http):
    http.get.return_value = _response(payload=TASKS)

    tasks = client.get_dag_tasks("sales_daily")

    assert list(tasks["task_id"]) == ["extract", "load"]
    assert list(tasks.columns)[:3] == ["task_id", "operator_name", "owner"]
    assert http.get.call_args.args[0].endswith("dags/sales_daily/tasks")


def test_dag_tasks_of_an_unknown_dag(client, http):
    http.get.return_value = _response(404)

    assert client.get_dag_tasks("unknown").empty


DETAILS = {
    "dags/sales_daily": {"dag_id": "sales_daily", "is_paused": False},
    "dags/sales_daily/details": {"owners": ["alice"], "catchup": False},
    "dags/sales_daily/tasks": TASKS,
}


@pytest.mark.parametrize("include_tasks", [False, True])
def test_v1_dag_details(http, include_tasks):
    client = v1()
    answer_by_url(http, {f"v1/{key}": value for key, value in DETAILS.items()})

    details = client.get_dag_details("sales_daily", include_tasks=include_tasks)

    assert details["dag_id"] == "sales_daily" and details["catchup"] is False
    assert details["num_tasks"] == 2
    assert ("tasks" in details) is include_tasks


def test_v2_dag_details_is_a_key_value_table(http):
    client = v2()
    answer_by_url(http, {f"v2/{key}": value for key, value in DETAILS.items()})

    details = client.get_dag_details("sales_daily", include_tasks=True)

    assert list(details.columns) == ["Key", "Value"]
    values = dict(zip(details["Key"], details["Value"]))
    assert values["dag_id"] == "sales_daily"
    assert values["num_tasks"] == 2
    assert len(values["tasks"]) == 2


# ---------------------------------------------------------------------------------------------
# Triggering runs
# ---------------------------------------------------------------------------------------------
def test_trigger_dag_sends_the_data_interval(client, http):
    http.post.return_value = _response(200, payload={"dag_run_id": "manual_run_20260101T000000"})

    answer = client.trigger_dag("sales_daily", "2026-01-01", "2026-01-31")

    assert answer == {"dag_run_id": "manual_run_20260101T000000"}
    url = http.post.call_args.args[0]
    assert url.endswith("dags/sales_daily/dagRuns")
    data = http.post.call_args.kwargs["json"]
    assert data["dag_run_id"] == "manual_run_20260101T000000"
    assert data["data_interval_start"] == "2026-01-01T00:00:00+00:00"
    assert data["data_interval_end"] == "2026-01-31T00:00:00+00:00"
    assert data["logical_date"] == "2026-01-31T00:00:00+00:00"
    assert data["note"] == "alice triggered sales_daily from 2026-01-01 to 2026-01-31"


def test_trigger_dag_rejects_dates_in_another_format(client):
    with pytest.raises(ValueError):
        client.trigger_dag("sales_daily", "01/01/2026", "2026-01-31")


def test_v2_trigger_dag_returns_the_network_error(http):
    client = v2()
    error = af.requests.ConnectionError("airflow is down")
    http.post.side_effect = error

    assert client.trigger_dag("sales_daily", "2026-01-01", "2026-01-02") is error


def test_v2_backfill(http):
    client = v2()
    http.post.return_value = _response(200, payload={"id": 7})

    answer = client.backfill_dag("sales_daily", "2026-01-01", "2026-01-31", max_active_runs=3,
                                 run_backwards=True, dag_run_conf={"full": True}, reprocess_behavior="failed")

    assert answer == {"id": 7}
    assert http.post.call_args.args[0] == "http://airflow:8080/api/v2/backfills"
    assert http.post.call_args.kwargs["json"] == {
        "dag_id": "sales_daily",
        "from_date": "2026-01-01T00:00:00+00:00",
        "to_date": "2026-01-31T00:00:00+00:00",
        "run_backwards": True,
        "dag_run_conf": {"full": True},
        "reprocess_behavior": "failed",
        "max_active_runs": 3,
    }


def test_v2_backfill_returns_the_network_error(http):
    client = v2()
    error = af.requests.Timeout("timeout")
    http.post.side_effect = error

    assert client.backfill_dag("sales_daily", "2026-01-01", "2026-01-31") is error


# ---------------------------------------------------------------------------------------------
# create_client_from_airflow (the Airflow modules are faked)
# ---------------------------------------------------------------------------------------------
class AirflowNotFoundException(Exception):
    pass


@pytest.fixture
def fake_airflow(monkeypatch):
    connections = {}

    class DbApiHook:
        @staticmethod
        def get_connection(conn_id):
            if conn_id == "broken":
                raise RuntimeError("metadata database unavailable")
            if conn_id not in connections:
                raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")
            return connections[conn_id]

    exceptions = types.ModuleType("airflow.exceptions")
    exceptions.AirflowNotFoundException = AirflowNotFoundException
    hooks = types.ModuleType("airflow.providers.common.sql.hooks.sql")
    hooks.DbApiHook = DbApiHook
    monkeypatch.setitem(sys.modules, "airflow.exceptions", exceptions)
    monkeypatch.setitem(sys.modules, "airflow.providers.common.sql.hooks.sql", hooks)
    return connections


def test_client_from_an_airflow_connection(fake_airflow, monkeypatch):
    fake_airflow["dwh"] = types.SimpleNamespace(host="db.local", port=5432, schema="dwh", login="etl",
                                               password="secret", conn_type="postgres")
    created = {}
    monkeypatch.setattr(af.db, "Client", lambda **kwargs: created.update(kwargs) or "client")

    assert af.create_client_from_airflow("dwh") == "client"
    assert created == {"host": "db.local", "port": 5432, "database": "dwh", "username": "etl",
                       "password": "secret", "engine": "postgres"}


def test_unknown_airflow_connection(fake_airflow):
    with pytest.raises(AirflowNotFoundException, match="Connection ID 'missing' not found"):
        af.create_client_from_airflow("missing")


def test_airflow_connection_lookup_error(fake_airflow):
    with pytest.raises(Exception, match="Error retrieving connection 'broken': metadata database unavailable"):
        af.create_client_from_airflow("broken")


def test_client_from_airflow_needs_airflow(monkeypatch):
    monkeypatch.setitem(sys.modules, "airflow.exceptions", None)  # import fails

    with pytest.raises(ImportError, match=r"db-analytics-tools\[airflow\]"):
        af.create_client_from_airflow("dwh")


# ---------------------------------------------------------------------------------------------
# Table transfers (hooks faked)
# ---------------------------------------------------------------------------------------------
class RecordingHook:
    """Source or destination hook: returns `frames` in order and records the SQL it receives."""

    def __init__(self, *frames):
        self.frames = list(frames)
        self.queries = []
        self.runs = []

    def get_pandas_df(self, sql):
        self.queries.append(sql)
        return self.frames.pop(0)

    def run(self, sql):
        self.runs.append(sql)


def test_extract_table_to_csv(tmp_path):
    source = RecordingHook(pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}))
    destination = tmp_path / "out.csv"

    af.extract_table_to_csv({"src_table": "select * from sales", "dest_filename": str(destination), "sep": "|"}, source)

    assert source.queries == ["select * from sales"]
    assert destination.read_text().splitlines() == ["id|name", "1|a", "2|b"]


@pytest.mark.parametrize("table, src, dest", [
    ({"operation": "replace"},
     "select * from src.sales",
     "TRUNCATE TABLE dbo.sales;"),
    ({"operation": "append", "is_daily": True, "date_column": "day"},
     "select * from src.sales where day = '2026-01-15'::date",
     "DELETE FROM dbo.sales WHERE day = cast('2026-01-15' as DATE);"),
    ({"operation": "append", "date_column": "month"},
     "select * from src.sales where month = date_trunc('month', '2026-01-15'::date)::date",
     "DELETE FROM dbo.sales WHERE month = DATEADD(month, DATEDIFF(month, 0, cast('2026-01-15' as DATE)), 0);"),
])
def test_bulk_insert_through_a_csv_file(tmp_path, table, src, dest):
    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "sales.fmt", **table}
    source = RecordingHook(pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}))
    destination = RecordingHook()
    written = {}

    def run(sql):
        destination.runs.append(sql)
        if "BULK INSERT" in sql:  # The file exists while SQL Server reads it
            written["csv"] = (tmp_path / "tmp_sales.txt").read_bytes()

    destination.run = run

    af.bulk_insert_dataframe(table, "2026-01-15", source, destination, str(tmp_path), r"\\fileserver\share")

    assert source.queries == [src]
    delete, bulk = destination.runs
    assert delete == dest
    assert "BULK INSERT dbo.sales" in bulk
    assert r"FROM '\\fileserver\share" in bulk and "tmp_sales.txt'" in bulk
    assert "sales.fmt'" in bulk and "FIRSTROW = 2" in bulk
    assert written["csv"] == b"id;name\r\n1;a\r\n2;b\r\n"
    assert not (tmp_path / "tmp_sales.txt").exists()


def test_bulk_insert_by_strata_writes_one_file(tmp_path):
    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "sales.fmt",
             "operation": "replace", "stratify": "region"}
    source = RecordingHook(
        pd.DataFrame({"region": ["north", "south"]}),
        pd.DataFrame({"region": ["north"], "amount": [1]}),
        pd.DataFrame({"region": ["south"], "amount": [2]}),
    )
    destination = RecordingHook()
    written = {}
    destination.run = lambda sql: written.setdefault("csv", (tmp_path / "tmp_sales.txt").read_bytes()) \
        if "BULK INSERT" in sql else None

    af.bulk_insert_dataframe(table, "2026-01-15", source, destination, str(tmp_path), str(tmp_path))

    assert source.queries[0] == "select distinct region from (select * from src.sales) foo;"
    assert source.queries[1].endswith("where region = 'north'")
    assert written["csv"] == b"region;amount\r\nnorth;1\r\nsouth;2\r\n"


def test_bulk_insert_reports_a_temporary_file_it_cannot_remove(tmp_path, monkeypatch, capsys):
    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "f.fmt", "operation": "replace"}

    def locked(path):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(af.os, "remove", locked)

    af.bulk_insert_dataframe(table, "2026-01-15", RecordingHook(pd.DataFrame({"id": [1]})), RecordingHook(),
                             str(tmp_path), str(tmp_path))

    assert "Permission denied" in capsys.readouterr().out


@pytest.mark.parametrize("table, src, dest", [
    ({"operation": "replace"},
     "select * from src.sales",
     "truncate main.sales;"),
    ({"operation": "append", "is_daily": True, "date_column": "day"},
     "select * from src.sales where day = '2026-01-15'::date",
     "delete from main.sales WHERE day = '2026-01-15'::date;"),
    ({"operation": "append", "date_column": "month"},
     "select * from src.sales where month = date_trunc('month', '2026-01-15'::date)::date",
     "delete from main.sales WHERE month = date_trunc('month', '2026-01-15'::date)::date;"),
])
def test_db_to_db_queries(table, src, dest):
    import sqlalchemy

    table = {"src_table": "src.sales", "dest_table": "main.sales", **table}
    source = RecordingHook(pd.DataFrame({"id": [1, 2, 3]}))
    destination = RecordingHook()
    engine = sqlalchemy.create_engine("sqlite://")
    destination.get_sqlalchemy_engine = lambda: engine

    af.bulk_insert_dataframe_db_to_db(table, "2026-01-15", source, destination, chunksize=2)

    assert source.queries == [src]
    assert destination.runs == [dest]
    assert pd.read_sql("select id from sales", engine)["id"].tolist() == [1, 2, 3]


@pytest.mark.parametrize("rundt", ["date", "datetime"])
def test_run_date_can_be_a_date_object(rundt):
    import datetime

    value = datetime.date(2026, 1, 15) if rundt == "date" else datetime.datetime(2026, 1, 15, 23, 59)

    assert af._sql_date(value) == "2026-01-15"
