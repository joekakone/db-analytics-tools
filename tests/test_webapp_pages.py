"""
Pages of the web UI, driven with Streamlit's AppTest: the database client and the Airflow client are
fakes put in the session, as if the user had connected from the sidebar.
"""
import datetime
import types
from unittest import mock

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

import db_analytics_tools.webapp as webapp
from db_analytics_tools.integration import ETL
from db_analytics_tools.utils import Client


# ---------------------------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------------------------
TABLES = pd.DataFrame({
    "schemaname": ["sales", "sales", "hr"],
    "tablename": ["orders", "customers", "staff"],
    "full_tablename": ["sales.orders", "sales.customers", "hr.staff"],
    "tableowner": ["etl", "etl", "admin"],
    "partition_count": [0, 0, 2],
})
VIEWS = pd.DataFrame({"viewname": ["v_orders"], "full_viewname": ["sales.v_orders"]})
FUNCTIONS = pd.DataFrame({
    "functionname": ["fn_load_orders", "sp_load_staff"],
    "full_functionname": ["sales.fn_load_orders", "hr.sp_load_staff"],
    "type": ["function", "procedure"],
})
ROLES = pd.DataFrame({"rolename": ["etl", "admin"]})
SESSIONS = pd.DataFrame({
    "session_id": [101, 102],
    "state": ["active", "idle"],
    "waiting": [False, True],
    "query": ["select 1", "update sales.orders set x = 1"],
})
PIPELINES = [
    {"pipeline_name": "Daily sales", "pipeline_type": "multiple",
     "pipeline_functions": ["sales.fn_load_orders", "sales.fn_load_customers"]},
    {"pipeline_name": "Staff", "pipeline_type": "single", "pipeline_functions": ["hr.fn_load_staff"]},
]


class FakeClient(Client):
    """A Client answering from the frames above and recording what it is asked to run."""

    def __init__(self, engine="postgres"):  # No connection
        self.engine = engine
        self.host, self.port, self.database = "db.local", 5432, "dwh"
        self.username, self.password = "etl", "secret"
        self.keep_connection, self.trust_server_certificate = False, False
        self.executed, self.read, self.cancelled = [], [], []
        self.metadata_calls = 0
        self.fail_on = None

    def get_tables(self, include_all=False, include_size=False):
        self.metadata_calls += 1
        return TABLES.copy()

    def get_views(self, include_all=False):
        return VIEWS.copy()

    def get_functions(self, include_all=False):
        return FUNCTIONS.copy()

    def get_roles(self, include_groups=False):
        return ROLES.copy()

    def show_sessions(self, include_all=False):
        return SESSIONS.copy()

    def execute(self, query, verbose=0, params=None, autocommit=False):
        if self.fail_on and self.fail_on in query:
            raise RuntimeError(f"cannot run {query}")
        self.executed.append(query)

    def read_sql(self, query, chunksize=None, verbose=0):
        if self.fail_on and self.fail_on in query:
            raise RuntimeError("syntax error at or near FROM")
        self.read.append(query)
        return pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]})

    def sample_table(self, table_name, n=100):
        self.read.append(f"sample {table_name} {n}")
        return pd.DataFrame({"id": list(range(3))})

    def cancel_query(self, session_id, verbose=0):
        self.cancelled.append(session_id)

    def cancel_locked_queries(self, verbose=0):
        self.cancelled.append("locked")

    def cancel_all_queries(self, verbose=0):
        self.cancelled.append("all")


DAGS = pd.DataFrame({
    "dag_id": ["sales_daily", "hr_monthly"],
    "owners": [["alice"], ["bob"]],
    "is_paused": [False, True],
    "fileloc": ["/opt/dags/sales/sales.py", "/opt/dags/hr/hr.py"],
    "tags": [["sales"], []],
})


class FakeAirflow:
    def __init__(self):
        self.triggered, self.backfilled = [], []

    def get_dags_list(self, include_all=False):
        return DAGS.copy() if include_all else DAGS.head(1).copy()

    def get_dag_details(self, dag_id, include_tasks=False):
        return pd.DataFrame({"Key": ["dag_id", "num_tasks"], "Value": [dag_id, 2]})

    def get_dag_tasks(self, dag_id):
        return pd.DataFrame({"task_id": ["extract", "load"]})

    def trigger_dag(self, dag_id, start_date, end_date):
        self.triggered.append((dag_id, start_date, end_date))
        return {"dag_run_id": f"manual_run_{start_date}", "state": "queued"}

    def backfill_dag(self, dag_id, start_date, end_date, reprocess_behavior=None, **kwargs):
        self.backfilled.append((dag_id, start_date, end_date, reprocess_behavior))
        return {"id": 1}


# ---------------------------------------------------------------------------------------------
# Running the app
# ---------------------------------------------------------------------------------------------
def ui_app(config):
    from db_analytics_tools.webapp import DBAnalyticsUI

    DBAnalyticsUI(config).run()


BASE_CONFIG = {
    "auth_config": {"auth_enabled": False},
    "database_instances": [{"name": "Test DWH", "engine": "postgres", "host": "db.local", "port": 5432,
                            "database": "dwh", "pipelines": PIPELINES}],
    "airflow_instances": [{"name": "Test Airflow", "url": "http://airflow:8080", "api_endpoint": "api/v2/"}],
    "powerbi_instances": [{"name": "Sales report", "url": "https://app.powerbi.com/sales"}],
}


@pytest.fixture(autouse=True)
def no_auth_no_wait(monkeypatch):
    monkeypatch.setenv(webapp.INSECURE_NO_AUTH_ENV, "1")
    # The pages pause after destructive actions so that the database applies them: not in tests
    monkeypatch.setattr(webapp, "time", types.SimpleNamespace(sleep=lambda seconds: None, time=webapp.time.time))


def start(config=None, **session):
    app = AppTest.from_function(ui_app, args=({**BASE_CONFIG, **(config or {})},), default_timeout=60)
    for key, value in session.items():
        app.session_state[key] = value
    return app.run()


def start_db(client=None, config=None):
    client = client or FakeClient()
    app = start(config, current_client=client, etl=ETL(client), current_server_name="Test DWH",
                pipelines=webapp.DBAnalyticsUI.get_pipelines(PIPELINES), active_module="DB")
    return app, client


def start_airflow():
    airflow = FakeAirflow()
    app = start(current_airflow=airflow, current_airflow_name="Test Airflow", active_module="Airflow")
    return app, airflow


def widget(elements, label):
    matches = [element for element in elements if element.label == label]
    assert matches, f"no widget {label!r} in {[element.label for element in elements]}"
    return matches[0]


def texts(elements):
    return [str(element.value) for element in elements]


def assert_ok(app):
    assert not app.exception, app.exception


# ---------------------------------------------------------------------------------------------
# Home page and sidebar
# ---------------------------------------------------------------------------------------------
def test_home_page_and_sidebar():
    app = start()

    assert_ok(app)
    assert app.title[0].value == "DB Analytics Tools UI"
    assert widget(app.sidebar.selectbox, "Choose a DB Server").options == ["Test DWH", "Custom Database"]
    assert widget(app.sidebar.selectbox, "Choose an Airflow Instance").options == ["Test Airflow", "Custom Airflow"]
    assert widget(app.sidebar.text_input, "Host").value == "db.local"
    assert "Back to Home" not in [button.label for button in app.sidebar.button]


def test_custom_app_name():
    app = start({"app_name": "Sales Data Platform"})

    assert app.title[0].value == "Sales Data Platform"


def test_connect_to_a_database_from_the_sidebar(monkeypatch):
    created = {}

    class RecordingClient(FakeClient):  # Still a db.Client for ETL()
        def __init__(self, **kwargs):
            created.update(kwargs)
            super().__init__()

    monkeypatch.setattr(webapp.db, "Client", RecordingClient)
    app = start()
    widget(app.sidebar.text_input, "Username").input("etl")
    widget(app.sidebar.text_input, "Password").input("secret")

    widget(app.sidebar.button, "Connect to DB").click().run()

    assert_ok(app)
    assert created == {"host": "db.local", "port": "5432", "database": "dwh", "username": "etl",
                       "password": "secret", "engine": "postgres", "trust_server_certificate": False}
    assert app.session_state["active_module"] == "DB"
    assert app.session_state["current_server_name"] == "Test DWH"
    assert "Daily sales (multiple)" in app.session_state["pipelines"]
    assert "🛢️ Databases 🟢" in texts(app.sidebar.subheader)


def test_database_connection_error_is_shown(monkeypatch):
    def refuse(**kwargs):
        raise ConnectionError("password authentication failed")

    monkeypatch.setattr(webapp.db, "Client", refuse)
    app = start()

    widget(app.sidebar.button, "Connect to DB").click().run()

    assert_ok(app)
    assert any("Failed to connect : password authentication failed" in text for text in texts(app.error))
    assert app.session_state["active_module"] is None


def test_connect_to_airflow_from_the_sidebar(monkeypatch):
    created = {}
    monkeypatch.setattr(webapp, "AirflowRESTAPI", lambda **kwargs: created.update(kwargs) or FakeAirflow())
    app = start()
    widget(app.sidebar.text_input, "Airflow Username").input("alice")
    widget(app.sidebar.text_input, "Airflow Password").input("pw")

    widget(app.sidebar.button, "Connect to Airflow").click().run()

    assert_ok(app)
    assert created == {"base_url": "http://airflow:8080", "api_endpoint": "api/v2/", "username": "alice", "password": "pw"}
    assert app.session_state["active_module"] == "Airflow"


def test_airflow_connection_error_is_shown(monkeypatch):
    def refuse(**kwargs):
        raise RuntimeError("401 Unauthorized")

    monkeypatch.setattr(webapp, "AirflowRESTAPI", refuse)
    app = start()

    widget(app.sidebar.button, "Connect to Airflow").click().run()

    assert any("Failed to connect : 401 Unauthorized" in text for text in texts(app.error))


def test_back_to_home():
    app, _ = start_db()

    widget(app.sidebar.button, "🏠 Back to Home").click().run()

    assert_ok(app)
    assert app.session_state["active_module"] is None
    assert app.title[0].value == "DB Analytics Tools UI"


def test_db_module_without_a_client():
    app = start(active_module="DB")

    assert_ok(app)
    assert any("No connected DB client" in text for text in texts(app.warning))


def test_airflow_module_without_a_client():
    app = start(active_module="Airflow")

    assert_ok(app)
    assert any("No configured Airflow Instance" in text for text in texts(app.warning))


# ---------------------------------------------------------------------------------------------
# DB Summary
# ---------------------------------------------------------------------------------------------
def test_db_summary_metrics():
    app, _ = start_db()

    assert_ok(app)
    metrics = {metric.label: metric.value for metric in app.metric}
    assert metrics == {"Total Schemas": "2", "Total Sessions": "2", "Total Tables": "3", "Total Views": "1",
                       "Total Partitions": "2", "Total Functions": "2", "Total Users": "2", "Total Roles": "2"}


def test_db_summary_refresh_reloads_the_metadata():
    app, client = start_db()
    calls = client.metadata_calls

    widget(app.button, "🔄 Refresh Summary").click().run()

    assert_ok(app)
    assert client.metadata_calls > calls


def test_charts_are_closed_after_drawing():
    import matplotlib.pyplot as plt

    plt.close("all")
    app, _ = start_db()
    for _ in range(3):
        app.run()

    assert plt.get_fignums() == []


# ---------------------------------------------------------------------------------------------
# ETL execution
# ---------------------------------------------------------------------------------------------
def run_pipeline(app, start_date=datetime.date(2026, 1, 1), stop_date=datetime.date(2026, 1, 2), freq="Daily"):
    widget(app.date_input, "Start Date").set_value(start_date)
    widget(app.date_input, "Stop Date").set_value(stop_date)
    widget(app.selectbox, "Frequency").set_value(freq)
    widget(app.button, "Run Pipeline").click()
    return app.run()


def test_custom_function_runs_for_each_date():
    app, client = start_db()
    widget(app.text_input, "Function/Procedure").input("sales.fn_load_orders")

    app = run_pipeline(app)

    assert_ok(app)
    assert client.executed == ["select sales.fn_load_orders('2026-01-01'::date);",
                               "select sales.fn_load_orders('2026-01-02'::date);"]
    assert any("Execution completed successfully" in text for text in texts(app.success))


def test_custom_procedures_separated_by_semicolons():
    app, client = start_db()
    widget(app.radio, "Object Type").set_value("Procedure")
    widget(app.text_input, "Function/Procedure").input("hr.p_a;hr.p_b")

    run_pipeline(app, stop_date=datetime.date(2026, 1, 1))

    assert client.executed == ["call hr.p_a('2026-01-01'::date);", "call hr.p_b('2026-01-01'::date);"]


def test_predefined_pipeline():
    app, client = start_db()
    widget(app.selectbox, "ETL Type").set_value("Predefined Pipelines").run()
    widget(app.selectbox, "Pipeline").set_value("Daily sales (multiple)")

    run_pipeline(app, stop_date=datetime.date(2026, 1, 1))

    assert client.executed == ["select sales.fn_load_orders('2026-01-01'::date);",
                               "select sales.fn_load_customers('2026-01-01'::date);"]


def test_database_functions_and_procedures_are_listed():
    app, client = start_db()

    widget(app.selectbox, "ETL Type").set_value("Database Functions").run()
    assert widget(app.selectbox, "Function").options == ["sales.fn_load_orders"]

    widget(app.selectbox, "ETL Type").set_value("Database Procedures").run()
    assert widget(app.selectbox, "Procedure").options == ["hr.sp_load_staff"]

    run_pipeline(app, stop_date=datetime.date(2026, 1, 1))
    assert client.executed == ["call hr.sp_load_staff('2026-01-01'::date);"]


def test_sql_server_runs_procedures_only():
    app, client = start_db(FakeClient("mssql"))

    assert "Database Functions" not in widget(app.selectbox, "ETL Type").options
    assert widget(app.radio, "Object Type").disabled
    widget(app.text_input, "Function/Procedure").input("dbo.load_sales")
    run_pipeline(app, stop_date=datetime.date(2026, 1, 1))

    assert client.executed == ["EXEC dbo.load_sales '2026-01-01';"]


def test_empty_function_name_is_refused():
    app, client = start_db()

    app = run_pipeline(app)

    assert any("Please specify the name of the target function" in text for text in texts(app.error))
    assert client.executed == []


def test_pipeline_error_is_shown():
    client = FakeClient()
    client.fail_on = "fn_broken"
    app, _ = start_db(client)
    widget(app.text_input, "Function/Procedure").input("sales.fn_broken")

    app = run_pipeline(app)

    assert_ok(app)
    assert any("cannot run select sales.fn_broken" in text for text in texts(app.error))


def test_pipeline_in_background_uses_its_own_client(monkeypatch):
    background_client = FakeClient()
    threads = []

    class ImmediateThread:
        def __init__(self, target, daemon, kwargs):
            threads.append(kwargs)
            self.target, self.kwargs = target, kwargs

        def start(self):
            self.target(**self.kwargs)

    monkeypatch.setattr(webapp.DBAnalyticsUI, "background_etl", staticmethod(lambda client: ETL(background_client)))
    # Only the UI's threads: Streamlit runs the script in a thread too
    monkeypatch.setattr(webapp, "threading", types.SimpleNamespace(Thread=ImmediateThread))
    app, client = start_db()
    widget(app.checkbox, "Run in Background").check()
    widget(app.text_input, "Function/Procedure").input("sales.fn_load_orders")

    app = run_pipeline(app, stop_date=datetime.date(2026, 1, 1))

    assert_ok(app)
    assert client.executed == []
    assert background_client.executed == ["select sales.fn_load_orders('2026-01-01'::date);"]
    assert threads[0]["streamlit"] is False
    assert any("Running in background" in text for text in texts(app.info))


def test_mail_notification_after_a_pipeline(monkeypatch):
    sent = []
    config = {"email_support": {"email_host": "smtp.local", "email_port": 25, "email_destinator": ["ops@example.com"]}}
    monkeypatch.setattr(webapp.DBAnalyticsUI, "send_mail_notification",
                        lambda self, subject, message, to_addresses: sent.append((subject, to_addresses)))
    app, _ = start_db(config=config)
    widget(app.checkbox, "Activate Email Notification").check()
    widget(app.text_input, "Function/Procedure").input("sales.fn_load_orders")

    run_pipeline(app, stop_date=datetime.date(2026, 1, 1))

    assert sent == [("DB Analytics Tools - Pipeline Execution Completed: sales.fn_load_orders", ["ops@example.com"])]


def test_mail_notification_is_disabled_without_mail_settings():
    app, _ = start_db()

    assert widget(app.checkbox, "Activate Email Notification").disabled


# ---------------------------------------------------------------------------------------------
# Sessions
# ---------------------------------------------------------------------------------------------
def test_sessions_are_listed_and_a_session_can_be_terminated():
    app, client = start_db()
    widget(app.selectbox, "Choose a PID").set_value(102)

    widget(app.button, "Terminate PID").click().run()
    assert any("Tick the confirmation box" in text for text in texts(app.error))
    assert client.cancelled == []

    widget(app.checkbox, "Confirm termination of this session").check()
    widget(app.button, "Terminate PID").click().run()

    assert_ok(app)
    assert client.cancelled == [102]


@pytest.mark.parametrize("confirmation, label, expected", [
    ("Terminate all locked sessions", "🔥 Locked Sessions", "locked"),
    ("Terminate all sessions", "🛑 All Sessions", "all"),
])
def test_groups_of_sessions_are_terminated_after_confirmation(confirmation, label, expected):
    app, client = start_db()
    assert widget(app.button, label).disabled

    widget(app.checkbox, confirmation).check().run()
    widget(app.button, label).click().run()

    assert_ok(app)
    assert client.cancelled == [expected]


def test_sessions_error_is_shown():
    class NoSessions(FakeClient):
        def show_sessions(self, include_all=False):
            if include_all:  # The metadata of the summary
                return SESSIONS.copy()
            raise RuntimeError("permission denied")

    app, _ = start_db(NoSessions())

    assert any("Unable to retrieve active database sessions: permission denied" in text for text in texts(app.error))


# ---------------------------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------------------------
def select_table(app, table):
    widget(app.selectbox, "Select a table for action").set_value(table)
    return app.run()


def test_table_preview():
    app, client = start_db()
    app = select_table(app, "hr.staff")
    widget(app.number_input, "Number of rows to preview").set_value(20)

    widget(app.button, "👀 Show Preview").click().run()

    assert_ok(app)
    assert "sample hr.staff 20" in client.read
    assert any("Preview : `hr.staff`" in text for text in texts(app.markdown))


def test_rename_table():
    app, client = start_db()
    app = select_table(app, "sales.orders")
    widget(app.text_input, "Rename Table").input("orders_2026")

    widget(app.button, "📝 Rename").click().run()

    assert_ok(app)
    assert client.executed == ["ALTER TABLE sales.orders RENAME TO orders_2026;"]


def test_change_schema():
    app, client = start_db()
    app = select_table(app, "sales.orders")
    widget(app.selectbox, "Select the schema").set_value("hr")

    widget(app.button, "📝 Change Schema").click().run()

    assert client.executed == ["ALTER TABLE sales.orders SET SCHEMA hr;"]


@pytest.mark.parametrize("confirmation, label, expected", [
    ("Delete all rows of sales.orders", "🗑️ Truncate Table", "TRUNCATE TABLE sales.orders;"),
    ("Drop table sales.orders", "🗑️ Remove Table", "DROP TABLE sales.orders"),
])
def test_destructive_table_actions_need_a_confirmation(confirmation, label, expected):
    app, client = start_db()
    app = select_table(app, "sales.orders")
    assert widget(app.button, label).disabled

    widget(app.checkbox, confirmation).check().run()
    widget(app.button, label).click().run()

    assert_ok(app)
    assert client.executed == [expected]


def test_table_action_error_is_shown():
    client = FakeClient()
    client.fail_on = "RENAME"
    app, _ = start_db(client)
    widget(app.text_input, "Rename Table").input("x")

    widget(app.button, "📝 Rename").click().run()

    assert any("Cannot access the tables: cannot run ALTER TABLE" in text for text in texts(app.error))


# ---------------------------------------------------------------------------------------------
# Upload & Download
# ---------------------------------------------------------------------------------------------
needs_upload = pytest.mark.skipif(not hasattr(__import__("streamlit.testing.v1.element_tree", fromlist=["x"]),
                                              "FileUploader"), reason="AppTest cannot upload files")


@needs_upload
def test_upload_a_csv_file(monkeypatch):
    loaded = []
    monkeypatch.setattr(webapp.db.utils, "dataframe_to_db",
                        lambda dataframe, db_client, destination_table, if_exists, chunksize:
                        loaded.append((dataframe, destination_table, if_exists)))
    app, _ = start_db()

    app.file_uploader[0].set_value(("sales.csv", b"region;amount\nnorth;1,5\nsouth;2\n", "text/csv")).run()
    widget(app.selectbox, "Separator").set_value(";")
    widget(app.selectbox, "Decimal Delimiter").set_value(",")
    widget(app.button, "Preview").click().run()
    widget(app.text_input, "Destination Table").input("staging.sales")
    widget(app.selectbox, "If the table exists").set_value("append")
    widget(app.button, "Upload Data").click().run()

    assert_ok(app)
    frame, table, if_exists = loaded[0]
    assert frame.to_dict("list") == {"region": ["north", "south"], "amount": [1.5, 2.0]}
    assert (table, if_exists) == ("staging.sales", "append")
    assert any("Data insert to staging.sales" in text for text in texts(app.success))


@needs_upload
def test_upload_needs_a_destination_table(monkeypatch):
    monkeypatch.setattr(webapp.db.utils, "dataframe_to_db", mock.Mock())
    app, _ = start_db()
    app.file_uploader[0].set_value(("sales.csv", b"a,b\n1,2\n", "text/csv")).run()
    widget(app.button, "Preview").click().run()

    widget(app.button, "Upload Data").click().run()

    assert any("Please enter a valid destination table" in text for text in texts(app.error))
    webapp.db.utils.dataframe_to_db.assert_not_called()


@needs_upload
def test_upload_error_is_shown(monkeypatch):
    def fail(**kwargs):
        raise ValueError("Table 'sales' already exists.")

    monkeypatch.setattr(webapp.db.utils, "dataframe_to_db", fail)
    app, _ = start_db()
    app.file_uploader[0].set_value(("sales.csv", b"a,b\n1,2\n", "text/csv")).run()
    widget(app.button, "Preview").click().run()
    widget(app.text_input, "Destination Table").input("sales")

    widget(app.button, "Upload Data").click().run()

    assert any("Database insertion failed: Table 'sales' already exists." in text for text in texts(app.error))


def test_export_a_table():
    app, client = start_db()
    widget(app.selectbox, "Select the table to export").set_value("hr.staff")

    widget(app.button, "Preview table").click().run()

    assert_ok(app)
    assert "SELECT * FROM hr.staff" in client.read
    assert any("Table Preview" in text for text in texts(app.markdown))


# ---------------------------------------------------------------------------------------------
# Query console
# ---------------------------------------------------------------------------------------------
def test_query_console():
    app, client = start_db()
    app.text_area[0].input("select id, name from sales.orders")

    widget(app.button, "Run query").click().run()

    assert_ok(app)
    assert client.read[-1] == "select id, name from sales.orders"
    assert any(header.value == "Data Preview (Showing first 100 rows)" for header in app.subheader)


def test_query_console_error():
    client = FakeClient()
    client.fail_on = "FROM"
    app, _ = start_db(client)
    app.text_area[0].input("select FROM")

    widget(app.button, "Run query").click().run()

    assert any("Query execution failed: syntax error" in text for text in texts(app.error))


# ---------------------------------------------------------------------------------------------
# Airflow
# ---------------------------------------------------------------------------------------------
def test_airflow_summary():
    app, _ = start_airflow()

    assert_ok(app)
    dags = app.session_state["airflow_dags_all"]
    assert list(dags["dag_id"]) == ["sales_daily", "hr_monthly"]
    assert list(dags["is_paused"]) == ["Active", "Paused"]
    assert list(dags["folder"]) == ["sales", "hr"]


def test_airflow_dag_details():
    app, _ = start_airflow()

    widget(app.button, "Show details").click().run()

    assert_ok(app)
    assert app.session_state["selected_dag_name"] == "sales_daily"
    assert list(app.session_state["selected_dag_tasks"]["task_id"]) == ["extract", "load"]


def test_airflow_trigger_and_backfill():
    app, airflow = start_airflow()
    widget(app.date_input, "Trigger Start Date").set_value(datetime.date(2026, 1, 1))
    widget(app.date_input, "Trigger Stop Date").set_value(datetime.date(2026, 1, 31))
    widget(app.button, "Trigger").click().run()
    widget(app.date_input, "Backfill Start Date").set_value(datetime.date(2025, 12, 1))
    widget(app.date_input, "Backfill Stop Date").set_value(datetime.date(2025, 12, 31))
    widget(app.button, "Backfill").click().run()

    assert_ok(app)
    assert airflow.triggered == [("sales_daily", "2026-01-01", "2026-01-31")]
    assert airflow.backfilled == [("sales_daily", "2025-12-01", "2025-12-31", "failed")]
    assert len(app.json) == 2


def test_airflow_error_is_shown():
    airflow = FakeAirflow()
    airflow.get_dags_list = lambda include_all=False: (_ for _ in ()).throw(RuntimeError("Airflow is down"))
    app = start(current_airflow=airflow, active_module="Airflow")

    assert_ok(app)
    assert any("Cannot fetch the DAGs: Airflow is down" in text for text in texts(app.error))
    assert any("Error in Airflow execution: Airflow is down" in text for text in texts(app.error))


# ---------------------------------------------------------------------------------------------
# Mail notifications
# ---------------------------------------------------------------------------------------------
MAIL_CONFIG = {"email_support": {"email_host": "smtp.local", "email_port": 587, "email_user": "bot",
                                 "email_password": "pw", "email_use_tls": True,
                                 "email_destinator": ["ops@example.com"]}}


def make_ui(config):
    import streamlit as st

    with mock.patch.object(st, "session_state", {}):
        return webapp.DBAnalyticsUI(config)


def test_mail_sender_is_built_from_the_configuration(monkeypatch):
    sender_cls = mock.Mock()
    monkeypatch.setattr(webapp, "MailSender", sender_cls)

    ui = make_ui(MAIL_CONFIG)

    kwargs = sender_cls.call_args.kwargs
    assert kwargs["email_host"] == "smtp.local" and kwargs["email_port"] == 587 and kwargs["email_use_tls"] is True
    assert ui.email_destinator == ["ops@example.com"]


def test_mail_notification_is_sent(monkeypatch):
    sender = mock.MagicMock()
    monkeypatch.setattr(webapp, "MailSender", mock.Mock(return_value=sender))
    ui = make_ui(MAIL_CONFIG)

    ui.send_mail_notification("Done", "<p>ok</p>", ["ops@example.com"])

    sender.__enter__.return_value.send_mail.assert_called_once_with(
        receiver_address=["ops@example.com"], subject="Done", body_html="<p>ok</p>")


def test_mail_errors_are_logged_not_raised(monkeypatch, caplog):
    sender = mock.MagicMock()
    sender.__enter__.side_effect = OSError("connection refused")
    monkeypatch.setattr(webapp, "MailSender", mock.Mock(return_value=sender))
    ui = make_ui(MAIL_CONFIG)

    ui.send_mail_notification("Done", "<p>ok</p>", ["ops@example.com"])

    assert "connection refused" in caplog.text


def test_no_mail_without_mail_settings(caplog):
    ui = make_ui({})

    ui.send_mail_notification("Done", "<p>ok</p>", ["ops@example.com"])

    assert ui.mail_sender is None
    assert "Email support is not configured" in caplog.text


def test_table_actions_on_sql_server():
    app, client = start_db(FakeClient("mssql"))
    app = select_table(app, "sales.orders")
    widget(app.text_input, "Rename Table").input("orders_2026")
    widget(app.button, "📝 Rename").click().run()
    widget(app.selectbox, "Select the schema").set_value("hr")
    widget(app.button, "📝 Change Schema").click().run()
    widget(app.checkbox, "Delete all rows of sales.orders").check().run()
    widget(app.button, "🗑️ Truncate Table").click().run()

    assert_ok(app)
    assert client.executed == [
        "EXEC sp_rename N'sales.orders', N'orders_2026';",
        "ALTER SCHEMA hr TRANSFER sales.orders;",
        "TRUNCATE TABLE sales.orders;",
    ]


def test_rename_needs_a_name_without_schema():
    app, client = start_db()
    widget(app.text_input, "Rename Table").input("archive.orders")

    widget(app.button, "📝 Rename").click().run()

    assert client.executed == []
    assert any("without schema" in text for text in texts(app.error))
