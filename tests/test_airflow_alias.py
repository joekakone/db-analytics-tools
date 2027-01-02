"""
db_analytics_tools.airflow is a deprecated alias of db_analytics_tools.airflow_api.
"""
import importlib
import sys

import pytest

import db_analytics_tools.airflow_api as airflow_api


def test_old_module_still_works_with_a_deprecation_warning(monkeypatch):
    monkeypatch.delitem(sys.modules, "db_analytics_tools.airflow", raising=False)

    with pytest.warns(DeprecationWarning, match="import from db_analytics_tools.airflow_api"):
        alias = importlib.import_module("db_analytics_tools.airflow")

    for name in ("AirflowRESTAPI", "AirflowRESTAPIV1", "bulk_insert_dataframe", "bulk_insert_dataframe_db_to_db",
                 "create_client_from_airflow", "extract_table_to_csv", "fetch_data"):
        assert getattr(alias, name) is getattr(airflow_api, name)
