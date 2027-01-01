import importlib

import pandas as pd
import pytest


def _load_module():
    for name in ("db_analytics_tools.airflow_api", "db_analytics_tools.airflow"):
        try:
            return importlib.import_module(name)
        except ImportError:
            continue
    pytest.skip("Airflow helpers not importable")


class FakeHook:
    def __init__(self, df):
        self.df = df

    def get_pandas_df(self, query):
        return self.df.copy()


def _status():
    return pd.DataFrame({
        "check_date": ["2026-12-22"],
        "tableid": [1],
        "tablename": ["orders<script>"],
        "last_date": ["2026-12-21"],
        "load_date": ["2026-12-22"],
        "status": ["OK"],
        "nb_missing_dates": [0],
    })


def test_fetch_data_has_no_default_table_prefix(tmp_path):
    module = _load_module()
    html_file = tmp_path / "rows.html"

    module.fetch_data("select 1", FakeHook(_status()), str(tmp_path / "out.csv"), str(html_file))

    rows = html_file.read_text(encoding="utf-8")
    assert "bibox." not in rows
    assert "<td>orders&lt;script&gt;</td>" in rows


def test_fetch_data_table_prefix(tmp_path):
    module = _load_module()
    html_file = tmp_path / "rows.html"

    module.fetch_data("select 1", FakeHook(_status()), str(tmp_path / "out.csv"), str(html_file), table_prefix="sales.")

    assert "<td>sales.orders&lt;script&gt;</td>" in html_file.read_text(encoding="utf-8")

