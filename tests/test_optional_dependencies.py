"""
Modules that do not need an optional dependency must import without it.
"""
import subprocess
import sys

import pytest

# Each module is imported in a fresh interpreter where the listed packages cannot be imported
CASES = [
    ("db_analytics_tools", ["psycopg2", "pyodbc", "streamlit", "airflow", "matplotlib", "statsmodels"]),
    ("db_analytics_tools.airflow_api", ["airflow", "streamlit"]),
    ("db_analytics_tools.integration", ["psycopg2", "pyodbc", "streamlit", "airflow"]),
    ("db_analytics_tools.cli", ["streamlit", "airflow"]),
]


def import_without(module, blocked):
    code = (
        "import sys\n"
        "class Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        f"        if name.split('.')[0] in {blocked!r}:\n"
        "            raise ImportError(f'{name} is blocked for this test')\n"
        "sys.meta_path.insert(0, Block())\n"
        f"import {module}\n"
    )
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)


@pytest.mark.parametrize("module, blocked", CASES)
def test_module_imports_without_optional_dependency(module, blocked):
    result = import_without(module, blocked)

    assert result.returncode == 0, result.stderr


def test_airflow_helpers_explain_the_missing_extra():
    code = (
        "import sys\n"
        "class Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] == 'airflow':\n"
        "            raise ImportError('blocked')\n"
        "sys.meta_path.insert(0, Block())\n"
        "from db_analytics_tools.airflow_api import create_client_from_airflow\n"
        "create_client_from_airflow('my_conn')\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)

    assert result.returncode != 0
    assert 'db-analytics-tools[airflow]' in result.stderr


def test_deprecated_airflow_alias():
    code = (
        "import warnings\n"
        "warnings.simplefilter('error', DeprecationWarning)\n"
        "try:\n"
        "    import db_analytics_tools.airflow\n"
        "except DeprecationWarning as w:\n"
        "    print(w)\n"
        "warnings.simplefilter('ignore', DeprecationWarning)\n"
        "import importlib, db_analytics_tools.airflow_api as api\n"
        "alias = importlib.import_module('db_analytics_tools.airflow')\n"
        "assert alias.AirflowRESTAPI is api.AirflowRESTAPI\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)

    assert result.returncode == 0, result.stderr
    assert "db_analytics_tools.airflow_api" in result.stdout


def test_streamlit_progress_explains_the_missing_extra():
    code = (
        "import sys\n"
        "class Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] == 'streamlit':\n"
        "            raise ImportError('blocked')\n"
        "sys.meta_path.insert(0, Block())\n"
        "from db_analytics_tools.integration import ETL\n"
        "ETL.generate_date_range('2026-01-01', '2026-01-02', 'd', streamlit=True)\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)

    assert result.returncode != 0
    assert 'db-analytics-tools[ui]' in result.stderr
