"""
Packaging: the base install stays light, the heavy tools are extras.
"""
import pathlib
import re

import pytest

tomllib = pytest.importorskip("tomllib")  # Python 3.11+

ROOT = pathlib.Path(__file__).resolve().parents[1]
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def names(requirements):
    return {re.split(r"[<>=!;\[ ]", requirement, maxsplit=1)[0].lower() for requirement in requirements}


def test_base_install_has_no_heavy_dependencies():
    base = names(PYPROJECT["project"]["dependencies"])

    assert base == {"pandas", "sqlalchemy", "requests"}


@pytest.mark.parametrize("extra, package", [
    ("postgres", "psycopg2-binary"),
    ("mssql", "pyodbc"),
    ("ui", "streamlit"),
    ("airflow", "apache-airflow"),
    ("ml", "statsmodels"),
])
def test_extras(extra, package):
    assert package in names(PYPROJECT["project"]["optional-dependencies"][extra])


def test_version_comes_from_the_package():
    assert PYPROJECT["project"]["dynamic"] == ["version"]
    assert PYPROJECT["tool"]["setuptools"]["dynamic"]["version"] == {"attr": "db_analytics_tools.__version__"}


def test_no_setup_py():
    assert not (ROOT / "setup.py").exists()
