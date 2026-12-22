"""
Tests for dataframe_to_db batch sizes (multi-row INSERTs have a bind parameter limit per statement).
"""
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest

from db_analytics_tools import utils


@pytest.mark.parametrize("engine, n_columns, requested, expected", [
    ("mssql", 10, 50000, 200),       # 2100 parameters max on SQL Server
    ("mssql", 3000, None, 1),
    ("postgres", 2, 50000, 32500),   # 65535 parameters max on PostgreSQL
    ("postgres", 2, 1000, 1000),     # a smaller request is kept
    ("greenplum", 13, None, 5000),
])
def test_safe_chunksize(engine, n_columns, requested, expected):
    assert utils.safe_chunksize(n_columns, engine, requested) == expected


@pytest.mark.parametrize("engine, limit", [("mssql", 2100), ("postgres", 65535)])
def test_dataframe_to_db_stays_under_the_parameter_limit(engine, limit):
    df = pd.DataFrame({f"c{i}": range(100) for i in range(30)})
    client = SimpleNamespace(engine=engine, uri="sqlite://")

    with mock.patch.object(pd.DataFrame, "to_sql") as to_sql:
        utils.dataframe_to_db(df, client, "dbo.sales", chunksize=50000)

    chunksize = to_sql.call_args.kwargs["chunksize"]
    assert chunksize * len(df.columns) <= limit
