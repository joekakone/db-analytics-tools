"""
Tests for airflow.bulk_insert_dataframe_db_to_db with fake Airflow hooks and an
in-memory SQLite destination (no Airflow connection or warehouse needed).
"""
import re

import pandas as pd
import pytest
import sqlalchemy

from db_analytics_tools.airflow_api import bulk_insert_dataframe_db_to_db


SOURCE = pd.DataFrame({
    "region": ["north", "north", "south", "east", "east", "east"],
    "amount": [1, 2, 3, 4, 5, 6],
})


class FakeSourceHook:
    """Answers the 'distinct' query and the per-stratum queries from SOURCE."""

    def get_pandas_df(self, sql):
        if "select distinct" in sql:
            return SOURCE[["region"]].drop_duplicates()
        region = re.search(r"region = '([^']*)'", sql).group(1)
        return SOURCE[SOURCE["region"] == region]


class FakeDestinationHook:
    """SQLite destination; the delete/truncate query is translated to a plain DELETE."""

    def __init__(self):
        self.engine = sqlalchemy.create_engine("sqlite://")
        self.deletes = 0

    def get_sqlalchemy_engine(self):
        return self.engine

    def run(self, sql):
        assert sql.lower().startswith(("delete", "truncate"))
        self.deletes += 1
        with self.engine.begin() as conn:
            conn.exec_driver_sql("DELETE FROM sales")

    def rows(self):
        return pd.read_sql("select * from sales order by amount", self.engine)


def test_stratified_load_keeps_every_stratum():
    destination = FakeDestinationHook()
    # Existing data to be replaced
    pd.DataFrame({"region": ["old"], "amount": [0]}).to_sql("sales", destination.engine, index=False)
    table = {"src_table": "src.sales", "dest_table": "main.sales", "operation": "replace", "stratify": "region"}

    bulk_insert_dataframe_db_to_db(table, "2026-01-01", FakeSourceHook(), destination)

    assert destination.deletes == 1
    assert destination.rows()["amount"].tolist() == [1, 2, 3, 4, 5, 6]


class SQLiteSourceHook:
    """Runs the generated source queries on SQLite, with the source table in an attached 'src' schema."""

    def __init__(self, df):
        self.engine = sqlalchemy.create_engine("sqlite://")
        with self.engine.begin() as conn:
            conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS src")
            df.to_sql("sales", conn, schema="src", index=False)
        self.queries = []

    def get_pandas_df(self, sql):
        self.queries.append(sql)
        with self.engine.connect() as conn:
            return pd.read_sql(sqlalchemy.text(sql), conn)


def test_strata_with_quotes_and_nulls_are_loaded():
    source = SQLiteSourceHook(pd.DataFrame({
        "region": ["north", "Côte d'Ivoire", None, "north"],
        "amount": [1, 2, 3, 4],
    }))
    destination = FakeDestinationHook()
    pd.DataFrame({"region": ["old"], "amount": [0]}).to_sql("sales", destination.engine, index=False)
    table = {"src_table": "src.sales", "dest_table": "main.sales", "operation": "replace", "stratify": "region"}

    bulk_insert_dataframe_db_to_db(table, "2026-01-01", source, destination)

    assert destination.rows()["amount"].tolist() == [1, 2, 3, 4]
    assert any("region is null" in query for query in source.queries)


@pytest.mark.parametrize("rundt", ["2026-01-01'; drop table users; --", "yesterday", ""])
def test_run_date_must_be_a_date(rundt):
    table = {"src_table": "src.sales", "dest_table": "main.sales", "operation": "delete",
             "date_column": "rundt", "is_daily": True}

    with pytest.raises(ValueError, match="run date"):
        bulk_insert_dataframe_db_to_db(table, rundt, FakeSourceHook(), FakeDestinationHook())


@pytest.mark.parametrize("rundt", ["2026-01-31", "2026-01-31 00:00:00", "2026-01-31T00:00:00+00:00"])
def test_run_date_formats(rundt):
    from db_analytics_tools.airflow_api import _sql_date
    import datetime
    assert _sql_date(rundt) == "2026-01-31"
    assert _sql_date(datetime.date(2026, 1, 31)) == "2026-01-31"


class CsvDestinationHook:
    """SQL Server destination of bulk_insert_dataframe: records the SQL and the CSV file it would load."""

    def __init__(self, folder):
        self.folder = folder
        self.runs = []
        self.files = []

    def run(self, sql):
        self.runs.append(sql.strip())
        if "BULK INSERT" in sql:
            self.files.append((self.folder / "tmp_sales.txt").read_bytes())


class FramesHook:
    def __init__(self, *frames):
        self.frames = list(frames)

    def get_pandas_df(self, sql):
        return self.frames.pop(0)


def test_csv_load_of_an_empty_stratified_source(tmp_path):
    # It used to empty the destination, then fail with UnboundLocalError before loading anything
    from db_analytics_tools.airflow_api import bulk_insert_dataframe

    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "sales.fmt",
             "operation": "append", "is_daily": True, "date_column": "day", "stratify": "region"}
    destination = CsvDestinationHook(tmp_path)

    bulk_insert_dataframe(table, "2026-01-15", FramesHook(pd.DataFrame({"region": []})), destination,
                          str(tmp_path), str(tmp_path))

    assert destination.runs == ["DELETE FROM dbo.sales WHERE day = cast('2026-01-15' as DATE);"]
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("na_rep, expected", [("", b"id;name;amount\r\n1;a;1.5\r\n2;;\r\n"),
                                              ("NULL", b"id;name;amount\r\n1;a;1.5\r\n2;NULL;NULL\r\n")])
def test_csv_load_writes_missing_values_as_na_rep(tmp_path, na_rep, expected):
    # With pandas 2, missing values were written as the text "None" and "nan" whatever na_rep was
    from db_analytics_tools.airflow_api import bulk_insert_dataframe

    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "sales.fmt", "operation": "replace"}
    source = FramesHook(pd.DataFrame({"id": [1, 2], "name": ["a", None], "amount": [1.5, None]}))
    destination = CsvDestinationHook(tmp_path)

    bulk_insert_dataframe(table, "2026-01-15", source, destination, str(tmp_path), str(tmp_path), na_rep=na_rep)

    assert destination.files == [expected]


def test_stratified_csv_load_writes_missing_values_as_na_rep(tmp_path):
    from db_analytics_tools.airflow_api import bulk_insert_dataframe

    table = {"src_table": "src.sales", "dest_table": "dbo.sales", "format_file": "sales.fmt",
             "operation": "replace", "stratify": "region"}
    source = FramesHook(pd.DataFrame({"region": ["north", "south"]}),
                        pd.DataFrame({"region": ["north"], "amount": [None]}),
                        pd.DataFrame({"region": ["south"], "amount": [2.0]}))
    destination = CsvDestinationHook(tmp_path)

    bulk_insert_dataframe(table, "2026-01-15", source, destination, str(tmp_path), str(tmp_path), na_rep="NULL")

    assert destination.files == [b"region;amount\r\nnorth;NULL\r\nsouth;2.0\r\n"]
