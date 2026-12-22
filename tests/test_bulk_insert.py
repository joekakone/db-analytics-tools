"""
Tests for airflow.bulk_insert_dataframe_db_to_db with fake Airflow hooks and an
in-memory SQLite destination (no Airflow connection or warehouse needed).
"""
import re

import pandas as pd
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
