"""
Transfer helpers (csv_to_db, db_to_csv, db_to_db, truncate_table) against real databases.
See conftest.py for the environment variables.
"""
import uuid

import pandas as pd
import pytest

import db_analytics_tools as db
from db_analytics_tools import utils

from .conftest import settings


ROWS = pd.DataFrame({"id": [1, 2, 3], "region": ["north", "Côte d'Ivoire", None]})


def unique_table(engine):
    name = f"dbat_test_{uuid.uuid4().hex[:12]}"
    return f"public.{name}" if engine == "postgres" else f"dbo.{name}"


@pytest.fixture
def other_table(make_client, engine):
    name = unique_table(engine)
    yield name
    make_client().execute(f"DROP TABLE IF EXISTS {name}")


def read(client, table):
    return client.read_sql(f"select id, region from {table} order by id")


def test_csv_to_db_then_db_to_csv(make_client, table, tmp_path):
    client = make_client()
    source = tmp_path / "in.csv"
    ROWS.to_csv(source, sep=";", index=False, encoding="utf-8")

    utils.csv_to_db(str(source), client, table)
    output = tmp_path / "out.csv"
    utils.db_to_csv(f"select id, region from {table} order by id", client, str(output), chunksize=2)

    copy = pd.read_csv(output, sep=";")
    assert copy["id"].tolist() == [1, 2, 3]
    assert copy["region"].tolist()[:2] == ["north", "Côte d'Ivoire"]
    assert pd.isna(copy["region"].tolist()[2])


@pytest.mark.parametrize("chunksize", [None, 2])
def test_db_to_db_on_the_same_server(make_client, table, other_table, chunksize):
    client = make_client()
    utils.dataframe_to_db(ROWS, client, table)

    utils.db_to_db(f"select id, region from {table}", client, make_client(), other_table, chunksize=chunksize)

    assert read(client, other_table)["id"].tolist() == [1, 2, 3]


def test_db_to_db_truncate_keeps_the_table(make_client, table, other_table):
    client = make_client()
    utils.dataframe_to_db(ROWS, client, table)
    utils.dataframe_to_db(ROWS.head(1), client, other_table)

    utils.db_to_db(f"select id, region from {table}", client, client, other_table, if_exists="truncate", chunksize=2)

    assert read(client, other_table)["id"].tolist() == [1, 2, 3]


def test_truncate_of_a_missing_table_names_it(make_client, engine):
    missing = unique_table(engine)

    with pytest.raises(Exception, match=f"Failed to truncate table {missing}"):
        utils.truncate_table(make_client(), missing, "truncate")


def test_copy_from_postgres_to_sql_server():
    pg, mssql = settings("postgres"), settings("mssql")  # Skips unless both servers are configured
    source, destination = db.Client(**pg), db.Client(**mssql)
    src_table, dest_table = unique_table("postgres"), unique_table("mssql")
    try:
        utils.dataframe_to_db(ROWS, source, src_table)

        utils.db_to_db(f"select id, region from {src_table}", source, destination, dest_table, chunksize=2)

        copy = read(destination, dest_table)
        assert copy["id"].tolist() == [1, 2, 3]
        assert copy["region"].tolist()[1] == "Côte d'Ivoire"
    finally:
        source.execute(f"DROP TABLE IF EXISTS {src_table}")
        destination.execute(f"DROP TABLE IF EXISTS {dest_table}")

