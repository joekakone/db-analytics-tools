"""
Integration tests against real databases.

They run only when the connection settings are given in the environment, e.g. for PostgreSQL:

    DBAT_TEST_PG_HOST=localhost DBAT_TEST_PG_PORT=5432 DBAT_TEST_PG_DATABASE=postgres
    DBAT_TEST_PG_USER=postgres DBAT_TEST_PG_PASSWORD=...

and for SQL Server:

    DBAT_TEST_MSSQL_HOST=localhost DBAT_TEST_MSSQL_PORT=1433 DBAT_TEST_MSSQL_DATABASE=master
    DBAT_TEST_MSSQL_USER=sa DBAT_TEST_MSSQL_PASSWORD=...
    DBAT_TEST_MSSQL_TRUST_CERT=yes   # self-signed server certificate, e.g. in Docker

Each test works on tables with a unique name and drops them afterwards.

Use a dedicated test server: the cancel_* tests terminate the other sessions of the configured user.
"""
import os
import uuid

import pytest

try:
    import pyodbc
except ImportError:  # SQL Server extra not installed: its tests are skipped
    pyodbc = None
else:
    # pyodbc turns on ODBC connection pooling: unixODBC then gives the sessions killed by the
    # cancel_* tests to the following tests, which fail with "connection reset" (TCP 10054).
    # It must be set before the first connection.
    pyodbc.pooling = False

import db_analytics_tools as db

ENGINES = {
    "postgres": ("DBAT_TEST_PG", 5432, "postgres"),
    "mssql": ("DBAT_TEST_MSSQL", 1433, "master"),
}


def settings(engine):
    prefix, default_port, default_database = ENGINES[engine]
    if not os.environ.get(f"{prefix}_PASSWORD"):
        pytest.skip(f"{prefix}_* environment variables are not set")
    return {
        "host": os.environ.get(f"{prefix}_HOST", "localhost"),
        "port": int(os.environ.get(f"{prefix}_PORT", default_port)),
        "database": os.environ.get(f"{prefix}_DATABASE", default_database),
        "username": os.environ[f"{prefix}_USER"],
        "password": os.environ[f"{prefix}_PASSWORD"],
        "engine": engine,
        **({"trust_server_certificate": True} if os.environ.get(f"{prefix}_TRUST_CERT") == "yes" else {}),
    }


@pytest.fixture(params=list(ENGINES))
def engine(request):
    settings(request.param)  # Skip early when the engine is not configured
    return request.param


@pytest.fixture
def make_client(engine):
    """Create clients for the engine under test, closed at the end of the test."""
    clients = []

    def make(**kwargs):
        client = db.Client(**{**settings(engine), **kwargs})
        clients.append(client)
        return client

    yield make
    for client in clients:
        if client.keep_connection:
            try:
                client.close()
            except Exception:
                pass


@pytest.fixture
def table(make_client, engine):
    """A unique table name, dropped after the test."""
    name = f"dbat_test_{uuid.uuid4().hex[:12]}"
    qualified = f"public.{name}" if engine == "postgres" else f"dbo.{name}"
    yield qualified
    make_client().execute(f"DROP TABLE IF EXISTS {qualified}")
