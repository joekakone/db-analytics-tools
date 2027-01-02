# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/) (before 1.0.0, a minor version may contain breaking changes).

## [Unreleased]

## [0.2.7] - 2027-01-02

Bug fix only; no change is needed to upgrade from 0.2.6.

### Fixed
- After `cancel_all_queries()` (or "terminate all sessions" in the web UI), the other clients no longer fail once per connection killed in their pools: pooled connections are checked before use, and pyodbc's own connection pooling is turned off (`pyodbc.pooling = False`, as SQLAlchemy recommends).

## [0.2.6] - 2027-01-02

Bug fixes only; no change of behaviour is needed to upgrade from 0.2.5.

### Fixed
- `ETL.run(dates=[...])` no longer fails on PostgreSQL and Greenplum when no frequency is given; a date with a time runs as an hourly job.
- An empty date range (start after stop, or a monthly range without a first day of the month) raises a `ValueError` that says so, instead of an `IndexError`.
- `ETL.run(dates=..., reverse=True)` no longer sorts the caller's list in place.
- `pick_sample()` no longer fails when a numeric stratification column has missing values, is constant or uses the nullable `Int64` type.
- `bulk_insert_dataframe()` with `stratify` on an empty source runs the destination query and returns, instead of emptying the destination and failing.
- `bulk_insert_dataframe()` writes missing values as `NULL` with pandas 2.x, instead of the text `None` or `nan`.
- `get_config()` reads the configuration file as UTF-8 on every platform (accents were misread on Windows).
- In the web UI, renaming a table, moving it to another schema and truncating it work on SQL Server; a new name that contains a schema is refused.

### Changed
- CI measures test coverage and fails below 90%; the integration job reports its coverage too.

## [0.2.5] - 2027-01-01

This release contains breaking changes: read the "Upgrading" section first.

### Upgrading
- **Install:** the base install only needs pandas, SQLAlchemy and requests. Ask for what you use with extras: `postgres`, `mssql`, `ui`, `airflow`, `ml` or `all`, for example `pip install "db-analytics-tools[ui,postgres]"`. Python 3.10 or later is required.
- **Web UI:** it does not start without authentication, unless `--insecure-no-auth` is given; `auth_config` needs a `secret_answer` and `allowed_users`, and `auth_enabled` must be a JSON boolean. It listens on `127.0.0.1` by default (`--address 0.0.0.0` to expose it).
- **Scheduler:** it is disabled unless the configuration has `"cron_enabled": true`, and it only schedules `db_cli` commands.
- **`db_cli`:** `--password` is deprecated: use `--password-file` or the `DB_PASSWORD` environment variable (or the interactive prompt). `--freq` only accepts `d`, `h`, `w` and `m`.
- **SQL Server:** certificates are validated. Pass `trust_server_certificate=True` (`"trust_server_certificate": true` in a UI database instance, `--trust-server-certificate` for `db_cli`) for a self-signed certificate on a trusted network.
- **Airflow:** `db_analytics_tools.airflow` is renamed `db_analytics_tools.airflow_api`; the old name still works for now, with a `DeprecationWarning`. `fetch_data()` no longer adds the `bibox.` schema to the table names (`table_prefix="bibox."` keeps it).
- **Email:** the status email (`mail.generate_mail()`) is in English and signed "DB Analytics Tools" by default (`signature=` to change it); a custom template gets a `{signature}` field.
- **CSV exports** (`dataframe_to_csv`, `db_to_csv`) are written in UTF-8 by default.
- **Docker:** the image runs the UI as an unprivileged `app` user and reads `/app/config.json`, which must be readable by that user. Scheduled jobs of the root crontab must be moved to the `app` crontab.
- **Removed:** the legacy `db_tools_v1` UI and `integration.UI`.

### Added
- `Client` can be used as a context manager (`with Client(...) as client:`); `close()` closes every connection and can be called twice.
- `Client.execute()` accepts bound parameters (`params=`) and `autocommit=True`.
- `quote_ident()` quotes identifiers when needed; it is used for grant/revoke, `sample_table` and truncation.
- File uploads ask what to do when the table exists (stop by default, append, truncate or replace) instead of always replacing it.
- Destructive actions in the UI (drop, truncate, delete a job, terminate sessions) need a confirmation.
- `ForecastKPI.plot_decomposition()` returns the decomposition figure; `decompose_time_series(show=False)` does not call `plt.show()`. The `plotting` functions accept an `ax` and return it.
- Docker image health check.
- `SECURITY.md`; tests against PostgreSQL and SQL Server; CI on Python 3.10 to 3.13 with pandas 2.2 and 3; ruff, codespell and pre-commit checks.

### Changed
- The version is only written in `db_analytics_tools/__init__.py`; packaging moves to `pyproject.toml`.
- PyPI publishing runs on GitHub releases only, and checks that the tag matches the version.
- The project license is MIT (the LICENSE file said AGPL-3.0, the package metadata MIT).
- `python-crontab` is no longer a dependency; Streamlit 1.49 or later; upper bounds on major versions.
- `db_cli` runs the pipelines in its own process instead of generating a Python script.
- `integration` no longer needs Streamlit or psycopg2, and Apache Airflow is only imported by `create_client_from_airflow()`.
- The Microsoft ODBC driver is installed in the image only after its GPG signatures are verified.
- The web UI messages are in English only.

### Fixed
- `keep_connection=True` committed nothing, and `read_sql(chunksize=...)` failed after `execute()`.
- A failed statement rolls back the transaction, and the connection is closed when `keep_connection` is off.
- A chunked read releases its connection (and its locks) when it ends; a DROP or TRUNCATE of the tables read no longer waits until the client is closed.
- Terminating sessions on SQL Server (`cancel_query`, `cancel_all_queries`) failed: KILL cannot run inside a transaction. `cancel_all_queries()` terminated its own session.
- Connection errors give their cause instead of "Something went wrong!".
- `revoke()` used `to` instead of `from`; unknown privilege levels are refused.
- Metadata queries returned nothing when they succeeded.
- `db_to_csv(chunksize=...)` wrote the header row once per chunk.
- Hourly ETL ranges with pandas 3; `pick_sample` with pandas 3 and when the data has columns named like its temporary columns.
- Monthly `db_cli` offsets use calendar months (not 30 days), hourly offsets are whole hours, and hourly runs no longer go past the stop time.
- Uploads stay under the bind parameter limit of SQL Server and PostgreSQL.
- Background pipelines use their own database connection.
- Stratified `bulk_insert_dataframe_db_to_db` deleted the strata loaded before the last one; the Airflow bulk insert helpers validate the run date and copy the rows whose stratify value is NULL or contains a quote.
- The Airflow REST client sent the credentials with every GET request, shared its headers between instances and had no timeout.
- `MailSender` exposed the recipients in a `Bcc` header, had no timeout and accepted TLS and SSL together; the UI printed the SMTP password.
- The UI configuration, with its passwords, is no longer copied into a temporary script.
- The scheduler validates schedules, job IDs and commands before writing the crontab.
- Importing the package no longer reconfigures the application's logging.
- The user name and logo are HTML-escaped; logging out clears the whole session; the secret answer is compared in constant time.
- `plotting.donut_chart()` draws a donut (it drew a pie chart).
- `ForecastKPI.train_model()` and `predict()` raise `NotImplementedError` instead of silently returning `None`.

### Removed
- `setup.py` and `requirements.txt`, replaced by `pyproject.toml`.

## [0.2.4] and earlier

See the [GitHub releases](https://github.com/joekakone/db-analytics-tools/releases) and the git history.
