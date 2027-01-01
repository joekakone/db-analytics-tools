# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/) (before 1.0.0, a minor version may contain breaking changes).

## [Unreleased]

### Added
- `SECURITY.md`: how to report a vulnerability and deploy the web UI safely.
- ruff, codespell and pre-commit configurations, checked by a Lint workflow.

### Changed
- **Breaking:** `airflow_api.fetch_data()` no longer adds the `bibox.` schema to the table names; pass `table_prefix="bibox."` to keep it.
- **Breaking:** the status email (`mail.generate_mail()`) is in English and signed "DB Analytics Tools" by default (`signature=` to change it); a custom template gets a `{signature}` field.
- The web UI messages are in English only.
- `ForecastKPI.decompose_time_series(show=False)` does not call `plt.show()`, and the new `ForecastKPI.plot_decomposition()` returns the figure. The `plotting` functions accept an `ax` and return it.

### Fixed
- `plotting.donut_chart()` draws a donut (it drew a pie chart).
- `ForecastKPI.train_model()` and `predict()` raise `NotImplementedError` instead of silently returning `None`.

### Removed
- `requirements.txt`, an outdated copy of the dependencies.

## [0.4.0] - Unreleased

### Changed
- **Breaking:** packaging moves to `pyproject.toml`. The base install only needs pandas, SQLAlchemy and requests; the rest are extras: `postgres`, `mssql`, `ui`, `airflow`, `ml` and `all`.
- **Breaking:** `db_analytics_tools.airflow` is renamed `db_analytics_tools.airflow_api`. The old name still works for this release, with a `DeprecationWarning`. Apache Airflow is only imported by `create_client_from_airflow()`.
- **Breaking:** SQL Server certificates are validated. Pass `trust_server_certificate=True` (`"trust_server_certificate": true` in a UI database instance, `--trust-server-certificate` for `db_cli`) for a self-signed certificate on a trusted network.
- **Breaking:** CSV exports (`dataframe_to_csv`, `db_to_csv`) are written in UTF-8 by default.
- **Breaking:** the Docker image runs the UI as an unprivileged `app` user; the configuration is read from `/app/config.json`.
- `integration` no longer needs Streamlit or psycopg2 (Streamlit is only used with `streamlit=True`).
- The Microsoft ODBC driver is installed in the image only after its GPG signatures are verified.

### Added
- `Client` can be used as a context manager (`with Client(...) as client:`); `close()` closes every connection and can be called twice.
- `Client.execute()` accepts bound parameters (`params=`) and `autocommit=True`.
- `quote_ident()` quotes identifiers when needed; it is used for grant/revoke, `sample_table` and truncation.
- `db_cli --trust-server-certificate`.
- Integration tests against PostgreSQL and SQL Server; CI on Python 3.10 to 3.13 with pandas 2.2 and 3, and a base install check.
- Docker image health check.

### Fixed
- A failed statement rolls back the transaction, and the connection is closed when `keep_connection` is off.
- A chunked read releases its connection (and its locks) when it ends; a DROP or TRUNCATE of the tables read no longer waits until the client is closed.
- Terminating sessions on SQL Server (`cancel_query`, `cancel_all_queries`) failed: KILL cannot run inside a transaction.
- Connection errors give their cause instead of "Something went wrong!".
- `db_to_csv(chunksize=...)` wrote the header row once per chunk.
- The Airflow bulk insert helpers validate the run date and copy the rows whose stratify value is NULL or contains a quote.

## [0.3.0] - Unreleased

### Changed
- **Breaking:** the web UI does not start without authentication, unless `--insecure-no-auth` is given; `auth_config` needs a `secret_answer` and `allowed_users`, and `auth_enabled` must be a JSON boolean.
- **Breaking:** the UI listens on `127.0.0.1` by default (`--address 0.0.0.0` to expose it).
- **Breaking:** the scheduler is disabled unless the configuration has `"cron_enabled": true`, and it only schedules `db_cli` commands.
- **Breaking:** `db_cli --password` is deprecated: use `--password-file` or the `DB_PASSWORD` environment variable (or the interactive prompt). `--freq` only accepts `d`, `h`, `w` and `m`.
- `db_cli` runs the pipelines in its own process instead of generating a Python script.
- File uploads ask what to do when the table exists (stop by default, append, truncate or replace) instead of always replacing it.
- Destructive actions in the UI (drop, truncate, delete a job, terminate sessions) need a confirmation.

### Removed
- **Breaking:** the legacy `db_tools_v1` UI and `integration.UI`.

### Fixed
- The UI configuration, with its passwords, is no longer copied into a temporary script.
- Monthly `db_cli` offsets use calendar months (not 30 days), hourly offsets are whole hours, and hourly runs no longer go past the stop time.
- Uploads stay under the bind parameter limit of SQL Server and PostgreSQL.
- Background pipelines use their own database connection.
- The scheduler validates schedules, job IDs and commands before writing the crontab.
- Importing the package no longer reconfigures the application's logging.
- The user name and logo are HTML-escaped; logging out clears the whole session; the secret answer is compared in constant time.

## [0.2.5] - Unreleased

### Changed
- The version is only written in `db_analytics_tools/__init__.py`; Docker builds and the publish workflow read it from there.
- PyPI publishing runs on GitHub releases only, and checks that the tag matches the version.
- The project license is MIT (the LICENSE file said AGPL-3.0, the package metadata MIT).
- Python 3.10 or later; `python-crontab` is no longer a dependency; Streamlit 1.49 or later; upper bounds on major versions.

### Fixed
- `keep_connection=True` committed nothing, and `read_sql(chunksize=...)` failed after `execute()`.
- Hourly ETL ranges with pandas 3; `pick_sample` with pandas 3 and when the data has columns named like its temporary columns.
- `revoke()` used `to` instead of `from`; unknown privilege levels are refused.
- `cancel_all_queries()` terminated its own session.
- Metadata queries returned nothing when they succeeded.
- Stratified `bulk_insert_dataframe_db_to_db` deleted the strata loaded before the last one.
- The Airflow REST client sent the credentials with every GET request, shared its headers between instances and had no timeout.
- `MailSender` exposed the recipients in a `Bcc` header, had no timeout and accepted TLS and SSL together; the UI printed the SMTP password.

## [0.2.4] and earlier

See the [GitHub releases](https://github.com/joekakone/db-analytics-tools/releases) and the git history.
