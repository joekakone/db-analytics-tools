# Contributing Guide

There are many ways to contribute to the **Databases Analytics Tools**.

- Fix bugs
- Develop new features or improve existing ones
- Suggest changes or enhancements
- Write examples for the documentation

Thank you for your interest in making **Databases Analytics Tools** better!

## Setup environment
```sh
python3 -m venv env
source env/bin/activate
```

## Install DB Analytics Tools
Install the package in editable mode with the extras used by the tests (everything but Apache Airflow), and the git hooks:
```sh
pip install -e ".[postgres,mssql,ui,ml,test]"
pip install pre-commit
pre-commit install
```
The hooks run ruff, codespell and a few file checks on each commit (`pre-commit run --all-files` checks the whole repository).

## Run the tests
```sh
python -m pytest
```
The integration tests (`tests/integration`) run against real PostgreSQL and SQL Server servers, and are skipped unless their connection settings are given in `DBAT_TEST_PG_*` / `DBAT_TEST_MSSQL_*` environment variables (see `tests/integration/conftest.py`). Use dedicated test servers: some tests terminate the other sessions of the configured user.

## Submit a change
- One branch and one pull request per change, with small commits.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) (`fix(client): ...`, `feat(webapp): ...`, `docs: ...`), with `!` and a `BREAKING CHANGE:` footer for incompatible changes.
- Add a test that fails without the change, and an entry in `CHANGELOG.md`.
- The package version is only written in `db_analytics_tools/__init__.py`.

---
*If you are interested in contributing, feel free to reach out!. Please send me an message on [Whatsapp](https://wa.me/+22891518923) or send me a [mail](mailto:contact@josephkonka.com).*