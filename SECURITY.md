# Security Policy

## Supported versions

Security fixes are made on the latest release only. Upgrade to it before reporting an issue, if you can.

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

- Use GitHub's private reporting: **Security** tab of the repository, then **Report a vulnerability**.
- Or write to the maintainer at konka.datanalytics@gmail.com.

Describe the issue, the affected version and how to reproduce it. You should get an answer within a week. Once a fix is released, the advisory is published and you are credited, unless you prefer otherwise.

## Deploying the web UI safely

The web UI (`db_tools`) gives whoever can use it the rights of the configured database accounts, Airflow instances and, if enabled, the crontab of the account running it.

- Keep authentication enabled (`auth_config.auth_enabled: true`). `--insecure-no-auth` is meant for a UI that only you can reach.
- The UI listens on `127.0.0.1` by default. Expose it (`--address 0.0.0.0`) only behind a reverse proxy with TLS, on a network you trust.
- `config.json` holds passwords: never commit it (start from `config.example.json`), restrict its permissions, and mount it read-only in Docker.
- The scheduler is disabled unless `"cron_enabled": true`; it only schedules `db_cli` commands.
- For SQL Server, keep certificate validation on; use `trust_server_certificate` only for a server with a self-signed certificate on a trusted network.
- Give the database accounts used by the UI and `db_cli` only the privileges they need.
- `db_cli` reads the password from `--password-file` or `DB_PASSWORD`, not from the command line, where other users of the machine can see it.
