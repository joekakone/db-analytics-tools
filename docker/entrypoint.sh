#!/bin/sh
# Entrypoint of the db-analytics-tools UI image.
# Started as root, it only starts the cron daemon (which must run as root and runs each job as the
# owner of its crontab), then runs the command as the unprivileged "app" user.
# Started as another user (docker run --user ...), it runs the command directly, without cron.
set -eu

if [ "$(id -u)" = "0" ]; then
    crond -b -l 8
    exec su-exec app "$@"
fi

exec "$@"
