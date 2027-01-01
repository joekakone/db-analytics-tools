#!/bin/sh
# Run the web UI from a source checkout (development).
exec python -m db_analytics_tools.webapp start --config config.json --address 127.0.0.1 --port 8051 "$@"
