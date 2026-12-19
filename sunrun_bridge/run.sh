#!/usr/bin/with-contenv bashio
set -euo pipefail

export POLL_INTERVAL_HOURS="$(bashio::config 'poll_interval_hours')"
exec node /app/app.js
