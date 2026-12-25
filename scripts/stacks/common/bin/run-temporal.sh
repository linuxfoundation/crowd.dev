#!/usr/bin/env bash
# temporal start-dev with SQLite persistence and the TenantId search attribute the
# docker image creates in scripts/scaffold/temporal/entrypoint.sh.
source "$(dirname "$0")/_common.sh"
exec temporal server start-dev \
  --ip 127.0.0.1 \
  --port "$TEMPORAL_PORT" \
  --ui-port "$TEMPORAL_UI_PORT" \
  --db-filename "$STATE_DIR/temporal.db" \
  --search-attribute TenantId=Text \
  --log-level warn
