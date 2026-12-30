#!/usr/bin/env bash
# Usage: run-postgres.sh <name> <port> [extra postgres -c settings...]
# One cluster per name under $STATE_DIR/pg-<name>, trust auth on 127.0.0.1 only.
source "$(dirname "$0")/_common.sh"

name="$1" port="$2"; shift 2
data="$STATE_DIR/pg-$name"

if [[ ! -f "$data/PG_VERSION" ]]; then
  rm -rf "$data"
  say "initdb $data"
  initdb -D "$data" -U postgres -A trust --encoding=UTF8 --locale=C >/dev/null
fi

exec postgres -D "$data" -p "$port" -h 127.0.0.1 -k "$PG_SOCKET_DIR" \
  -c max_connections=300 \
  "$@"
