#!/usr/bin/env bash
# Shared helpers for scripts/stacks/*. Sourced by every run-*.sh.
# Requires STACK_DIR (set by process-compose via the stack's env) or derives it from STACK.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
STACKS_DIR="$ROOT/scripts/stacks"
: "${STACK:?STACK is required (scaffold|test)}"
STACK_DIR="$STACKS_DIR/$STACK"
export ROOT STACKS_DIR STACK_DIR

set -a
# shellcheck disable=SC1091
source "$STACK_DIR/env"
set +a

export STATE_DIR="${CROWD_STACK_STATE:-${STATE_DIR:?Stack state directory is required}}"
export TZ=UTC
RUN_DIR="$STATE_DIR/run"
PG_SOCKET_DIR="${CROWD_STACK_PG_SOCKET_DIR:-$RUN_DIR}"
LOG_DIR="$STATE_DIR/log"
(umask 077; mkdir -p "$RUN_DIR" "$PG_SOCKET_DIR")
chmod 700 "$RUN_DIR" "$PG_SOCKET_DIR"
mkdir -p "$LOG_DIR"

say() { printf '[%s] %s\n' "$(basename "$0")" "$*"; }

psql_at() {
  local host="$1" port="$2" db="$3"; shift 3
  PGPASSWORD="$PG_PASSWORD" PGCONNECT_TIMEOUT=3 psql -w -h "$host" -p "$port" -U postgres -d "$db" -v ON_ERROR_STOP=1 -X -q "$@"
}

require_owned_postgres() {
  local cluster="$1" port="$2" owned_dir tcp_dir expected_dir
  expected_dir="$STATE_DIR/pg-$cluster"
  if ! owned_dir=$(psql_at "$PG_SOCKET_DIR" "$port" postgres -tAc 'SHOW data_directory') ||
    ! tcp_dir=$(psql_at 127.0.0.1 "$port" postgres -tAc 'SHOW data_directory') ||
    [[ "$owned_dir" != "$expected_dir" || "$tcp_dir" != "$owned_dir" ]]; then
    say "Refusing to use localhost port $port: expected PostgreSQL at $expected_dir" >&2
    return 1
  fi
}
