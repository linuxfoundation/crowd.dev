#!/usr/bin/env bash
source "$(dirname "$0")/_common.sh"

cluster="$1" port="$2" db="$3" dir="$4"; shift 4
bootstrap="" recreate=0
for a in "$@"; do
  case "$a" in
    --recreate) recreate=1 ;;
    *) bootstrap="$a" ;;
  esac
done

require_owned_postgres "$cluster" "$port"

if [[ -n "$bootstrap" ]]; then
  say "bootstrap $bootstrap"
  psql_at "$PG_SOCKET_DIR" "$port" postgres -f "$bootstrap"
fi

if [[ "$recreate" == 1 ]]; then
  psql_at "$PG_SOCKET_DIR" "$port" postgres -c "DROP DATABASE IF EXISTS \"$db\" WITH (FORCE)"
fi
psql_at "$PG_SOCKET_DIR" "$port" postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$db'" | grep -q 1 \
  || psql_at "$PG_SOCKET_DIR" "$port" postgres -c "CREATE DATABASE \"$db\""

# Flyway's transactional lock blocks CREATE INDEX CONCURRENTLY; use a session lock instead.
export REDGATE_DISABLE_TELEMETRY=true
say "flyway migrate $db on :$port from $dir"
exec flyway \
  -locations="filesystem:$dir" \
  -url="jdbc:postgresql://127.0.0.1:$port/$db" \
  -user=postgres \
  -password="$PG_PASSWORD" \
  -connectRetries=60 \
  -outOfOrder=true \
  -mixed=true \
  -placeholderReplacement=false \
  -schemas=public \
  -postgresql.transactional.lock=false \
  migrate
