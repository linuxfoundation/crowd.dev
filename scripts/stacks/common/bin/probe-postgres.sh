#!/usr/bin/env bash
source "$(dirname "$0")/_common.sh"

exec pg_isready -h "$PG_SOCKET_DIR" -p "$1" -U postgres -q
