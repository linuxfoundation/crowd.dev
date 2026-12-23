#!/usr/bin/env bash
source "$(dirname "$0")/_common.sh"
mkdir -p "$STATE_DIR/redis"
exec redis-server \
  --bind 127.0.0.1 \
  --port "$REDIS_PORT" \
  --requirepass "$REDIS_PASSWORD" \
  --dir "$STATE_DIR/redis" \
  --appendonly no
