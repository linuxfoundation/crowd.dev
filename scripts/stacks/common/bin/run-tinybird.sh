#!/usr/bin/env bash
# tinybird-local has no native build; run the same image as scaffold.yaml.
source "$(dirname "$0")/_common.sh"
name="crowd-stack-$STACK-tinybird"
docker rm -f "$name" >/dev/null 2>&1 || true
exec docker run --rm --name "$name" \
  --platform linux/amd64 \
  -e COMPATIBILITY_MODE=1 \
  -p "127.0.0.1:$TINYBIRD_PORT:7181" \
  tinybirdco/tinybird-local:latest
