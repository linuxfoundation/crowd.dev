#!/usr/bin/env bash
# The admin token goes to $STATE_DIR/tinybird.env, not backend/.env.override.local.
source "$(dirname "$0")/_common.sh"

tb_dir="$ROOT/services/libs/tinybird"
tb="$tb_dir/.venv/bin/tb"
host="http://127.0.0.1:$TINYBIRD_PORT"

if [[ ! -x "$tb" ]]; then
  say "creating tinybird venv"
  uv venv --python 3.13 --seed "$tb_dir/.venv"
  "$tb_dir/.venv/bin/pip" install -q -r "$tb_dir/requirements.txt"
fi

token=""
for _ in $(seq 1 60); do
  token="$(curl -fsS "$host/tokens" 2>/dev/null | jq -r '.workspace_admin_token // empty' || true)"
  [[ -n "$token" ]] && break
  sleep 2
done
[[ -n "$token" ]] || { echo "tinybird tokens endpoint not ready" >&2; exit 1; }
for _ in $(seq 1 60); do
  [[ "$(curl -s -o /dev/null -w '%{http_code}' "$host/v0/workspace?token=$token")" == 200 ]] && break
  sleep 2
done
printf 'CROWD_TINYBIRD_ACTIVITIES_TOKEN=%s\n' "$token" >"$STATE_DIR/tinybird.env"

cd "$tb_dir"
"$tb" auth --host "$host" --token "$token" >/dev/null

push() { say "tb push $*"; "$tb" push "$@"; }

push datasources/activityRelations_deduplicated_ds.datasource
push datasources/activities_deduplicated_ds.datasource
push datasources/activities.datasource
push datasources/activityRelations.datasource
push datasources/activityRelations_by_member_ds.datasource
for i in 0 1 2; do
  push datasources/activityRelations_enriched_deduplicated_bucket_${i}_ds.datasource
done
push pipes/activityRelations_enriched_deduplicated_bucket_union.pipe --force
push pipes/activities_relations_filtered.pipe --force
push pipes/activities_daily_counts.pipe --force
"$tb" pipe publish activities_relations_filtered
"$tb" pipe publish activities_daily_counts
# scripts/cli ignores failures on these two as well
"$tb" push pipes/activities_deduplicated_copy_pipe.pipe >/dev/null 2>&1 || true
"$tb" push pipes/activityRelations_deduplicated_copy_pipe.pipe >/dev/null 2>&1 || true
say "done; token in $STATE_DIR/tinybird.env"
