#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
insights_dir="${INSIGHTS_DIR:-$(dirname "$root")/insights}"

if [[ ! -x "$insights_dir/frontend/node_modules/.bin/nuxt" ]]; then
  printf 'Insights dependencies missing in %s. Follow insights/docs/knowledge/local-setup.md first.\n' "$insights_dir" >&2
  exit 1
fi

if ! command -v pnpm >/dev/null || ! node -e 'process.exit(process.versions.node.split(".")[0] === "24" ? 0 : 1)'; then
  echo "Insights requires Node 24 and pnpm on PATH." >&2
  exit 1
fi

export NUXT_APP_ENV=local
export NUXT_REDIS_URL=
export NUXT_INSIGHTS_DB_READ_HOST=127.0.0.1 NUXT_INSIGHTS_DB_WRITE_HOST=127.0.0.1
export NUXT_INSIGHTS_DB_PORT=5450 NUXT_INSIGHTS_DB_DATABASE=insights
export NUXT_INSIGHTS_DB_USERNAME=postgres NUXT_INSIGHTS_DB_PASSWORD=example
export NUXT_TEMPORAL_SERVER_URL=127.0.0.1:7233
export NUXT_CM_DB_READ_HOST=127.0.0.1 NUXT_CM_DB_WRITE_HOST=127.0.0.1
export NUXT_CM_DB_PORT=5432 NUXT_CM_DB_DATABASE=crowd-web
export NUXT_CM_DB_USERNAME=postgres NUXT_CM_DB_PASSWORD=example

case "${INSIGHTS_USE_LOCAL_CDP:-false}" in
  true)
    if ! PGPASSWORD="$NUXT_CM_DB_PASSWORD" psql -w -XqAt -h "$NUXT_CM_DB_READ_HOST" \
      -p "$NUXT_CM_DB_PORT" -U "$NUXT_CM_DB_USERNAME" -d "$NUXT_CM_DB_DATABASE" \
      -c "SELECT to_regclass('public.\"insightsProjects\"') IS NOT NULL" | grep -qx t; then
      echo "No migrated CDP database on port 5432. Use an external CDP database, or stop this mode and run: scripts/stacks/run insights --with-cdp" >&2
      exit 1
    fi
    export NUXT_CM_DB_ENABLED=true
    ;;
  false) export NUXT_CM_DB_ENABLED=false ;;
  *) echo "INSIGHTS_USE_LOCAL_CDP must be true or false." >&2; exit 1 ;;
esac

cd "$insights_dir/frontend"
exec pnpm dev --host 127.0.0.1 --port 3000
