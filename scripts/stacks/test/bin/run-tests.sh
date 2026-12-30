#!/usr/bin/env bash
# Runs the vitest server project against the test stack. Extra args go to vitest,
# e.g. TEST_ARGS="services/libs/data-access-layer" scripts/stacks/run ci
source "$(dirname "$0")/../../common/bin/_common.sh"
cd "$ROOT"

exec 8>>"$STATE_DIR/../.vitest.lock"
if ! perl -MFcntl=:flock -e 'exit(flock(STDIN, LOCK_EX | LOCK_NB) ? 0 : 1)' <&8; then
  echo 'Error: server tests are already running against this test stack.' >&2
  exit 1
fi

require_owned_postgres test-db "$TEST_DB_PORT"
require_owned_postgres test-packages-db "$TEST_PACKAGES_DB_PORT"

export NODE_ENV=test
export DB_HOST=127.0.0.1 DB_PORT="$TEST_DB_PORT" DB_USER=postgres DB_PASSWORD="$PG_PASSWORD"
export CROWD_PACKAGES_DB_WRITE_HOST=127.0.0.1 CROWD_PACKAGES_DB_READ_HOST=127.0.0.1
export CROWD_PACKAGES_DB_PORT="$TEST_PACKAGES_DB_PORT" CROWD_PACKAGES_DB_DATABASE=packages-db
export CROWD_PACKAGES_DB_USERNAME=postgres CROWD_PACKAGES_DB_PASSWORD="$PG_PASSWORD"

# shellcheck disable=SC2086
exec node_modules/.bin/vitest run --project server ${TEST_ARGS:-} "$@"
