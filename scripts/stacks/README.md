# scripts/stacks: native dev and test stacks (prototype)

Runs local infrastructure as native processes under process-compose, with binaries from a
pinned nixpkgs (`nix/stacks.nix`), instead of the docker compose files driven by `scripts/cli`.
Separate from `scripts/cli`; nothing there changes.

## Usage

```sh
scripts/stacks/run up                      # default: CDP scaffold
scripts/stacks/run up db migrate-db redis   # only these and their dependencies
scripts/stacks/run insights                # sibling Insights Nuxt UI, no Docker
scripts/stacks/run insights --with-cdp      # UI + all three migrated native CDP databases
scripts/stacks/run test                    # migrate and keep the test databases running
scripts/stacks/run vitest                  # run Vitest after both test migrations succeed
scripts/stacks/run ci                      # migrate, run server tests, and return the exit code
scripts/stacks/run status                  # active mode and processes
scripts/stacks/run down                    # stop whichever mode is active
scripts/stacks/run reset <mode>            # explicitly delete that mode's state after down
```

Only one mode runs at a time. Use `down` before switching modes. PostgreSQL data survives shutdown;
Tinybird Local is disposable and starts fresh next time. The launcher uses Perl for the shared runtime lock.

After a supervisor crash, `down` clears a stale socket if none of the mode's known ports are in use
and none of its recorded PostgreSQL PIDs are alive. If it reports a process or listener, identify
and stop it before retrying `down` or `reset`. The launcher does not kill processes based on port alone.

Both `vitest` and `ci` verify that the test databases belong to this runtime before launching tests.
To filter CI tests, use `TEST_ARGS="services/libs/data-access-layer" scripts/stacks/run ci`.

The first run builds the pinned Nix tools for the selected profile. Insights alone needs only
process-compose; with CDP it shares the PostgreSQL/Flyway tool bundle with the test stack. Only
`scaffold` pulls the full tool bundle, including Kafka. The wrapper caches each
result under `~/.local/state/crowd-stacks/nix-env-<profile>` and rebuilds when `nix/*.nix` changes.
Nix uses automatic build parallelism; set `CROWD_NIX_MAX_JOBS` to cap it. State and logs live under
each stack's subdirectory (override the root with `CROWD_STACKS_STATE`).

## Layout

- `run`: wrapper. Builds the nix env when `nix/` changes, puts it first on PATH, calls process-compose.
- `common/bin/`: one launcher per service (`run-postgres.sh`, `run-flyway.sh`, `run-redis.sh`,
  `run-temporal.sh`, `run-kafka.sh`, `run-tinybird.sh`, `run-tinybird-migrate.sh`).
- `run-flyway.sh <cluster> <port> <db> <migrations dir> [bootstrap.sql] [--recreate]`: creates and migrates the
  database. Readiness and create/drop SQL use private, port-specific Unix sockets. When the state
  path is too long, both Postgres and the supervisor put their sockets under a short private path
  in `/tmp`; data and logs stay under the configured state root. Flyway uses
  loopback TCP only after verifying the server's data directory. `--recreate` drops the test DB first.
- `<stack>/env`: ports and state dir; `<stack>/process-compose.yaml`: processes and dependencies.

## Stacks

- `test`: Postgres on 5440 with a migrated `test_template` (cloned per vitest worker by
  `@crowd/test-kit`), packages-db on 5441 for the `*.integration.test.ts` suites that skip without
  `CROWD_PACKAGES_DB_*`. fsync is off. Test ports are distinct from the development ports.
- `scaffold`: crowd-web (5432), product-db (5433), packages-db (5434), Redis (6379), Temporal
  (7233, UI 8233), Kafka KRaft (9092/9093), tinybird-local
  (7181, still docker) with the pipes `scripts/cli` pushes. Same ports as `scripts/scaffold.yaml`, so
  it can't run alongside the docker scaffold.

- `insights`: Nuxt on loopback port 3000. No containers or scaffold processes by default.

Not covered yet: OpenSearch, kafka-connect, nango, s3-ninja, sequin, nginx. Use the existing Docker
OpenSearch service if you need search locally. Before adding native OpenSearch, verify the package
and native plugins on each supported host platform and test CDP index creation and queries.

## Develop the Insights UI

Set up the sibling `../insights` checkout with Node 24, pnpm, and workspace dependencies
(see `insights/docs/knowledge/local-setup.md`). Set `NUXT_TINYBIRD_TOKEN` in `insights/frontend/.env`
with read access to the project and widget pipes and set `NUXT_TINYBIRD_BASE_URL` for that workspace.
The launcher doesn't copy credentials or change the dotenv file. Set `INSIGHTS_DIR` to an absolute
path if developing in a different Insights checkout.

```sh
scripts/stacks/run insights
# Open http://localhost:3000 and choose a project. The existing screen is /project/<slug>/popularity.
```

Nuxt serves both the UI and its server-side `/api/widget/**` routes. It talks directly to Tinybird,
not the CDP HTTP API. Use a Tinybird dev workspace or mocked widget responses for new Adoption
endpoints; the production data alone won't create the tab or its new pipes. This profile does not
start the import job or seed either Postgres database.

The Adoption tab (ops#1488) is off by default. To preview it, set these in `insights/frontend/.env`:

```dotenv
NUXT_PUBLIC_ADOPTION_TAB_ENABLED=true
NUXT_ADOPTION_FIXTURES=usage
```

Run `scripts/stacks/run insights` and open http://localhost:3000/project/k8s/adoption. The
fixture can also be `registry` or `empty`. Fixtures are ignored outside `nuxt dev`.

If the UI needs CDP Postgres (for example collections), run both in one process-compose session:

```sh
scripts/stacks/run insights --with-cdp
```

Nuxt waits for the `crowd-web` (5432), `product-db` (5433), and `packages-db` (5434) migrations.
Only `crowd-web` is used directly by the UI. No other scaffold services start. Use
`scripts/stacks/run down` to stop the UI and all three databases. The database files live
under `insights`, separately from `scaffold`. To use a CDP database managed outside this launcher
(e.g. by the Docker scaffold), run `INSIGHTS_USE_LOCAL_CDP=true scripts/stacks/run insights` instead.

The local CDP DB is empty of project fixtures after migrations. The launcher keeps Postgres and
Temporal settings on loopback, uses local Nuxt mode, and leaves Redis unconfigured. It does not
start the separate Insights database; DB-backed features like login aren't part of the UI-only setup.

## Differences from the docker path

- Tools come from the pinned nixos-26.11 snapshot, except PostgreSQL 14 and `pg_partman`, which
  stay on a separate pin to preserve compatibility with the current local clusters and CI.
- Flyway from nixpkgs instead of the 7.8.1 image. It needs `-postgresql.transactional.lock=false`,
  or `CREATE INDEX CONCURRENTLY` migrations hang.
- The tinybird admin token goes to `<state>/tinybird.env`; `backend/.env.override.local` is not edited.
- The native Kafka version follows the Nix pin, not the Docker image tag.
