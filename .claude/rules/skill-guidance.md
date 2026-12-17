---
description: Guides Claude to suggest the right skill based on user intent
paths:
  - '*'
---

# Available Skills

This project has guided skills for common workflows. **Proactively suggest the relevant skill** when a user's request matches one of these:

| Skill                             | When to Suggest                                                                                     |
| --------------------------------- | --------------------------------------------------------------------------------------------------- |
| `/commit`                         | Commit staged changes, generate a commit message, "commit this", "make a commit"                    |
| `/preflight`                      | Before submitting a PR, check if code is ready, validate changes, verify a branch, run all checks   |
| `/dco`                            | PR failing DCO check, missing Signed-off-by, sign-off forgotten on a commit                         |
| `/review`                         | Review changes before a push, the push gate blocked, re-review after fixes, "review this"           |
| `/review-pr`                      | Review someone else's PR and draft GitHub comments (runs `/review` for the bug hunt)                |
| `/adr`                            | Record an architecture decision, choose between frameworks/libraries/patterns, query past decisions |
| `/scaffold-snowflake-connector`   | Add a new Snowflake-connector data source or integration                                            |
| `/packages-worker-setup`          | First-time setup of packages-db and github-repos-enricher for a new engineer                        |
| `/packages-worker-add-entrypoint` | Scaffold a new sibling worker inside packages_worker (npm, OSV, scorecard, etc.)                    |
| `/write-unit-tests`               | Add or improve Vitest unit tests for business logic, DAL, or server modules                         |
| `/write-api-e2e-tests`            | Add or change Public API e2e / smoke / contract tests                                               |
| `/fix-vulns-git-integration`      | Triage Dependabot alerts and validate dependency bumps for the git_integration worker               |
| `/tb-quarantine-triage`           | Investigate Tinybird quarantine failures, file GitHub issues, create fix worktrees                  |
| `/tinybird`                       | Update/push a Tinybird pipe or datasource, staging vs prod Tinybird workspace, `tb push`/`tb pull`  |
| `/fix-security-finding`           | Fix a Claude Security finding from an ops `security` issue, or resolve it after the fix merges      |

## Trigger Phrases

**`/preflight`** — match any of these intents:

- "Ready for PR", "Check my code", "Validate changes", "Before I submit"
- "Is my branch ready?", "Run checks", "Lint and build", "Pre-PR validation"
- Any indication that development work is finished

**`/dco`** — match any of these intents:

- "DCO check failing", "Missing sign-off", "Signed-off-by"
- "DCO bot blocked my PR", "forgot --signoff"
- Any mention of the DCO Probot check

**`/review`** — match any of these intents:

- "Review this", "review my changes", "is this ready to push?", "look over the diff"
- The push gate blocked a `git push`, or Important findings were just fixed
- Any workflow step that calls for a code reviewer (superpowers reviewer dispatch, final branch review)
- Any `git push` about to happen without a clean local review

**`/review-pr`** — match any of these intents:

- "Review this PR", "Check PR quality", "Audit code changes", draft comments on a PR
- "Review #123", "Is this PR ready to merge?"
- Reviewing or auditing a pull request authored by someone else

**`/adr`** — match any of these intents:

- "Record this decision", "Let's write an ADR", "ADR for…"
- "Why did we choose X?", "What was the reason for…"
- "Should we use X or Y?" when the choice is architectural (framework, database, pattern, API style)
- "Document this trade-off", "Capture this as an ADR"
- Any moment where a significant technical alternative was considered and rejected
- Discussions about the patterns in transition (Sequelize → pg-promise, classes → functions, etc.)

**`/scaffold-snowflake-connector`** — match any of these intents:

- "Add a new Snowflake connector", "New integration for [platform]"
- "Scaffold a new data source", anything about adding a platform to `snowflake_connectors`

**`/packages-worker-setup`** — match any of these intents:

- "Set up packages worker", "how do I run the enricher", "first time on this branch"
- "Get packages-db running", "packages-db won't start", "ENRICHER_GITHUB_TOKENS"
- Any first-time setup question specific to `packages_worker` or `packages-db`

**`/packages-worker-add-entrypoint`** — match any of these intents:

- "Add a new packages worker", "scaffold a sibling worker", "new entry point in packages_worker"
- "Add npm ingestion", "add OSV worker", "add scorecard runner"
- Any request to create a new `src/bin/*.ts` worker inside `packages_worker`

**`/write-unit-tests`** — match any of these intents:

- "Write unit tests", "add a unit test", "cover this with Vitest"
- "Test this function", "add DAL tests", "unit test for affiliations/merges/inference"
- Any request for focused server/unit test coverage (not HTTP/API contract tests)
- Not for `packages_worker` (excluded from `pnpm test:server` for now)

**`/write-api-e2e-tests`** — match any of these intents:

- "Write API e2e tests", "add smoke tests", "Public API contract tests"
- "Cover this endpoint end-to-end", "API regression test"
- Any request for HTTP/API e2e coverage of Public API behaviour

**`/fix-vulns-git-integration`** — match any of these intents:

- "Fix vulns", "bump deps", "dependabot triage", "security alerts"
- "Are the git-integration deps vulnerable?", "review dependabot PRs"
- Any request about vulnerabilities or dependency bumps in `git_integration`

**`/tinybird`** — match any of these intents:

- "Update a pipe", "push to Tinybird", "tb push", "tb pull"
- "Change a datasource", "add a field to a Tinybird pipe"
- "Staging vs prod Tinybird workspace", "deploy a Tinybird endpoint"

**`/fix-security-finding`** — match any of these intents:

- "Fix security finding", "Fix ops issue 1234", "Work on a Claude Security finding"
- "Resolve the finding", "The security fix merged"
- Any mention of a Claude Security finding or a `[Security] crowd.dev:` issue in lfx-cdp-insights-ops
