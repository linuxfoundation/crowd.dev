# Snowflake connectors worker

`snowflake-connectors-worker` exports source data from Snowflake to S3 as Parquet, transforms each row into CDP
activities, and sends them to `data_sink_worker`. It runs as a Temporal worker on the `snowflakeConnectors` task queue
and also runs a long-lived consumer loop in the same process.

For where this service sits in the ingestion pipeline, see
[`docs/design/activity-pipeline.md`](../../../docs/design/activity-pipeline.md). Shared Snowflake, S3 and job-table code
lives in [`services/libs/snowflake`](../../libs/snowflake).

## Components

| Component            | Code                                                                    | What it does                                                                                           |
| -------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Export workflow      | `src/workflows/exportWorkflow.ts`, `src/activities/exportActivity.ts`   | Runs `COPY INTO` in Snowflake to write Parquet files to S3, one child workflow per platform and source |
| Transformer consumer | `src/consumer/transformerConsumer.ts`                                   | Claims pending export jobs, reads the Parquet files, transforms rows and emits activities              |
| Cleanup workflow     | `src/workflows/cleanupWorkflow.ts`, `src/activities/cleanupActivity.ts` | Deletes S3 files for jobs that finished cleanly                                                        |
| Integration resolver | `src/core/integrationResolver.ts`                                       | Maps a row's project to a CDP segment and integration                                                  |
| Platform registry    | `src/integrations/index.ts`, `src/integrations/types.ts`                | Lists each platform's data sources, with a query builder and transformer per source                    |

`src/index.ts` starts the worker: it registers both Temporal schedules, starts the consumer, and then starts the
Temporal worker. On `SIGINT` or `SIGTERM` the consumer stops claiming jobs and tries to finish the current one; the process
force-exits after 2 hours, or sooner if the container is killed. An interrupted job keeps `processingStartedAt` with no
`completedAt` or `error`: no consumer claims it again, and the activities it already emitted stay. Re-run it by clearing
`processingStartedAt`.

## Sources

A platform has one or more data sources. Each source maps to a Snowflake table, or a joined set of tables, and has its
own `buildSourceQuery.ts` and `transformer.ts` under `src/integrations/<platform>/<source>/`. Each source is exported,
tracked and transformed on its own.

| Platform       | Source                     | Activity types                                               |
| -------------- | -------------------------- | ------------------------------------------------------------ |
| `cvent`        | `event-registrations`      | `registered-event`, `attended-event`                         |
| `tnc`          | `enrollments`              | `enrolled-certification`, `enrolled-training`                |
| `tnc`          | `certificates`             | `issued-certification`                                       |
| `tnc`          | `courses`                  | `attempted-course`, `attempted-exam`                         |
| `meetings`     | `meeting-attendance`       | `invited-meeting`, `attended-meeting`                        |
| `committees`   | `committees`               | `added-to-committee`, `removed-from-committee`               |
| `key-contacts` | `key-contacts`             | `added-to-key-contact-role`, `removed-from-key-contact-role` |
| `luma`         | `luma-event-registrations` | `registered-event`, `attended-event`                         |

A platform runs only when it is listed in `CROWD_SNOWFLAKE_ENABLED_PLATFORMS`. Code for a platform that is not listed
is never exported or transformed.

To add a platform or a source, use the
[`scaffold-snowflake-connector`](../../../.claude/skills/scaffold-snowflake-connector/SKILL.md) skill. It lists every
touch point, including the `PlatformType` and activity type enums, the activity types migration and the registry entry.

## How it works

### 1. Export

The `snowflake-s3-export` schedule starts `snowflakeS3ExportScheduler` every day at 00:20. For each enabled platform it
starts one `exportSnowflakeData` child workflow per source.

Each child runs `executeExport(platform, sourceName)`:

1. Reads the latest `exportStartedAt` among this source's jobs that completed without an error. With no such job, the
   export is a full export.
2. Calls the source's `buildSourceQuery(sinceTimestamp)`. With a timestamp, the query returns rows updated since then,
   plus every row for projects whose segment was created since then. The TNC sources filter on event time instead
   (enrollment, certificate issue or course action), so a correction to an older TNC record in an existing project is
   not exported again.
3. Runs `COPY INTO` in batches of 10,000 rows. Each batch writes one Parquet file under
   `<CROWD_SNOWFLAKE_S3_BUCKET_PATH>/<platform>/<source>/<yyyy>/<mm>/<dd>/`.
4. Inserts one row per file into `integration."snowflakeExportJobs"`.

Source queries keep only rows whose project matches a CDP segment. Outside production (`NODE_ENV` is not
`production`), each query also limits itself to a single project.

### 2. Transform

The consumer loop claims the oldest unclaimed job with `FOR UPDATE SKIP LOCKED`, so several consumers never take the
same job. For each job it:

1. Looks up the source's transformer from the job's `platform` and `sourceName`.
2. Streams the Parquet rows from S3 and calls `safeTransformRow()` on each. A transformer returns one activity, several
   activities, or `null` to skip the row. A transformer that throws is logged and counted as a skip.
3. Resolves each activity's segment and integration, then sends the activity to `data_sink_worker` in the queue message
   through `DataSinkWorkerEmitter`.
4. Marks the job completed with its metrics, or failed with the error.

When no job is pending, the loop sleeps for 10 seconds and doubles the wait on each empty poll, up to 30 minutes. A
claimed job resets the wait.

### 3. Resolve segment and integration

Every transformed row carries a segment reference built from the row's `PROJECT_SLUG` and `PROJECT_ID` columns. The
resolver matches it, case-insensitively, against a `subproject` segment's `slug` and `sourceId`. Rows with no matching
segment are skipped.

If the segment has no integration for the platform, the resolver creates one with status `done`. A Redis lock stops two
consumers from creating the same integration. Results are cached in Redis for 24 hours, and the cache is warmed at
startup for all enabled platforms.

### 4. Clean up

The `snowflake-s3-cleanup` schedule starts `snowflakeS3CleanupScheduler` every day at 02:00. It deletes the S3 file and
sets `cleanedAt` for each job that completed more than 24 hours ago with no error and zero skipped rows. Files for
failed jobs and jobs with skipped rows stay in S3 for inspection.

### Shared rules in transformers

`src/core/transformerBase.ts` and `src/core/personalEmail.ts` hold rules that every transformer uses:

- `cleanIdentityValue()` treats empty strings and placeholders such as `none`, `null`, `n/a` and `-` as missing.
- `buildMemberIdentities()` adds a verified email identity, plus username identities from the platform username, the
  LFID username or, when neither exists, the email.
  The `luma` transformer builds its own identities instead: Gatewaze emails are unverified, so it adds the email as an
  unverified identity next to a verified username (the LFID username or, without one, the email), as the git
  integration does. Its LFID comes only from the registration's Salesforce user, never from an email match, so
  another account that shares the email can't reassign it.
- `cleanPersonalEmail()` drops known shared meeting-account emails, so they never become member identities.

### Key contact roles

The `key-contacts` source reads one Salesforce row per key contact role and membership term:

- Every role gives an `added-to-key-contact-role` activity dated by the start date of the term.
- A role is exported only when its term has started. The data sink matches an activity by timestamp, so a start date
  that is edited later gives a second added activity; most edits happen while a term is still planned. A role without
  a start date is not exported.
- A deleted role, or one with status `Inactive`, also gives a `removed-from-key-contact-role` activity.
- An `Inactive` role is dated by the end date of the term, because Salesforce has no deactivation date and an ordinary
  edit must not move the activity. A role that is deactivated early is therefore dated at the end of its term.
- A deleted role is dated by its last modification or the end date of the term, whichever is earlier. A deleted row no
  longer changes, so its last modification is the deletion. The end date wins when it is earlier, so a removed activity
  that was stored before the deletion keeps its date.
- A removed activity is never dated in the future. An `Inactive` role whose term has not ended gives only the added
  activity, with a warning in the log. The incremental export selects the role again when the end date passes, and the
  removed activity is stored then. An `Inactive` role without an end date gives only the added activity.
- A removed role that never ran is not exported: its end date, or its deletion, is before its start date.
- If the end date of an `Inactive` role is edited, the next export stores a second removed activity with the new date.
- A term that ends while the status stays `Active` gives no removed activity: nothing changes on the row. The start
  date, end date and status are activity attributes, so a consumer can tell.
- Every membership term is its own role row, so a yearly renewal gives a new added activity for the same person. The
  `isRenewal` attribute is true when the same contact has an earlier term for the same company, project and role. It
  is set at export and does not change on stored activities when an older term is added later.
- A removed activity is never taken back. A role that is set from `Inactive` back to `Active` keeps it.
- An incremental export selects a role when the role or its contact was synced since the last export, so a corrected
  contact email, name or title reaches CDP.
- The LF username is set only when exactly one LF account has the contact email, and no other key contact email maps
  to that LF account. Colleagues who share one LF account stay separate members.
- The contact name loses a company suffix such as `Jane Doe @ Acme`. The contact title is not stored when it is a
  salutation, a placeholder, a role name, an email address, or a copy of the contact or company name.
- The member is linked to the company of the role only when the Salesforce contact belongs to that company. Staff of
  the Linux Foundation or of an agency who act as key contact for many members get the activities, but no work
  experience at those companies. A contact whose title starts with `NLE` (no longer employed) gets no link either.
- A removed role still links the member to the company, without a title and without dates.
- The company is found by its website. Alias domains are stored as unverified identities, because Salesforce copies
  alias lists between accounts and a verified alias would merge different companies. Only a company without a website
  sends its alias domains as verified. An alias that is a free-mail domain, a placeholder or a site that hosts pages of
  many companies is not sent.
- A role gives no company when its account is a test account, is marked "do not use", has a generic name such as
  "Consultant", has markup in its name, or has a website that is a placeholder, a free-mail domain, a hosted site such
  as `acme.wordpress.com`, or a profile page such as `linkedin.com/company/acme`.
- A role is not exported when its contact is a shared mailbox such as `ap@`, "Accounts Payable", "Acme Billing" or
  "Acme China Team", a test record, or has a placeholder name. The lists are in `key-contacts/key-contacts/sharedContact.ts`. A person who
  uses a shared address such as `info@` as their contact email is not exported either. A role that was exported before
  its contact became one of these keeps its activities and gets no removed activity.
- The activity is keyed by the role. If the contact of a role row is replaced, the activities move to the new contact.
- A later change of the LF account or of the company website alone does not select a role again.

## Tables

`integration."snowflakeExportJobs"` holds one row per exported Parquet file.

| Column                     | Meaning                                                                                                                                                                |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `platform`, `"sourceName"` | Which source produced the file                                                                                                                                         |
| `s3_path`                  | Parquet file location (unique)                                                                                                                                         |
| `"exportStartedAt"`        | When the export run started; the next incremental export starts here                                                                                                   |
| `"processingStartedAt"`    | Set when a consumer claims the job                                                                                                                                     |
| `"completedAt"`            | Set when processing finishes, whether it succeeded or failed                                                                                                           |
| `error`                    | Error message for a failed job                                                                                                                                         |
| `"cleanedAt"`              | When the S3 file was deleted                                                                                                                                           |
| `metrics`                  | `exportedRows` and `exportedBytes` from the export, then `transformedCount`, `skippedCount`, `transformSkippedCount`, `resolveSkippedCount` and `processingDurationMs` |

The table is created in `V1771344764__addSnowflakeExportTable.sql` and `V1772548920__addSourceNameToSnowflakeExportJobs.sql`
under `backend/src/database/migrations/`.

The resolver also reads `segments` and reads and writes `integrations`.

## Configuration

| Variable                               | Purpose                                                                          |
| -------------------------------------- | -------------------------------------------------------------------------------- |
| `CROWD_SNOWFLAKE_ENABLED_PLATFORMS`    | Comma-separated platforms to run. Empty means nothing is exported or transformed |
| `CROWD_SNOWFLAKE_ACCOUNT`              | Snowflake account                                                                |
| `CROWD_SNOWFLAKE_USERNAME`             | Snowflake user                                                                   |
| `CROWD_SNOWFLAKE_TOKEN`                | Programmatic access token. When set, it is used instead of the private key       |
| `CROWD_SNOWFLAKE_PRIVATE_KEY`          | Private key for key-pair authentication                                          |
| `CROWD_SNOWFLAKE_DATABASE`             | Snowflake database                                                               |
| `CROWD_SNOWFLAKE_WAREHOUSE`            | Snowflake warehouse                                                              |
| `CROWD_SNOWFLAKE_ROLE`                 | Snowflake role                                                                   |
| `CROWD_SNOWFLAKE_STORAGE_INTEGRATION`  | Snowflake storage integration that `COPY INTO` writes through                    |
| `CROWD_SNOWFLAKE_S3_BUCKET_PATH`       | S3 path prefix for exported files                                                |
| `CROWD_SNOWFLAKE_S3_REGION`            | S3 region                                                                        |
| `CROWD_SNOWFLAKE_S3_ACCESS_KEY_ID`     | S3 credentials used to read and delete files                                     |
| `CROWD_SNOWFLAKE_S3_SECRET_ACCESS_KEY` | S3 credentials used to read and delete files                                     |

The worker also uses the standard CDP Postgres, Redis, Kafka queue and Temporal settings. The four
`CROWD_SNOWFLAKE_S3_*` variables and `CROWD_SNOWFLAKE_STORAGE_INTEGRATION` are required at startup.

## Running locally

The `dev:local` script loads `backend/.env.dist.local` and `backend/.env.override.local`, then runs the worker with
reload on changes in `src/` and `services/libs/`:

```bash
pnpm run dev:local
```

To run an export or a cleanup outside the schedule:

```bash
pnpm run trigger-export
pnpm run trigger-cleanup
```

Both scripts start the workflow on the `snowflakeConnectors` task queue, so a worker must be running to pick it up.

To run the worker in Docker with the rest of the local stack, use `./cli service snowflake-connectors-worker up`.

## Troubleshooting

- **Nothing is exported.** Check that the platform is in `CROWD_SNOWFLAKE_ENABLED_PLATFORMS`. The schedules are
  created once; if `snowflake-s3-export` already exists in Temporal, a change to its schedule in code does not apply
  until the schedule is updated or deleted there.
- **Activities are missing for a project.** Look at `resolveSkippedCount` in the job's `metrics`. A non-zero count means
  the resolver returned nothing for some rows: either no `subproject` segment matches their `PROJECT_SLUG` and
  `PROJECT_ID` (`Segment not found, skipping`), or the integration could not be found after waiting on another
  consumer's creation lock (`Integration not found after lock contention, skipping`). The log line tells them apart.
- **Rows are skipped by the transformer.** Look at `transformSkippedCount` and the `Failed to transform row, skipping`
  log lines, which list the row's keys.
- **A job failed.** Its `error` column holds the message. The S3 file stays in place, but the job is not claimed again.
- **A new source got a full export.** That is expected: a source with no completed job starts without a timestamp.
