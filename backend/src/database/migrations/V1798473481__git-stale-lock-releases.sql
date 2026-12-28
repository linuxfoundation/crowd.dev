alter table git."repositoryProcessing"
    add column if not exists "staleLockReleases" integer not null default 0,
    add column if not exists "stuckAlertedAt" timestamp with time zone;
