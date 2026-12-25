alter table git."repositoryProcessing"
    add column if not exists "staleLockReleases" integer not null default 0;
