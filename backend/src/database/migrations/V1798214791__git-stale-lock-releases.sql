alter table git."repositoryProcessing"
    add column if not exists "staleLockReleases" integer not null default 0;

create index if not exists "ix_git_repositoryProcessing_in_progress"
    on git."repositoryProcessing" ("lockedAt")
    where "state" = 'processing' or "lockedAt" is not null;
