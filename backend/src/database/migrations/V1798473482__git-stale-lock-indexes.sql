-- A failed concurrent build leaves an INVALID index, which IF NOT EXISTS skips: check indisvalid.
create index concurrently if not exists "ix_git_repositoryProcessing_in_progress"
    on git."repositoryProcessing" ("lockedAt")
    where "state" = 'processing' or "lockedAt" is not null;
create index concurrently if not exists "ix_git_repositoryProcessing_stuck_unalerted"
    on git."repositoryProcessing" ("updatedAt")
    where "state" = 'stuck' and "stuckAlertedAt" is null;
