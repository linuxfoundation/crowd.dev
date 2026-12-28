create table "pccGithubOrgConnections" (
    id             uuid primary key default gen_random_uuid(),
    "githubOrg"    text not null check ("githubOrg" = lower("githubOrg")),
    "pccProjectId" text not null,
    "segmentId"    uuid not null,
    "repoUrls"     text[] not null,
    "connectedAt"  timestamp with time zone not null default now()
);

create index "pccGithubOrgConnections_githubOrg_pccProjectId"
    on "pccGithubOrgConnections" ("githubOrg", "pccProjectId");
