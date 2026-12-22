create table "pccGithubOrgDecisions" (
    id             uuid primary key default gen_random_uuid(),
    "githubOrg"    text not null check ("githubOrg" = lower("githubOrg")),
    "pccProjectId" text not null,
    decision       text not null
                   check (decision in ('hold', 'fix-in-pcc', 'connect')),
    reason         text not null,
    note           text,
    "decidedBy"    text not null,
    "createdAt"    timestamp with time zone not null default now(),
    "updatedAt"    timestamp with time zone not null default now(),
    unique ("githubOrg", "pccProjectId")
);
