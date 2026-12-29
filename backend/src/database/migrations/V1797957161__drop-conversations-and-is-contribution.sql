-- activity writes queue behind this lock, so give up quickly instead of blocking them
set local lock_timeout = '5s';

alter table "activityRelations"
    drop column if exists "conversationId",
    drop column if exists "isContribution";

drop table if exists conversations;
