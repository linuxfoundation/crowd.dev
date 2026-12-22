-- global member activity counts
drop materialized view if exists "membersGlobalActivityCount" cascade;
create materialized view "membersGlobalActivityCount" as
select msa."memberId",
    sum(msa."activityCount") AS total_count
from "memberSegmentsAgg" msa
where msa."segmentId" IN (
        select id
        from segments
        where "grandparentId" is not null
            and "parentId" is not null
    )
group by msa."memberId";
create unique index ix_member_global_activity_count_member_id on "membersGlobalActivityCount" ("memberId");
create index ix_member_global_activity_count on "membersGlobalActivityCount" (total_count);
