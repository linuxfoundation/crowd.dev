drop materialized view if exists
    "memberEnrichmentMonitoringTotal",
    "memberEnrichmentMonitoringClearbit",
    "memberEnrichmentMonitoringCrustdata",
    "memberEnrichmentMonitoringProgaiGithub",
    "memberEnrichmentMonitoringProgaiLinkedin",
    "memberEnrichmentMonitoringSerp",
    "memberEnrichmentMonitoringEntityUpdates",
    "memberEnrichmentMonitoringLLMQueries",
    organization_total_members_barcelona,
    misha_blah_segments;

drop table if exists
    "conversationSettings",
    "eagleEyeActions",
    "eagleEyeContents",
    "old_memberTags",
    old_tags,
    awsdms_ddl_audit,
    "githubInstallations",
    files,
    type_map;

drop table if exists
    members_backup_16_06_2025,
    member_identities_backup_16_06_2025,
    member_organizations_backup_16_06_2025,
    member_attribute_backup_2025_10_04,
    "activityRelations_10_11_2026",
    "activityRelationsNullChannelKeys_10_11_2026",
    "activityRelationsNullChannelBatches_10_11_2026",
    "activityRelationsNullChannelProgress_10_11_2026",
    "memberSegmentsAgg_25_11_2026",
    "organizationSegmentsAgg_25_11_2026",
    insights_projects_backup_20_04_2026,
    segments_backup_20_04_2026,
    integration.integrations_settings_backup_02_13_2026,
    integration.integrations_backup_02_24_2026,
    integration.integrations_settings_backup_02_28_2026,
    integration.nango_cursors_25_10_2026,
    integration.nango_cursors_30_10_2026;
