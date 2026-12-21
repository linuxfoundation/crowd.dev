drop index concurrently if exists "ix_members_updatedAt";
drop index concurrently if exists idx_lower_displayname;
drop index concurrently if exists members_tenantid_createdat_idx;
drop index concurrently if exists ix_members_tenantid;
drop index concurrently if exists "ix_members_attributes_isBot";

drop index concurrently if exists "idx_memberIdentities_platform_type_lower_value_memberId";
drop index concurrently if exists "idx_memberIdentities_email_verified_trgm";

drop index concurrently if exists "organizationIdentities_createdAt_index";
drop index concurrently if exists "ix_organizationIdentities_tenantId";
