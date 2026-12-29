export enum MemberEnrichmentSource {
  PROGAI = 'progai',
  CLEARBIT = 'clearbit',
  SERP = 'serp',
  PROGAI_LINKEDIN_SCRAPER = 'progai-linkedin-scraper',
  CRUSTDATA = 'crustdata',
}

export enum MemberEnrichmentMaterializedView {
  MEMBERS_GLOBAL_ACTIVITY_COUNT = 'membersGlobalActivityCount',
}

export enum OrganizationEnrichmentSource {
  LFX_INTERNAL_API = 'lfx-internal-api',
}

export enum OrganizationEnrichmentMaterializedView {
  ORGANIZATIONS_GLOBAL_ACTIVITY_COUNT = 'organizationsGlobalActivityCount',
}
