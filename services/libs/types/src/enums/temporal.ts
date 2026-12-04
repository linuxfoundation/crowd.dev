export enum TemporalWorkflowId {
  EMAIL_WEEKLY_ANALYTICS = 'email-weekly-analytics',
  EMAIL_EAGLEEYE_DIGEST = 'email-eagleeye-digest',

  MEMBER_UPDATE = 'member-update',
  ORGANIZATION_UPDATE = 'organization-update',

  MEMBERS_CSV_EXPORTS = 'members-csv-exports',
  ORGANIZATIONS_CSV_EXPORTS = 'organizations-csv-exports',

  MEMBER_BOT_ANALYSIS_WITH_LLM = 'member-bot-analysis-with-llm',
  FAKE_ORGANIZATION_ANALYSIS_WITH_LLM = 'fake-organization-analysis-with-llm',
  ORGANIZATION_PROJECT_MATCH_ANALYSIS_WITH_LLM = 'organization-project-match-analysis-with-llm',
  DELETE_ORPHAN_MEMBER = 'delete-orphan-member',

  BLAST_RADIUS_ANALYSIS = 'blast-radius-analysis',
  SECURITY_CONTACTS_ONDEMAND = 'security-contacts-ondemand',
  MEMBER_CONTRIBUTORS_JOB = 'member-contributors-job',
}
