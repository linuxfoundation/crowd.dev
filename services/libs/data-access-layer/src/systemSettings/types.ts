export type OrganizationSlugRenameFailures = Record<
  string,
  { firstFailedAt: string; updatedAt: string; baseSlug: string; gaveUp?: boolean }
>

export type SystemSettingTypes = {
  memberDisplayAggsLastSyncedAt: { timestamp: string }
  organizationDisplayAggsLastSyncedAt: { timestamp: string }
  memberCountryInferenceLastSyncedAt: { timestamp: string }
  organizationCountryInferenceLastSyncedAt: { timestamp: string }
  organizationSlugsSeededAt: { timestamp: string }
  organizationSlugRenamesCheckedAt: {
    timestamp: string
    failing?: OrganizationSlugRenameFailures
  }
}

export type SystemSettingKey = keyof SystemSettingTypes
