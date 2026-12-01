export type SystemSettingTypes = {
  memberDisplayAggsLastSyncedAt: { timestamp: string }
  organizationDisplayAggsLastSyncedAt: { timestamp: string }
  memberCountryInferenceLastSyncedAt: { timestamp: string }
  organizationCountryInferenceLastSyncedAt: { timestamp: string }
  organizationSlugsSeededAt: { timestamp: string }
  organizationSlugRenamesCheckedAt: {
    timestamp: string
    failing?: Record<string, { firstFailedAt: string; updatedAt: string }>
  }
}

export type SystemSettingKey = keyof SystemSettingTypes
