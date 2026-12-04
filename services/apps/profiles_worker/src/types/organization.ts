export interface IOrganizationProfileSyncInput {
  organization: {
    id: string
  }
  syncOptions?: IOrganizationSyncOptions
  recalculateAffiliations?: boolean
  afterMemberId?: string
}

export interface IOrganizationSyncOptions {
  doSync: boolean
  withAggs: boolean
}

export interface FakeOrganizationAnalysisInput {
  organizationId: string
}

export type FakeOrganizationVerdict = 'fake' | 'genuine' | 'unsure'

export interface OrganizationProjectMatchAnalysisInput {
  matchId: string
  organizationId: string
  segmentId: string
  matchedSegmentName: string
}

export interface AnalyzeOrganizationProjectMatchesInput {
  limit?: number
}

export type OrganizationProjectMatchPreviewInput = Omit<
  OrganizationProjectMatchAnalysisInput,
  'matchId'
>
