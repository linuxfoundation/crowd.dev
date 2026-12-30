export interface GerritAccountInfo {
  _account_id: number
  name?: string
  email?: string
  username?: string
  tags?: string[]
}

export interface GerritGroupInfo {
  id?: string
  name?: string
}

export interface GerritChangeMessageInfo {
  id: string
  author?: GerritAccountInfo
  date: string
  message?: string
  tag?: string
  _revision_number?: number
}

export interface GerritSubmitRecordLabel {
  label: string
  status: string
  applied_by?: { _account_id: number }
}

export interface GerritSubmitRecord {
  status: string
  labels?: GerritSubmitRecordLabel[]
}

export interface GerritCommitInfo {
  commit?: string
  parents?: GerritCommitInfo[]
  subject?: string
  message?: string
}

export interface GerritRevisionInfo {
  _number: number
  created: string
  commit?: GerritCommitInfo
}

export interface GerritChangeInfo {
  id: string
  change_id: string
  project: string
  branch: string
  topic?: string
  hashtags?: string[]
  subject: string
  status: 'NEW' | 'MERGED' | 'ABANDONED'
  created: string
  updated: string
  submitted?: string
  _number: number
  owner: GerritAccountInfo
  current_revision?: string
  revisions?: Record<string, GerritRevisionInfo>
  messages?: GerritChangeMessageInfo[]
  reviewers?: Record<string, GerritAccountInfo[]>
  submit_records?: GerritSubmitRecord[]
  _more_changes?: boolean
}

export interface GerritRelatedChangeInfo {
  project: string
  change_id?: string
  commit: GerritCommitInfo
  _change_number?: number
  _revision_number?: number
  _current_revision_number?: number
  status?: string
}

export interface GerritRelatedChanges {
  changes: GerritRelatedChangeInfo[]
}
