import { z } from 'zod'

import { getScarfLfxImportConfig } from '../config'

export const LFX_TABLES = [
  'totals',
  'versions',
  'countries',
  'companies',
  'downloaders',
  'company_attributes',
  'company_snapshot',
  'funnel_stages',
  'package_owners',
] as const

export type LfxTable = (typeof LFX_TABLES)[number]

export type LedgerStatus = 'pending' | 'claimed' | 'importing' | 'done' | 'superseded' | 'failed'

export const successMarkerSchema = z.object({
  table: z.enum(LFX_TABLES),
  date: z.iso.date(),
  export_id: z.string().min(1),
  file: z.string().min(1),
  rows: z.number().int().nonnegative(),
  downloads_count: z.number().int().nonnegative().nullable(),
  packages: z.number().int().nonnegative().nullable(),
  duration_ms: z.number().int().nonnegative().nullable().optional(),
  format: z.literal('parquet'),
  source: z.string().nullable().optional(),
  job: z.string().nullable().optional(),
  created_at: z.string().min(1),
})

export type SuccessMarker = z.infer<typeof successMarkerSchema>

export interface RunLocation {
  table: LfxTable
  day: string
  exportId: string
  successKey: string
}

export interface DiscoveredRun {
  day: string
  table: LfxTable
  exportId: string
  dataUri: string
  successUri: string
  rows: number
  downloadsCount: number | null
  packages: number | null
  format: string
  source: string | null
  job: string | null
  exportDurationMs: number | null
  exportedAt: string
}

export interface DiscoveryOptions {
  fullScan?: boolean
}

export interface RunKey {
  day: string
  table: LfxTable
  exportId: string
}

export interface LedgerRun {
  day: string
  table: LfxTable
  exportId: string
  status: LedgerStatus
  dataUri: string
  rows: number
  downloadsCount: number | null
  packages: number | null
  attempts: number
  // ISO string so the run survives Temporal's JSON payloads between activities.
  processingStartedAt: string
}

// The parts of a finished Tinybird job that verifyImport reads. jobId is null when a run had
// nothing to send, an empty append.
export interface ImportedJob {
  datasource: string
  jobId: string | null
  quarantineRows: number
  invalidLines: number
}

export interface ImportResult {
  datasource: string
  jobId: string | null
  importedRows: number | null
  importedDownloadsCount: number | null
}

// A row of scarf_lfx_import_jobs. jobId is null until Tinybird answered the request.
export interface JobRow {
  id: string
  jobId: string | null
  datasource: string | null
  startedAt: Date
  ageMs: number
}

export interface S3Location {
  bucket: string
  prefix: string
}

export type ScarfLfxImportConfig = ReturnType<typeof getScarfLfxImportConfig>

export type ScarfLfxS3Config = ScarfLfxImportConfig['s3']
