// Ceiling for scarfLfxImportToTinybird, which starts the Tinybird job and waits for it.
// Shared with config.ts so SCARF_LFX_JOB_TIMEOUT_SEC always leaves room for the presign,
// the import call and the last poll inside one activity attempt.
export const IMPORT_ACTIVITY_TIMEOUT_SEC = 2 * 60 * 60

// Attempts of each activity, retried with backoff by Temporal. A run whose activity exhausts
// these is marked failed in the ledger; a newer export run of the same table and day
// supersedes it.
export const ACTIVITY_MAX_ATTEMPTS = 3
