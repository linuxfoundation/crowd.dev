// Each job of one scarfLfxImportToTinybird attempt waits for earlier jobs and its send time, then
// for itself, up to SCARF_LFX_JOB_TIMEOUT_SEC each. The 10 minutes left are for the last requests.
export const MAX_JOBS_PER_IMPORT = 2
export const IMPORT_ACTIVITY_TIMEOUT_SEC = 8 * 60 * 60
export const MAX_JOB_TIMEOUT_SEC =
  (IMPORT_ACTIVITY_TIMEOUT_SEC - 10 * 60) / (2 * MAX_JOBS_PER_IMPORT)

// The local activities, among them scarfLfxFinishImport with its two Tinybird count queries of up to
// SCARF_LFX_VERIFY_TIMEOUT_SEC each. The 2 minutes left are for the ledger update.
export const LOCAL_ACTIVITY_TIMEOUT_SEC = 10 * 60
export const MAX_VERIFY_TIMEOUT_SEC = (LOCAL_ACTIVITY_TIMEOUT_SEC - 2 * 60) / 2

export const ACTIVITY_MAX_ATTEMPTS = 3

// Later passes retry a run with a temporary error, 5 minutes apart at first and at most 6 hours
// apart, so these attempts cover an outage of about 22 hours.
export const RUN_MAX_ATTEMPTS = 10
export const RUN_RETRY_FIRST_DELAY_SEC = 5 * 60
export const RUN_RETRY_MAX_DELAY_SEC = 6 * 60 * 60
