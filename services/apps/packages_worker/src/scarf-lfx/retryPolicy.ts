// Shared with config.ts, so SCARF_LFX_JOB_TIMEOUT_SEC always leaves room for the presign, the
// import call and the last poll inside one attempt of scarfLfxImportToTinybird.
export const IMPORT_ACTIVITY_TIMEOUT_SEC = 2 * 60 * 60

export const ACTIVITY_MAX_ATTEMPTS = 3

// Later passes retry a run with a temporary error, 5 minutes apart at first and at most 6 hours
// apart, so these attempts cover an outage of about 22 hours.
export const RUN_MAX_ATTEMPTS = 10
export const RUN_RETRY_FIRST_DELAY_SEC = 5 * 60
export const RUN_RETRY_MAX_DELAY_SEC = 6 * 60 * 60
