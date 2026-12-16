// Shared with config.ts, so SCARF_LFX_JOB_TIMEOUT_SEC always leaves room for the presign, the
// import call and the last poll inside one attempt of scarfLfxImportToTinybird.
export const IMPORT_ACTIVITY_TIMEOUT_SEC = 2 * 60 * 60

export const ACTIVITY_MAX_ATTEMPTS = 3
