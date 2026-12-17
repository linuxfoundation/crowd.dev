import { LedgerRun } from './types'

export const VERIFICATION_FAILED = 'SCARF_LFX_VERIFICATION_FAILED'

export class LostClaimError extends Error {
  constructor(run: LedgerRun) {
    super(`Claim on ${run.table} ${run.day} ${run.exportId} was taken over by another worker`)
    this.name = 'LostClaimError'
  }
}

export class VerificationError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'VerificationError'
  }
}

// Tinybird can answer a count before a finished job's parts are all visible, so a retry may pass.
export class CountMismatchError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'CountMismatchError'
  }
}
