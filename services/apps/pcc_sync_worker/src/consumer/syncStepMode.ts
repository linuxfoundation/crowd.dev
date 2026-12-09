export type SyncStepMode = 'off' | 'dry-run' | 'on'

export function readSyncStepMode(raw: string | undefined): SyncStepMode {
  return raw === 'on' || raw === 'dry-run' ? raw : 'off'
}

export function effectiveSyncStepMode(mode: SyncStepMode, syncIsDryRun: boolean): SyncStepMode {
  if (mode === 'off') return 'off'
  return syncIsDryRun ? 'dry-run' : mode
}
