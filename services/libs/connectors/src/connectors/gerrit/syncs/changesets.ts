import type { SyncContext, SyncOutcome } from '../../../types'
import type { GerritDeps } from '../deps'
import { toChangesetActivities } from '../mapper'
import { runChangeWindowSync } from './changeWindow'

export function runChangesetsSync(ctx: SyncContext<GerritDeps>): Promise<SyncOutcome> {
  return runChangeWindowSync(ctx, toChangesetActivities)
}
