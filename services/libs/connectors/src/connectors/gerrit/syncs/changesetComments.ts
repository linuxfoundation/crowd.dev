import type { SyncContext, SyncOutcome } from '../../../types'
import type { GerritDeps } from '../deps'
import { toChangeCommentActivities } from '../mapper'
import { runChangeWindowSync } from './changeWindow'

export function runChangesetCommentsSync(ctx: SyncContext<GerritDeps>): Promise<SyncOutcome> {
  return runChangeWindowSync(ctx, toChangeCommentActivities)
}
