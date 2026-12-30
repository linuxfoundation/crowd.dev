import type { Manifest } from '../../types'
import { createGerritDeps } from './deps'
import type { GerritDeps } from './deps'
import { gerritActivitySchema } from './mapper'
import { runChangesetCommentsSync } from './syncs/changesetComments'
import { runChangesetsSync } from './syncs/changesets'

export const gerritConnector: Manifest<GerritDeps> = {
  platform: 'gerrit',
  maxConcurrentRuns: 6,
  syncs: [
    {
      name: 'changesets',
      cadenceMinutes: 1440,
      schema: gerritActivitySchema,
      run: runChangesetsSync,
    },
    {
      name: 'changeset-comments',
      cadenceMinutes: 1440,
      schema: gerritActivitySchema,
      run: runChangesetCommentsSync,
    },
  ],
  discover: async () => [],
  createDeps: createGerritDeps,
}
