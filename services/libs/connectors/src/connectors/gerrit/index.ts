import type { Manifest } from '../../types'
import { createGerritDeps } from './deps'
import type { GerritDeps } from './deps'
import { gerritActivitySchema } from './mapper'
import { runChangesetsSync } from './syncs/changesets'

export const gerritConnector: Manifest<GerritDeps> = {
  platform: 'gerrit',
  syncs: [
    {
      name: 'changesets',
      cadenceMinutes: 1440,
      schema: gerritActivitySchema,
      run: runChangesetsSync,
    },
  ],
  discover: async () => [],
  createDeps: createGerritDeps,
}
