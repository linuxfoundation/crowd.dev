import {
  decommissionAllSyncUnits,
  listDeletedIntegrationIdsWithLiveUnits,
} from '@crowd/data-access-layer/src/connectors'
import { type QueryExecutor, dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import { PlatformType } from '@crowd/types'

import { svc } from '../main'

function writerQx(): QueryExecutor {
  return dbStoreQx(svc.postgres.writer)
}

export async function listDeletedGerritIntegrationsWithLiveUnits(): Promise<string[]> {
  return listDeletedIntegrationIdsWithLiveUnits(writerQx(), PlatformType.GERRIT)
}

export async function teardownGerritIntegration(integrationId: string): Promise<number> {
  const decommissioned = await decommissionAllSyncUnits(writerQx(), integrationId)
  svc.log.info(
    { event: 'gerrit_teardown', integrationId, decommissioned },
    'gerrit integration units decommissioned',
  )
  return decommissioned
}
