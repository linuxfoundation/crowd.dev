import type { Logger } from '@crowd/logging'
import { getServiceChildLogger } from '@crowd/logging'

import type { ConnectorHttp } from '../../http/client'
import type { DepsFactoryInput } from '../../types'
import { parseGerritChannel } from './channel'
import { createGerritHttp } from './http'
import { createGerritMemberResolver } from './members'
import type { GerritMemberResolver } from './members'

export interface GerritDeps {
  host: string
  project: string
  http: ConnectorHttp
  members: GerritMemberResolver
  log: Logger
}

export function createGerritDeps({ channelId }: DepsFactoryInput): GerritDeps {
  const { host, project } = parseGerritChannel(channelId)
  const log = getServiceChildLogger('gerrit-connector')
  const http = createGerritHttp(log)
  return { host, project, http, members: createGerritMemberResolver(http, host, log), log }
}
