import { Config } from '@crowd/archetype-standard'
import { Options, ServiceWorker } from '@crowd/archetype-worker'
import { SlackChannel } from '@crowd/slack'

import { getPackagesTinybirdToken, getScarfLfxImportConfig } from '../config'
import { scheduleScarfLfxDiscovery } from '../scarf-lfx/schedule'

// Own ServiceWorker, because the activity cap is the import concurrency: each file check and
// each Tinybird job holds one slot. The short steps are local activities and need none.
const config: Config = {
  envvars: [],
  producer: { enabled: false },
  temporal: { enabled: true },
  redis: { enabled: false },
}

const options: Options = {
  postgres: { enabled: false }, // packages-db is managed via getPackagesDb()
  maxConcurrentActivityTaskExecutions: 3,
  alertChannel: SlackChannel.CDP_AKRITES_ALERTS,
}

const svc = new ServiceWorker(config, options)

setImmediate(async () => {
  // Fail at startup, not on the first activity, when the S3 or Tinybird env is missing.
  getScarfLfxImportConfig()
  getPackagesTinybirdToken()
  await svc.init()
  await scheduleScarfLfxDiscovery(svc)
  await svc.start()
})
