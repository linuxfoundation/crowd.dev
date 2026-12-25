import { Config } from '@crowd/archetype-standard'
import { Options, ServiceWorker } from '@crowd/archetype-worker'
import { IS_DEV_ENV } from '@crowd/common'
import { registerConnector } from '@crowd/connectors'
import { credlyConnector } from '@crowd/connectors/src/connectors/credly'
import { githubConnector } from '@crowd/connectors/src/connectors/github'
import { octolensConnector } from '@crowd/connectors/src/connectors/octolens'
import { sessionizeConnector } from '@crowd/connectors/src/connectors/sessionize'
import { dummyConnector } from '@crowd/connectors/src/testing/dummyConnector'

import { ACTIVITY_SLOTS } from './runLimits'
import { scheduleCompletenessBackfillSweep } from './schedules/completenessBackfillSweep'
import { scheduleDispatcher } from './schedules/dispatcher'
import { scheduleGithubLifecycleSweep } from './schedules/githubLifecycleSweep'
import { scheduleOctolensDiscovery } from './schedules/octolensDiscovery'
import { scheduleSessionizeEventMatching } from './schedules/sessionizeEventMatching'
import { scheduleStaleGitLocksSweep } from './schedules/staleGitLocksSweep'
import { scheduleWeeklyCompletenessValidation } from './schedules/weeklyCompletenessValidation'

const config: Config = {
  envvars: [],
  producer: {
    enabled: true,
  },
  temporal: {
    enabled: true,
  },
  redis: {
    enabled: true,
  },
}

const DRAIN_TIMEOUT_MS = 9 * 60_000

const options: Options = {
  drainTimeoutMs: DRAIN_TIMEOUT_MS,
  maxConcurrentActivityTaskExecutions: ACTIVITY_SLOTS,
  postgres: {
    enabled: true,
  },
  opensearch: {
    enabled: false,
  },
}

export const svc = new ServiceWorker(config, options)

registerConnector(githubConnector)
registerConnector(octolensConnector)
registerConnector(credlyConnector)
registerConnector(sessionizeConnector)

// POC only: dummy connector drives the control-plane end-to-end in dev
if (IS_DEV_ENV) {
  registerConnector(dummyConnector)
}

setImmediate(async () => {
  await svc.init()

  await scheduleDispatcher()
  await scheduleWeeklyCompletenessValidation()
  await scheduleCompletenessBackfillSweep()
  await scheduleOctolensDiscovery()
  await scheduleGithubLifecycleSweep()
  await scheduleSessionizeEventMatching()
  await scheduleStaleGitLocksSweep()

  await svc.start()
})
