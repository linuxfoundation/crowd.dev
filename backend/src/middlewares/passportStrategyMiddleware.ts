import passport from 'passport'

import { getServiceLogger } from '@crowd/logging'

import { SLACK_CONFIG } from '../conf'
import { getSlackStrategy } from '../services/auth/passportStrategies/slackStrategy'

const log = getServiceLogger()

export async function passportStrategyMiddleware(req, res, next) {
  try {
    // if (TWITTER_CONFIG.clientId) {
    //   passport.use(getTwitterStrategy(req.redis, req.log))
    // }

    if (SLACK_CONFIG.clientId) {
      passport.use(getSlackStrategy())
    }
  } catch (error) {
    log.error(error, 'Error getting some passport strategies!')
  } finally {
    next()
  }
}
