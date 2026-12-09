import { safeWrap } from '../../middlewares/errorMiddleware'
import authMe from './authMe'
import authUpdateProfile from './authUpdateProfile'
import ssoCallback from './ssoCallback'

export default (app) => {
  app.put(`/auth/profile`, safeWrap(authUpdateProfile))

  app.get(`/auth/me`, safeWrap(authMe))

  app.post(`/auth/sso/callback`, safeWrap(ssoCallback))
}
