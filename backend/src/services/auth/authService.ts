import jwt from 'jsonwebtoken'
import moment from 'moment'

import { Error401 } from '@crowd/common'
import {
  UserField,
  findUserById,
  lockUserForUpdate,
  setUserJwtTokenInvalidBefore,
} from '@crowd/data-access-layer/src/users'
import { getServiceChildLogger } from '@crowd/logging'

import { API_CONFIG, SSO_CONFIG } from '../../conf'
import SequelizeRepository from '../../database/repositories/sequelizeRepository'
import TenantUserRepository from '../../database/repositories/tenantUserRepository'
import UserRepository from '../../database/repositories/userRepository'
import { optionsPrimaryQx, optionsQx } from '../../database/sequelizeQueryExecutor'
import Roles from '../../security/roles'
import identify from '../../segment/identify'
import track from '../../segment/track'
import TenantService from '../tenantService'
import { canLinkSsoIdentity } from './ssoIdentity'

const log = getServiceChildLogger('AuthService')

async function findSsoUser(providerId, email, options) {
  return (
    (await UserRepository.findByProviderId(providerId, options)) ??
    (await UserRepository.findByEmail(email, options))
  )
}

class AuthService {
  static async handleOnboard(
    currentUser,
    { invitationToken = null, tenantId = null, roles = [] },
    options,
  ) {
    if (roles === undefined) {
      roles = []
    }
    if (invitationToken) {
      try {
        await TenantUserRepository.acceptInvitation(invitationToken, {
          ...options,
          currentUser,
          bypassPermissionValidation: true,
        })
      } catch (error) {
        log.error(error, 'Error handling onboard!')
        // In case of invitation acceptance error, does not prevent
        // the user from sign up/in
      }
    }

    if (tenantId) {
      await new TenantService({
        ...options,
        currentUser,
      }).joinWithDefaultRolesOrAskApproval(
        {
          tenantId,
          roles,
        },
        options,
      )
    } else {
      // In case is single tenant, and the user is signing in
      // with an invited email and for some reason doesn't have the token
      // it auto-assigns it
      await new TenantService({
        ...options,
        currentUser,
      }).joinDefaultUsingInvitedEmail(options.transaction)

      // Creates or join default Tenant
      await new TenantService({
        ...options,
        currentUser,
      }).createOrJoinDefault(
        {
          roles,
        },
        options.transaction,
      )
    }
  }

  static async findByToken(token, options) {
    return new Promise((resolve, reject) => {
      jwt.verify(token, API_CONFIG.jwtSecret, (err, decoded) => {
        if (err) {
          reject(err)
          return
        }

        const { id } = decoded
        const jwtTokenIat = decoded.iat

        Promise.all([
          UserRepository.findById(id, {
            ...options,
            bypassPermissionValidation: true,
          }),
          findUserById(optionsPrimaryQx(options), id, [UserField.JWT_TOKEN_INVALID_BEFORE]),
        ])
          .then(([user, tokenState]) => {
            const isTokenManuallyExpired =
              user &&
              tokenState?.jwtTokenInvalidBefore &&
              moment.unix(jwtTokenIat).isBefore(moment(tokenState.jwtTokenInvalidBefore as Date))

            if (isTokenManuallyExpired) {
              reject(new Error401())
              return
            }

            if (user) {
              user.emailVerified = true
            }

            resolve(user)
          })
          .catch((error) => reject(error))
      })
    })
  }

  static async signinFromSSO(
    provider,
    providerId,
    email,
    emailVerified,
    firstName,
    lastName,
    fullName,
    invitationToken,
    tenantId,
    roles,
    options: any = {},
  ) {
    if (!email) {
      throw new Error('auth-no-email')
    }

    if (roles) {
      roles = AuthService.translateLFRoles(roles)
    }

    const transaction = await SequelizeRepository.createTransaction(options)

    try {
      const transactionOptions = { ...options, transaction }
      let user = await findSsoUser(providerId, email, options)
      if (user) {
        const lockedUserId = user.id
        await lockUserForUpdate(optionsQx(transactionOptions), lockedUserId)
        user = await findSsoUser(providerId, email, transactionOptions)
        if (user && user.id !== lockedUserId) {
          throw new Error401()
        }
      }
      if (user && !canLinkSsoIdentity(user, { provider, providerId, emailVerified })) {
        throw new Error401()
      }
      const issuedAt = moment().startOf('second')
      if (user && (user.provider !== provider || user.providerId !== providerId)) {
        await UserRepository.update(
          user.id,
          {
            firstName,
            lastName,
            provider,
            providerId,
            emailVerified,
          },
          transactionOptions,
        )
        await setUserJwtTokenInvalidBefore(
          optionsQx(transactionOptions),
          user.id,
          issuedAt.toDate(),
        )
      }
      if (user) {
        identify(user)
        track(
          'Signed in',
          {
            [provider]: true,
            email: user.email,
          },
          options,
          user.id,
        )
      }

      if (!user) {
        user = await UserRepository.createFromSocial(
          provider,
          providerId,
          email,
          emailVerified,
          firstName,
          lastName,
          fullName,
          options,
        )
        identify(user)
        track(
          'Signed up',
          {
            [provider]: true,
            email: user.email,
          },
          options,
          user.id,
        )
      }
      if (invitationToken) {
        await this.handleOnboard(
          user,
          { invitationToken, tenantId, roles },
          {
            ...options,
            transaction,
          },
        )
      } else if (user.tenants.length === 0) {
        // if email ends with '@crowd.dev'
        if (email.endsWith('@crowd.dev') && SSO_CONFIG.crowdTenantId) {
          await this.handleOnboard(
            user,
            { tenantId: SSO_CONFIG.crowdTenantId, roles },
            {
              ...options,
              transaction,
            },
          )
        } else if (SSO_CONFIG.lfTenantId) {
          await this.handleOnboard(
            user,
            { tenantId: SSO_CONFIG.lfTenantId, roles },
            {
              ...options,
              transaction,
            },
          )
        } else {
          await this.handleOnboard(
            user,
            { roles },
            {
              ...options,
              transaction,
            },
          )
        }
      } else {
        for (const tenantUser of user.tenants) {
          const tenantUserId = tenantUser.dataValues.id
          await TenantUserRepository.replaceRoles(tenantUserId, roles, {
            ...options,
            transaction,
            currentTenant: {
              id: tenantUser.dataValues.tenantId,
            },
          })
        }
      }

      const token = jwt.sign({ id: user.id, iat: issuedAt.unix() }, API_CONFIG.jwtSecret, {
        expiresIn: API_CONFIG.jwtExpiresIn,
      })

      await SequelizeRepository.commitTransaction(transaction)

      return token
    } catch (error) {
      await SequelizeRepository.rollbackTransaction(transaction)

      throw error
    }
  }

  static translateLFRoles(roles) {
    return roles.map((role) => {
      if (role === 'viewer') {
        return Roles.values.readonly
      }
      return role
    })
  }
}

export default AuthService
