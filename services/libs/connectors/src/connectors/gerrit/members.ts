import type { Logger } from '@crowd/logging'
import { type IMemberIdentity, MemberIdentityType, PlatformType } from '@crowd/types'

import type { ConnectorHttp } from '../../http/client'
import { ConnectorError } from '../../http/errors'
import { gerritGet } from './http'
import type { GerritAccountInfo, GerritGroupInfo } from './types'

const DELETED_ACCOUNT_DISPLAY_NAME = 'Deleted User'
const SERVICE_USER_TAG = 'SERVICE_USER'
const SERVICE_USERS_GROUP = 'Service Users'

export type GerritIdentity = Required<
  Pick<IMemberIdentity, 'platform' | 'type' | 'value' | 'sourceId' | 'verified'>
>

export type GerritMember = {
  displayName?: string
  identities: GerritIdentity[]
  attributes: { isBot: boolean }
}

export type GerritReviewer = { name: string; username: string; email: string }

export interface GerritMemberResolver {
  member(accountId: number): Promise<GerritMember>
  reviewer(accountId: number): Promise<GerritReviewer>
}

type LiveAccount = { account: GerritAccountInfo; handle: string; isBot: boolean }

export function createGerritMemberResolver(
  http: ConnectorHttp,
  host: string,
  log: Logger,
): GerritMemberResolver {
  const lookups = new Map<number, Promise<LiveAccount | null>>()

  const lookup = (accountId: number): Promise<LiveAccount | null> => {
    const cached = lookups.get(accountId)
    if (cached) {
      return cached
    }
    const pending = lookUpAccount(http, host, accountId, log)
    pending.catch(() => lookups.delete(accountId))
    lookups.set(accountId, pending)
    return pending
  }

  return {
    member: async (accountId) => {
      const live = await lookup(accountId)
      return live ? toMember(live) : deletedMember(accountId)
    },
    reviewer: async (accountId) => {
      const live = await lookup(accountId)
      return live ? toReviewer(live.account) : deletedReviewer(accountId)
    },
  }
}

async function lookUpAccount(
  http: ConnectorHttp,
  host: string,
  accountId: number,
  log: Logger,
): Promise<LiveAccount | null> {
  let account: GerritAccountInfo
  try {
    account = await gerritGet<GerritAccountInfo>(http, host, `/accounts/${accountId}`, {}, log)
  } catch (err) {
    if (isNotFound(err)) {
      return null
    }
    throw err
  }
  const handle = account.username || account.email
  if (!handle) {
    return null
  }
  const groups = await gerritGet<GerritGroupInfo[]>(
    http,
    host,
    `/accounts/${accountId}/groups`,
    {},
    log,
  )
  return { account, handle, isBot: isServiceUser(account, groups) }
}

function isNotFound(err: unknown): boolean {
  return (
    err instanceof ConnectorError &&
    err.errorClass === 'provider.contract' &&
    err.options?.status === 404
  )
}

function isServiceUser(account: GerritAccountInfo, groups: GerritGroupInfo[]): boolean {
  return (
    (account.tags ?? []).includes(SERVICE_USER_TAG) ||
    groups.some((group) => group.name === SERVICE_USERS_GROUP)
  )
}

function identity(accountId: number, type: MemberIdentityType, value: string): GerritIdentity {
  return { platform: PlatformType.GERRIT, type, value, sourceId: String(accountId), verified: true }
}

function toMember({ account, handle, isBot }: LiveAccount): GerritMember {
  const id = account._account_id
  const identities: GerritIdentity[] = []
  if (account.username) {
    identities.push(identity(id, MemberIdentityType.USERNAME, account.username))
  }
  if (account.email) {
    identities.push(identity(id, MemberIdentityType.EMAIL, account.email))
  }
  if (!account.username) {
    identities.push(identity(id, MemberIdentityType.USERNAME, handle))
  }
  return { displayName: account.name, identities, attributes: { isBot } }
}

function toReviewer(account: GerritAccountInfo): GerritReviewer {
  return {
    name: account.name ?? '',
    username: account.username ?? '',
    email: account.email ?? '',
  }
}

function deletedMember(accountId: number): GerritMember {
  return {
    displayName: DELETED_ACCOUNT_DISPLAY_NAME,
    identities: [identity(accountId, MemberIdentityType.USERNAME, String(accountId))],
    attributes: { isBot: false },
  }
}

function deletedReviewer(accountId: number): GerritReviewer {
  return { name: DELETED_ACCOUNT_DISPLAY_NAME, username: String(accountId), email: '' }
}
