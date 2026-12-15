import { Error404, setAttributesDefaultValues } from '@crowd/common'
import { CommonMemberService } from '@crowd/common_services'
import {
  MemberField,
  PgPromiseQueryExecutor,
  dbStoreQx,
  findMemberById,
  findMembersByIdentities,
  insertMemberIdentities,
  pgpQx,
} from '@crowd/data-access-layer'
import {
  fetchGovernanceContactsForEnrichment,
  fetchMembersDueForRefresh,
  fetchNewMembersForEnrichment,
  getIdentitiesExistInOtherMembers as getIdentitiesExistInOthers,
  updateMemberAttributes,
} from '@crowd/data-access-layer/src/old/apps/members_enrichment_worker'
import { MemberSyncService, OrganizationSyncService } from '@crowd/opensearch'
import {
  IAttributes,
  IEnrichableMember,
  IEnrichmentSourceQueryInput,
  IMemberIdentity,
  MemberEnrichmentSource,
  MemberIdentityType,
  PlatformType,
} from '@crowd/types'

import { EnrichmentSourceServiceFactory } from '../factory'
import { svc } from '../service'
import {
  GOVERNANCE_CONTACTS_REFRESH_AFTER_SECONDS,
  GOVERNANCE_CONTACTS_SHARE,
  NEW_MEMBERS_SHARE,
} from '../utils/config'
import { getPriorityArray } from './enrichment'

export async function getEnrichableMembers(
  limit: number,
  sources: MemberEnrichmentSource[],
  enrichGovernanceContacts: boolean,
): Promise<IEnrichableMember[]> {
  const sourceInputs: IEnrichmentSourceQueryInput<MemberEnrichmentSource>[] = sources.map((s) => {
    const srv = EnrichmentSourceServiceFactory.getEnrichmentSourceService(s, svc.log)

    if (!srv.neverReenrich && srv.cacheObsoleteAfterSeconds == null) {
      throw new Error(
        `"${s}" must define cacheObsoleteAfterSeconds if neverReenrich is not enabled`,
      )
    }

    return {
      source: s,
      cacheObsoleteAfterSeconds: srv.cacheObsoleteAfterSeconds,
      enrichableBySql: srv.enrichableBySql,
      neverReenrich: srv.neverReenrich,
    }
  })

  const db = svc.postgres.reader

  const shouldEnrichGovernanceContacts =
    enrichGovernanceContacts && sources.includes(MemberEnrichmentSource.CRUSTDATA)

  const governanceContacts = shouldEnrichGovernanceContacts
    ? await fetchGovernanceContactsForEnrichment(dbStoreQx(db), {
        source: MemberEnrichmentSource.CRUSTDATA,
        refreshAfterSeconds: GOVERNANCE_CONTACTS_REFRESH_AFTER_SECONDS,
        limit: Math.round(limit * GOVERNANCE_CONTACTS_SHARE),
      })
    : []

  const governanceContactIds = new Set(governanceContacts.map((member) => member.id))
  const isNotGovernanceContact = (member: IEnrichableMember) => !governanceContactIds.has(member.id)

  const regularLimit = limit - governanceContacts.length
  const newMembersLimit = Math.round(regularLimit * NEW_MEMBERS_SHARE)

  const newMembers = (await fetchNewMembersForEnrichment(db, regularLimit, sourceInputs)).filter(
    isNotGovernanceContact,
  )
  const refreshMembers = (
    await fetchMembersDueForRefresh(
      db,
      regularLimit - Math.min(newMembers.length, newMembersLimit),
      sourceInputs,
    )
  ).filter(isNotGovernanceContact)
  const selectedNewMembers = newMembers.slice(0, regularLimit - refreshMembers.length)

  svc.log.info(
    {
      governanceContacts: governanceContacts.length,
      newMembers: selectedNewMembers.length,
      refreshMembers: refreshMembers.length,
    },
    'Selected members for enrichment',
  )

  const members = [...governanceContacts, ...selectedNewMembers, ...refreshMembers]

  if (!shouldEnrichGovernanceContacts) {
    return members
  }

  return members.map((member) => ({
    ...member,
    isGovernanceContact: member.identities.some(
      (identity) =>
        identity.verified &&
        identity.platform === PlatformType.COMMITTEES &&
        identity.type === MemberIdentityType.EMAIL,
    ),
  }))
}

export async function getMemberById(memberId: string): Promise<boolean> {
  const qx = pgpQx(svc.postgres.reader.connection())
  const member = await findMemberById(qx, memberId, [MemberField.ID])
  return !!member
}

const memberSyncService = new MemberSyncService(
  svc.redis,
  svc.postgres.writer,
  svc.opensearch,
  svc.log,
)

const organizationSyncService = new OrganizationSyncService(
  svc.postgres.writer,
  svc.opensearch,
  svc.log,
)

export async function syncMembersToOpensearch(input: string): Promise<void> {
  await memberSyncService.syncMembers(input)
}

export async function syncOrganizationsToOpensearch(input: string[]): Promise<void> {
  await organizationSyncService.syncOrganizations(input)
}

export async function getIdentitiesExistInOtherMembers(
  excludeMemberId: string,
  identities: IMemberIdentity[],
): Promise<IMemberIdentity[]> {
  const db = svc.postgres.reader
  return getIdentitiesExistInOthers(db, excludeMemberId, identities)
}

export async function updateMemberWithEnrichmentData(
  memberId: string,
  identities: IMemberIdentity[],
  attributes?: IAttributes,
): Promise<void> {
  await svc.postgres.writer.connection().tx(async (tx) => {
    if (identities.length > 0) {
      const qx = new PgPromiseQueryExecutor(tx)

      // Unverified identities aren't unique in the db, so the same handle or
      // email can sit on several members. Skip the ones already taken.
      const unverified = identities.filter((identity) => !identity.verified)

      const owners =
        unverified.length > 0
          ? await findMembersByIdentities(qx, unverified, memberId)
          : new Map<string, string>()

      const identitiesToInsert = identities
        .filter(
          (identity) =>
            Boolean(identity.verified) ||
            !owners.has(`${identity.platform}:${identity.type}:${identity.value.trim()}`),
        )
        .map((identity) => ({
          memberId,
          platform: identity.platform,
          value: identity.value,
          type: identity.type,
          verified: identity.verified || false,
          source: 'enrichment',
        }))

      if (identitiesToInsert.length > 0) {
        await insertMemberIdentities(qx, identitiesToInsert)
      }
    }
    if (attributes) {
      const priorities = await getPriorityArray()
      await updateMemberAttributes(
        tx,
        memberId,
        await setAttributesDefaultValues(attributes, priorities),
      )
    }
  })
}

export async function mergeMembers(
  primaryMemberId: string,
  secondaryMemberId: string,
): Promise<void> {
  const qx = pgpQx(svc.postgres.writer.connection())
  const memberService = new CommonMemberService(qx, svc.temporal, svc.log)

  try {
    await memberService.merge(primaryMemberId, secondaryMemberId)
  } catch (error) {
    if (error instanceof Error404) {
      svc.log.info(
        { primaryMemberId, secondaryMemberId },
        'Skipping merge, member no longer exists',
      )
      return
    }

    svc.log.error({ err: error }, 'Failed to merge members')
    throw error
  }
}
