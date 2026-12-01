import { randomUUID } from 'crypto'

import lodash from 'lodash'

import { IRepositoryOptions } from '@/database/repositories/IRepositoryOptions'
import MemberOrganizationRepository from '@/database/repositories/memberOrganizationRepository'
import { optionsQx } from '@/database/sequelizeQueryExecutor'
import getObjectWithoutKey from '@/utils/getObjectWithoutKey'
import {
  captureApiChange,
  organizationMergeAction,
  organizationUnmergeAction,
} from '@crowd/audit-logs'
import {
  Error400,
  Error404,
  Error409,
  generateOrganizationNameVariants,
  mergeObjects,
  normalizeHostname,
} from '@crowd/common'
import {
  markOrganizationsChanged,
  roleExistsInArray,
  signalMemberUpdate,
  unmergeRoles,
} from '@crowd/common_services'
import {
  addMemberRole,
  moveMembersBetweenOrganizations,
  removeMemberRole,
} from '@crowd/data-access-layer'
import { hasLfxMembership } from '@crowd/data-access-layer/src/lfx_memberships'
import { applyOrganizationAffiliationPolicyToMembers } from '@crowd/data-access-layer/src/member-organization-affiliation'
import { deleteOrganizationSegmentAffiliations } from '@crowd/data-access-layer/src/member_segment_affiliations'
import {
  addMergeAction,
  queryMergeActions,
  setMergeAction,
} from '@crowd/data-access-layer/src/mergeActions/repo'
import { removeOrganizationMergeSuggestions } from '@crowd/data-access-layer/src/org_merge'
import {
  OrganizationField,
  addOrgsToSegments,
  approvePendingOrganizationProjectMatches,
  deleteFakeOrganizationSuggestion,
  deleteOrgAttributes,
  deleteOrganizationAttributes,
  findOrgAttributes,
  findOrgById,
  markOrgAttributeDefault,
  moveOrgAttributes,
  recalculateOrgAttributeDefaults,
  restoreAfterUnmerge,
  upsertOrgAttributes,
  upsertOrgIdentities,
} from '@crowd/data-access-layer/src/organizations'
import { ORG_DB_ATTRIBUTES } from '@crowd/data-access-layer/src/organizations/attributesConfig'
import {
  decrementOrganizationMergeSuggestionCounts,
  findManyLfSegmentsByNames,
  getOrganizationsCommonProjectGroupSegmentIds,
} from '@crowd/data-access-layer/src/segments'
import { LoggerBase } from '@crowd/logging'
import { WorkflowIdReusePolicy } from '@crowd/temporal'
import {
  IOrganization,
  IOrganizationAttributeBackup,
  IOrganizationIdentity,
  IOrganizationUnmergeBackup,
  IOrganizationUnmergePreviewResult,
  ISearchSyncOptions,
  IUnmergeBackup,
  IUnmergePreviewResult,
  MemberRoleUnmergeStrategy,
  MergeActionState,
  MergeActionStep,
  MergeActionType,
  OrganizationIdentityType,
  SyncMode,
  TemporalWorkflowId,
} from '@crowd/types'

import { MergeActionsRepository } from '../database/repositories/mergeActionsRepository'
import OrganizationRepository from '../database/repositories/organizationRepository'
import SequelizeRepository from '../database/repositories/sequelizeRepository'
import telemetryTrack from '../segment/telemetryTrack'
import {
  hasValue,
  keepPrimary,
  keepPrimaryIfExists,
  mergeUniqueStringArrayItems,
} from './helpers/mergeFunctions'
import { IServiceOptions } from './IServiceOptions'
import SearchSyncService from './searchSyncService'

const ATTRIBUTE_FIELDS = [
  'attributes',
  ...ORG_DB_ATTRIBUTES.map(({ defaultColumn }) => defaultColumn).filter(Boolean),
]

// displayName is chosen by whoever merges or unmerges, so it is never re-derived from `name`.
const withoutNameAttribute = <T extends { name: string }>(attributes: T[]): T[] =>
  attributes.filter(({ name }) => name !== 'name')

const toAttributeBackup = (attributes: IOrganizationAttributeBackup[]) =>
  attributes.map(({ name, source, value, default: isDefault }) => ({
    name,
    source,
    value,
    default: isDefault,
  }))

// A nested call's commitTransaction leaves the outer transaction, and its row locks, open: work
// that must follow the commit runs only once the outermost transaction has committed
function afterOuterCommit(
  transaction: { afterCommit(fn: () => Promise<void>): void },
  work: () => Promise<void>,
): void {
  transaction.afterCommit(work)
}

export default class OrganizationService extends LoggerBase {
  options: IServiceOptions

  constructor(options: IServiceOptions) {
    super(options.log)
    this.options = options
  }

  static ORGANIZATION_MERGE_FIELDS = [
    'displayName',
    'description',
    'logo',
    'headline',

    'joinedAt',
    'isTeamOrganization',
    'isAffiliationBlocked',
    'manuallyCreated',

    'activityCount',
    'memberCount',
  ]

  async unmergePreview(
    organizationId: string,
    identity: IOrganizationIdentity,
    revertPreviousMerge: boolean = false,
  ): Promise<IUnmergePreviewResult<IOrganizationUnmergePreviewResult>> {
    try {
      const organization = await OrganizationRepository.findById(organizationId, this.options)

      const identities = await OrganizationRepository.getIdentities([organizationId], this.options)

      const qx = SequelizeRepository.getQueryExecutor(this.options)
      const attributes = OrganizationRepository.convertOrgAttributesForDisplay(
        await findOrgAttributes(qx, organization.id),
      )

      if (
        !identities.some(
          (i) =>
            i.platform === identity.platform &&
            i.value === identity.value &&
            i.type === identity.type &&
            i.verified === identity.verified,
        )
      ) {
        throw new Error(`Company doesn't have the identity sent to be unmerged!`)
      }

      organization.identities = identities

      if (revertPreviousMerge) {
        const mergeAction = await MergeActionsRepository.findMergeBackup(
          organizationId,
          MergeActionType.ORG,
          identity,
          this.options,
        )

        if (!mergeAction) {
          throw new Error('No previous merge action found to revert for company!')
        }

        const primaryBackup = mergeAction.unmergeBackup.primary as IOrganizationUnmergeBackup
        const secondaryBackup = mergeAction.unmergeBackup.secondary as IOrganizationUnmergeBackup

        // Construct primary organization with best effort
        for (const key of OrganizationService.ORGANIZATION_MERGE_FIELDS) {
          if (
            primaryBackup[key] !== organization[key] &&
            secondaryBackup[key] === organization[key]
          ) {
            organization[key] = primaryBackup[key] || null
          }
        }

        // Remove identities coming from secondary backup
        organization.identities = organization.identities.filter(
          (i) =>
            !secondaryBackup.identities.some(
              (s) =>
                s.platform === i.platform &&
                s.value === i.value &&
                s.type === i.type &&
                s.verified === i.verified,
            ),
        )

        return {
          mergeActionId: mergeAction.id,
          primary: {
            ...lodash.pick(organization, OrganizationService.ORGANIZATION_MERGE_FIELDS),
            identities: organization.identities,
            attributes,
            activityCount: primaryBackup.activityCount,
            memberCount: primaryBackup.memberCount,
          },
          secondary: secondaryBackup,
        }
      }

      // Identity extraction preview will be generated if revertMerge flag is not set
      const secondaryIdentities = [identity]
      const primaryIdentities = organization.identities.filter(
        (i) =>
          !secondaryIdentities.some(
            (s) =>
              s.platform === i.platform &&
              s.value === i.value &&
              s.type === i.type &&
              s.verified === i.verified,
          ),
      )

      if (primaryIdentities.length === 0) {
        throw new Error400(
          this.options.language,
          'organization.unmerge.errors.cannotExtractSingleIdentity',
        )
      }

      let secondaryMemberCount: number
      let secondaryActivityCount: number

      // we can deduce the activity count and member count if primary member doesn't have an identity with same platform as extracted identity
      if (primaryIdentities.some((i) => i.platform === identity.platform)) {
        secondaryActivityCount = 0
        secondaryMemberCount = 0
      } else {
        // find activity count & member count by using activity platform
        secondaryActivityCount = await OrganizationRepository.getActivityCountInPlatform(
          organizationId,
          identity.platform,
          this.options,
        )
        secondaryMemberCount = await OrganizationRepository.getMemberCountInPlatform(
          organizationId,
          identity.platform,
          this.options,
        )
      }

      // clean up linkedin identity value
      if (identity.platform === 'linkedin') {
        identity.value = identity.value.split(':').pop()
      }

      return {
        primary: {
          ...lodash.pick(organization, OrganizationService.ORGANIZATION_MERGE_FIELDS),
          identities: primaryIdentities,
          attributes,
          memberCount: organization.memberCount - secondaryMemberCount,
          activityCount: organization.activityCount - secondaryActivityCount,
        },
        secondary: {
          id: randomUUID(),
          identities: secondaryIdentities,
          displayName: identity.value,
          attributes: {
            name: {
              default: identity.value,
              custom: [identity.value],
            },
          },
          activityCount: secondaryActivityCount,
          memberCount: secondaryMemberCount,
          isTeamOrganization: false,
        },
      }
    } catch (err) {
      this.options.log.error(err, 'Error while generating unmerge/identity extraction preview!')
      throw err
    }
  }

  async canRevertMerge(organizationId: string, identity: IOrganizationIdentity): Promise<boolean> {
    try {
      // Get the identities of the organization
      const organizationIdentities = await OrganizationRepository.getIdentities(
        [organizationId],
        this.options,
      )

      // Check if the organization has the identity to be unmerged
      if (
        !organizationIdentities.some(
          (i) =>
            i.platform === identity.platform &&
            i.value === identity.value &&
            i.type === identity.type &&
            i.verified === identity.verified,
        )
      ) {
        throw new Error(`Company doesn't have the identity sent to be unmerged!`)
      }

      // Check if there was a previous merge involving this identity
      const mergeAction = await MergeActionsRepository.findMergeBackup(
        organizationId,
        MergeActionType.ORG,
        identity,
        this.options,
      )

      if (!mergeAction) {
        return false
      }

      const secondaryBackup = mergeAction.unmergeBackup.secondary as IOrganizationUnmergeBackup

      // Check if the primary organization would still have identities after reverting
      const remainingIdentitiesInCurrentOrg = organizationIdentities.filter(
        (i) =>
          !secondaryBackup.identities.some(
            (s) => s.platform === i.platform && s.value === i.value && s.type === identity.type,
          ),
      )

      return remainingIdentitiesInCurrentOrg.length > 0
    } catch (err) {
      this.options.log.error(err, 'Error while checking if organization merge can be reverted!')
      throw err
    }
  }

  async unmerge(
    organizationId: string,
    payload: IUnmergePreviewResult<IOrganizationUnmergePreviewResult>,
  ): Promise<void> {
    let tx

    try {
      const { organization, secondaryOrganization } = await captureApiChange(
        this.options,
        organizationUnmergeAction(organizationId, async (captureOldState, captureNewState) => {
          const organization = await OrganizationRepository.findById(organizationId, this.options)

          captureOldState({
            primary: organization,
          })

          const repoOptions: IRepositoryOptions =
            await SequelizeRepository.createTransactionalRepositoryOptions(this.options)
          tx = repoOptions.transaction

          // remove identities in secondary organization from primary
          await OrganizationRepository.removeIdentitiesFromOrganization(
            organizationId,
            payload.secondary.identities.filter(
              (i) =>
                i.verified === undefined || // backwards compatibility for old identity backups
                i.verified === true ||
                (i.verified === false &&
                  !payload.primary.identities.some(
                    (pi) =>
                      pi.verified === false &&
                      pi.platform === i.platform &&
                      pi.value === i.value &&
                      pi.type === i.type,
                  )),
            ),
            repoOptions,
          )

          // create the secondary org
          const secondaryOrganization = await OrganizationRepository.create(
            payload.secondary,
            repoOptions,
          )

          await addMergeAction(
            optionsQx(this.options),
            MergeActionType.ORG,
            organizationId,
            secondaryOrganization.id,
            MergeActionStep.UNMERGE_STARTED,
            MergeActionState.IN_PROGRESS,
            undefined,
            this.options.currentUser?.id,
          )

          const mergeAction = payload.mergeActionId
            ? await MergeActionsRepository.findById(payload.mergeActionId, this.options)
            : undefined

          if (
            mergeAction?.type === MergeActionType.ORG &&
            mergeAction.primaryId === organizationId
          ) {
            await restoreAfterUnmerge(
              optionsQx(repoOptions),
              organizationId,
              mergeAction.secondaryId,
              secondaryOrganization.id,
            )
          }

          if (mergeAction) {
            if (mergeAction.unmergeBackup.secondary.memberOrganizations.length > 0) {
              for (const role of mergeAction.unmergeBackup.secondary.memberOrganizations) {
                await addMemberRole(optionsQx(repoOptions), {
                  ...role,
                  organizationId: secondaryOrganization.id,
                })
              }

              const memberOrganizations =
                await MemberOrganizationRepository.findRolesInOrganization(
                  organization.id,
                  repoOptions,
                )

              const primaryUnmergedRoles = await unmergeRoles(
                memberOrganizations,
                mergeAction.unmergeBackup.primary.memberOrganizations,
                mergeAction.unmergeBackup.secondary.memberOrganizations,
                MemberRoleUnmergeStrategy.SAME_ORGANIZATION,
              )

              // check if anything to delete in primary
              const rolesToDelete = memberOrganizations.filter(
                (r) =>
                  !roleExistsInArray(
                    r,
                    primaryUnmergedRoles,
                    MemberRoleUnmergeStrategy.SAME_ORGANIZATION,
                  ),
              )

              for (const role of rolesToDelete) {
                await removeMemberRole(optionsQx(repoOptions), role)
              }
            }
          }

          // delete identity related stuff, we already moved these
          delete payload.primary.identities

          // update rest of the primary org fields
          await OrganizationRepository.update(
            organizationId,
            payload.primary,
            repoOptions,
            false,
            false,
          )

          let primaryColumns = {}
          let secondaryColumns = {}

          const backup = mergeAction?.unmergeBackup as IUnmergeBackup<IOrganizationUnmergeBackup>
          if (backup?.secondary.orgAttributes) {
            const qx = optionsQx(repoOptions)
            const secondaryAttributes = backup.secondary.orgAttributes
            const attributesFromSecondary = lodash.differenceWith(
              withoutNameAttribute(secondaryAttributes),
              backup.primary.orgAttributes ?? [],
              (a, b) => a.name === b.name && a.source === b.source && a.value === b.value,
            )

            const removedNames = await deleteOrgAttributes(
              qx,
              organizationId,
              attributesFromSecondary,
            )

            await deleteOrganizationAttributes(qx, [secondaryOrganization.id])
            await upsertOrgAttributes(qx, secondaryOrganization.id, secondaryAttributes)
            for (const attribute of secondaryAttributes.filter((a) => a.default)) {
              await markOrgAttributeDefault(qx, secondaryOrganization.id, attribute)
            }

            primaryColumns = await recalculateOrgAttributeDefaults(qx, organizationId, removedNames)
            secondaryColumns = await recalculateOrgAttributeDefaults(
              qx,
              secondaryOrganization.id,
              withoutNameAttribute(secondaryAttributes).map(({ name }) => name),
            )
          }

          captureNewState({
            primary: { ...payload.primary, ...primaryColumns },
            secondary: { ...secondaryOrganization, ...secondaryColumns },
          })

          // add primary and secondary to no merge so they don't get suggested again
          await OrganizationRepository.addNoMerge(
            organizationId,
            secondaryOrganization.id,
            repoOptions,
          )

          // trigger entity-merging-worker to move activities in the background
          afterOuterCommit(tx, () =>
            markOrganizationsChanged(
              this.options.redis,
              [organizationId, secondaryOrganization.id],
              this.log,
            ),
          )
          await SequelizeRepository.commitTransaction(tx)

          return { organization, secondaryOrganization }
        }),
      )

      await setMergeAction(
        optionsQx(this.options),
        MergeActionType.ORG,
        organizationId,
        secondaryOrganization.id,
        {
          step: MergeActionStep.UNMERGE_SYNC_DONE,
        },
      )

      // responsible for moving organization's activities, syncing to opensearch afterwards, recalculating activity.organizationIds and notifying frontend via websockets
      await this.options.temporal.workflow.start('finishOrganizationUnmerging', {
        taskQueue: 'entity-merging',
        workflowId: `finishOrganizationUnmerging/${organization.id}/${secondaryOrganization.id}`,
        retry: {
          maximumAttempts: 10,
        },
        args: [
          organization.id,
          secondaryOrganization.id,
          organization.displayName,
          secondaryOrganization.displayName,
          this.options.currentUser.id,
        ],
      })
    } catch (err) {
      if (tx) {
        await SequelizeRepository.rollbackTransaction(tx)
      }
      throw err
    }
  }

  async mergeSync(originalId: string, toMergeId: string, segmentId?: string) {
    this.options.log.info({ originalId, toMergeId }, 'Merging organizations!')

    const removeExtraFields = (organization: IOrganization): IOrganization =>
      getObjectWithoutKey(organization, [
        'activityCount',
        'memberCount',
        'activeOn',
        'segments',
        'lastActive',
        'joinedAt',
        'identities',
      ])

    let tx
    const qx = SequelizeRepository.getQueryExecutor(this.options)

    const mergeActions = await queryMergeActions(qx, {
      fields: ['id', 'state'],
      filter: {
        and: [
          {
            state: {
              eq: MergeActionState.IN_PROGRESS,
            },
          },
          {
            or: [
              { primaryId: { eq: originalId } },
              { secondaryId: { eq: originalId } },
              { primaryId: { eq: toMergeId } },
              { secondaryId: { eq: toMergeId } },
            ],
          },
        ],
      },
      limit: 1,
      orderBy: '"updatedAt" DESC',
    })

    // prevent multiple merge operations
    if (mergeActions.length > 0) {
      throw new Error409(this.options.language, 'merge.errors.multiple', mergeActions[0].state)
    }

    let orgAffiliationChanges = false

    try {
      const { original, toMerge } = await captureApiChange(
        this.options,
        organizationMergeAction(originalId, async (captureOldState, captureNewState) => {
          this.log.info('[Merge Organizations] - Finding organizations!')
          let original = await OrganizationRepository.findById(originalId, this.options, segmentId)
          let toMerge = await OrganizationRepository.findById(toMergeId, this.options, segmentId)

          const originalWithLfxMembership = await hasLfxMembership(qx, {
            organizationId: originalId,
          })
          const toMergeWithLfxMembership = await hasLfxMembership(qx, {
            organizationId: toMergeId,
          })

          if (originalWithLfxMembership && toMergeWithLfxMembership) {
            await OrganizationRepository.addNoMerge(originalId, toMergeId, this.options)
            await OrganizationRepository.removeToMerge(originalId, toMergeId, this.options)
            this.log.info(
              { originalId, toMergeId },
              '[Merge Organizations] - Skipping merge of two LFX membership orgs!',
            )

            return {
              status: 203,
              mergedId: originalId,
            }
          }

          if (toMergeWithLfxMembership) {
            throw new Error400(this.options.language, 'merge.errors.mergeLfxSecondary')
          }

          this.log.info({ originalId, toMergeId }, '[Merge Organizations] - Found organizations!')

          captureOldState({
            primary: original,
            secondary: toMerge,
          })

          const backup = {
            primary: {
              ...lodash.pick(original, OrganizationService.ORGANIZATION_MERGE_FIELDS),
              identities: await OrganizationRepository.getIdentities([originalId], this.options),
              memberOrganizations: await MemberOrganizationRepository.findRolesInOrganization(
                originalId,
                this.options,
              ),
              orgAttributes: toAttributeBackup(await findOrgAttributes(qx, originalId)),
            },
            secondary: {
              ...lodash.pick(toMerge, OrganizationService.ORGANIZATION_MERGE_FIELDS),
              identities: await OrganizationRepository.getIdentities([toMergeId], this.options),
              memberOrganizations: await MemberOrganizationRepository.findRolesInOrganization(
                toMergeId,
                this.options,
              ),
              orgAttributes: toAttributeBackup(await findOrgAttributes(qx, toMergeId)),
            },
          }

          if (original.id === toMerge.id) {
            return {
              status: 203,
              mergedId: originalId,
            }
          }

          // not using transaction here on purpose,
          // so this change is visible until we finish
          await addMergeAction(
            optionsQx(this.options),
            MergeActionType.ORG,
            originalId,
            toMergeId,
            MergeActionStep.MERGE_STARTED,
            MergeActionState.IN_PROGRESS,
            backup,
            this.options.currentUser?.id,
          )

          const repoOptions: IRepositoryOptions =
            await SequelizeRepository.createTransactionalRepositoryOptions(this.options)
          tx = repoOptions.transaction

          const allIdentities = await OrganizationRepository.getIdentities(
            [originalId, toMergeId],
            repoOptions,
          )

          const originalIdentities = allIdentities.filter((i) => i.organizationId === originalId)
          const toMergeIdentities = allIdentities.filter((i) => i.organizationId === toMergeId)
          const identitiesToMove: IOrganizationIdentity[] = []
          const identitiesToUpdate: IOrganizationIdentity[] = []

          for (const identity of toMergeIdentities) {
            const existing = originalIdentities.find(
              (i) =>
                i.platform === identity.platform &&
                i.type === identity.type &&
                i.value === identity.value,
            )

            if (!existing) {
              identitiesToMove.push(identity)
            } else if (!existing.verified && identity.verified) {
              identitiesToUpdate.push(identity)
            }
          }

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Moving identities between organizations!',
          )

          // move non existing identities
          await OrganizationRepository.moveIdentitiesBetweenOrganizations(
            toMergeId,
            originalId,
            identitiesToMove,
            repoOptions,
          )

          // remove identities from secondary that we gonna verify in primary
          await OrganizationRepository.removeIdentitiesFromOrganization(
            toMergeId,
            identitiesToUpdate,
            repoOptions,
          )

          // verify existing unverified identities
          for (const identity of identitiesToUpdate) {
            await OrganizationRepository.updateIdentity(originalId, identity, repoOptions)
          }

          // remove aggregate fields and relationships
          original = removeExtraFields(original)
          toMerge = removeExtraFields(toMerge)

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Generating merge object!',
          )

          const primaryAttributeNames = new Set(
            backup.primary.orgAttributes.map(({ name }) => name),
          )
          const secondaryAttributeNames = new Set(
            backup.secondary.orgAttributes.map(({ name }) => name),
          )
          const columnOnlyAttributes = ORG_DB_ATTRIBUTES.filter(
            ({ name, defaultColumn }) =>
              defaultColumn &&
              name !== 'name' &&
              !primaryAttributeNames.has(name) &&
              (hasValue(original[defaultColumn]) || !secondaryAttributeNames.has(name)),
          )

          // Performs a merge and returns the fields that were changed so we can update
          const toUpdate: any = await OrganizationService.organizationsMerge(
            original,
            toMerge,
            columnOnlyAttributes.map(({ defaultColumn }) => defaultColumn),
          )

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Generating merge object done!',
          )

          const txService = new OrganizationService(repoOptions as IServiceOptions)

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Updating original organisation!',
          )

          // check if website is being updated, if yes we need to set toMerge.website to null before doing the update
          // because of website unique constraint
          if (toUpdate.website && toUpdate.website === toMerge.website) {
            await txService.update(toMergeId, { website: null }, false, false)
          }

          // Update original organization
          await txService.update(originalId, toUpdate, false, false, false, true)

          const movedAttributeNames = await moveOrgAttributes(
            optionsQx(repoOptions),
            toMergeId,
            originalId,
            ['name', ...columnOnlyAttributes.map(({ name }) => name)],
          )
          const attributeColumns = await recalculateOrgAttributeDefaults(
            optionsQx(repoOptions),
            originalId,
            movedAttributeNames,
          )

          captureNewState({ primary: { ...toUpdate, ...attributeColumns } })

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Updating original organisation done!',
          )

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Moving members to original organisation!',
          )

          const { shouldRecalculateAffiliations } = await moveMembersBetweenOrganizations(
            optionsQx(repoOptions),
            toMergeId,
            originalId,
          )

          if (shouldRecalculateAffiliations) {
            orgAffiliationChanges = true
          }

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Moving members to original organisation done!',
          )

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Including original organisation into secondary organisation segments!',
          )

          const secondMemberSegments = await OrganizationRepository.getOrganizationSegments(
            toMergeId,
            repoOptions,
          )

          if (secondMemberSegments.length > 0) {
            await addOrgsToSegments(
              optionsQx(repoOptions),
              secondMemberSegments.map((s) => s.id),
              [originalId],
            )
          }

          this.log.info(
            { originalId, toMergeId },
            '[Merge Organizations] - Including original organisation into secondary organisation segments done!',
          )

          // Drop leftover suggestions that still mention the secondary.
          await removeOrganizationMergeSuggestions(optionsQx(repoOptions), toMergeId)

          afterOuterCommit(tx, () =>
            markOrganizationsChanged(this.options.redis, [originalId, toMergeId], this.log),
          )
          await SequelizeRepository.commitTransaction(tx)

          this.log.info({ originalId, toMergeId }, '[Merge Organizations] - Transaction commited!')

          await setMergeAction(
            optionsQx(this.options),
            MergeActionType.ORG,
            originalId,
            toMergeId,
            {
              step: MergeActionStep.MERGE_SYNC_DONE,
            },
          )

          return { original, toMerge }
        }),
      )

      const projectGroupSegmentIds = await getOrganizationsCommonProjectGroupSegmentIds(qx, [
        originalId,
        toMergeId,
      ])

      // Precomputed per-project-group counts are only refreshed by cron every few hours.
      // Decrement here so merges from the UI are reflected immediately.
      await decrementOrganizationMergeSuggestionCounts(qx, projectGroupSegmentIds)

      await this.options.temporal.workflow.start('finishOrganizationMerging', {
        taskQueue: 'entity-merging',
        workflowId: `finishOrganizationMerging/${originalId}/${toMergeId}`,
        retry: {
          maximumAttempts: 10,
        },
        args: [
          originalId,
          toMergeId,
          original.displayName,
          toMerge.displayName,
          orgAffiliationChanges,
          this.options.currentUser.id,
        ],
      })

      this.options.log.info({ originalId, toMergeId }, 'Organizations merged!')
      return {
        status: 200,
        mergedId: originalId,
      }
    } catch (err) {
      this.options.log.error(err, 'Error while merging organizations!', {
        originalId,
        toMergeId,
      })

      await setMergeAction(optionsQx(this.options), MergeActionType.ORG, originalId, toMergeId, {
        state: MergeActionState.ERROR,
      })

      if (tx) {
        await SequelizeRepository.rollbackTransaction(tx)
      }

      throw err
    }
  }

  // Attribute-backed columns are derived after `moveOrgAttributes`; column-only ones merge here.
  static organizationsMerge(originalObject, toMergeObject, columnOnlyFields: string[] = []) {
    const derivedFields = lodash.difference(ATTRIBUTE_FIELDS, columnOnlyFields)

    return mergeObjects(
      lodash.omit(originalObject, derivedFields),
      lodash.omit(toMergeObject, derivedFields),
      {
        ...Object.fromEntries(columnOnlyFields.map((field) => [field, keepPrimaryIfExists])),
        importHash: keepPrimary,
        createdAt: keepPrimary,
        updatedAt: keepPrimary,
        deletedAt: keepPrimary,
        tenantId: keepPrimary,
        createdById: keepPrimary,
        updatedById: keepPrimary,
        isTeamOrganization: keepPrimaryIfExists,
        isAffiliationBlocked: keepPrimary,
        lastEnrichedAt: keepPrimary,
        searchSyncedAt: keepPrimary,
        manuallyCreated: keepPrimary,
        tags: mergeUniqueStringArrayItems,
      },
    )
  }

  async addToNoMerge(organizationId: string, noMergeId: string): Promise<void> {
    const transaction = await SequelizeRepository.createTransaction(this.options)
    const txOptions = { ...this.options, transaction }

    try {
      await OrganizationRepository.addNoMerge(organizationId, noMergeId, txOptions)
      await OrganizationRepository.removeToMerge(organizationId, noMergeId, txOptions)

      await SequelizeRepository.commitTransaction(transaction)
    } catch (error) {
      await SequelizeRepository.rollbackTransaction(transaction)

      throw error
    }

    const qx = SequelizeRepository.getQueryExecutor(this.options)
    const projectGroupSegmentIds = await getOrganizationsCommonProjectGroupSegmentIds(qx, [
      organizationId,
      noMergeId,
    ])

    // Precomputed per-project-group counts are only refreshed by cron every few hours.
    // Decrement here so no-merge from the UI is reflected immediately.
    await decrementOrganizationMergeSuggestionCounts(qx, projectGroupSegmentIds)
  }

  async createOrUpdate(
    data: IOrganization,
    syncOptions: ISearchSyncOptions = { doSync: true, mode: SyncMode.ASYNCHRONOUS },
  ) {
    const transaction = await SequelizeRepository.createTransaction(this.options)
    const txOptions = { ...this.options, transaction }

    if (!data.identities) {
      data.identities = []
    }

    if ((data as any).name && data.identities.length === 0) {
      data.identities = [
        {
          value: (data as any).name,
          type: OrganizationIdentityType.USERNAME,
          platform: 'custom',
          verified: true,
          source: 'ui',
          sourceId: null,
          integrationId: null,
        },
      ]
      delete (data as any).name
    }

    const verifiedIdentities = data.identities.filter((i) => i.verified)

    if (verifiedIdentities.length === 0) {
      const message = `Missing company identity while creating/updating company!`
      this.log.error(data, message)
      throw new Error(message)
    }

    try {
      // Normalize the website identities
      for (const i of data.identities.filter((i) =>
        [
          OrganizationIdentityType.PRIMARY_DOMAIN,
          OrganizationIdentityType.ALTERNATIVE_DOMAIN,
        ].includes(i.type),
      )) {
        i.value = normalizeHostname(i.value)
      }

      let record
      const existing = await OrganizationRepository.findByVerifiedIdentities(
        verifiedIdentities,
        txOptions,
      )

      const qx = SequelizeRepository.getQueryExecutor(txOptions)

      if (existing) {
        record = existing

        if (record.attributes) {
          const defaultColumns = await OrganizationRepository.updateOrgAttributes(
            record.id,
            record,
            txOptions,
          )

          if (Object.keys(defaultColumns).length > 0) {
            record = await OrganizationRepository.update(existing.id, defaultColumns, txOptions)
          }
        }

        await upsertOrgIdentities(qx, record.id, data.identities)
      } else {
        if (data.displayName) {
          // Block organization affiliation if a LF segment (project, subproject, or project group)
          // has the same name as the organization when creating one.
          const lfSegments = await findManyLfSegmentsByNames(
            qx,
            generateOrganizationNameVariants(data.displayName),
          )
          if (lfSegments.length > 0) {
            this.log.info(
              { displayName: data.displayName },
              'Found segment with the same name as the organization, blocking affiliation!',
            )

            data.isAffiliationBlocked = true
          }
        }

        record = await OrganizationRepository.create(data, txOptions)
        telemetryTrack(
          'Organization created',
          {
            id: record.id,
            createdAt: record.createdAt,
          },
          txOptions,
        )

        for (const i of data.identities) {
          await OrganizationRepository.addIdentity(record.id, i, txOptions)
        }

        if (data.attributes) {
          const defaultColumns = await OrganizationRepository.updateOrgAttributes(
            record.id,
            data,
            txOptions,
          )

          if (Object.keys(defaultColumns).length > 0) {
            record = await OrganizationRepository.update(record.id, defaultColumns, txOptions)
          }
        }
      }

      const result = await OrganizationRepository.findById(record.id, txOptions)

      afterOuterCommit(transaction, () =>
        markOrganizationsChanged(this.options.redis, [record.id], this.log),
      )
      await SequelizeRepository.commitTransaction(transaction)

      if (syncOptions.doSync) {
        await this.startOrganizationUpdateWorkflow(record.id, {
          syncToOpensearch: syncOptions.doSync,
        })
      }

      return result
    } catch (error) {
      await SequelizeRepository.rollbackTransaction(transaction)

      SequelizeRepository.handleUniqueFieldError(error, this.options.language, 'organization')

      throw error
    }
  }

  async findOrganizationsWithMergeSuggestions(args) {
    return OrganizationRepository.findOrganizationsWithMergeSuggestions(args, this.options)
  }

  async update(
    id,
    data,
    overrideIdentities = false,
    syncToOpensearch = true,
    manualChange = false,
    skipAffiliationBlockUpdate = false,
  ) {
    let tx
    let recalculateAffiliations = false
    let segmentOnlyMemberIds: string[] = []

    try {
      const repoOptions = await SequelizeRepository.createTransactionalRepositoryOptions(
        this.options,
      )

      const qx = SequelizeRepository.getQueryExecutor(repoOptions)
      tx = repoOptions.transaction

      // findOrgById to get the existing organization
      const existingOrg = await findOrgById(qx, id, [
        OrganizationField.ID,
        OrganizationField.IS_AFFILIATION_BLOCKED,
      ])

      if (!existingOrg) {
        throw new Error404(this.options.language, 'Organization not found!')
      }

      if (data.identities) {
        // Normalize the website identities
        for (const i of data.identities.filter((i) =>
          [
            OrganizationIdentityType.PRIMARY_DOMAIN,
            OrganizationIdentityType.ALTERNATIVE_DOMAIN,
          ].includes(i.type),
        )) {
          i.value = normalizeHostname(i.value)
        }

        const existingIdentities = await OrganizationRepository.getIdentities(id, repoOptions)

        const toUpdate: IOrganizationIdentity[] = []
        const toCreate: IOrganizationIdentity[] = []

        for (const i of data.identities) {
          const existing = existingIdentities.find(
            (ei) => ei.value === i.value && ei.platform === i.platform && ei.type === i.type,
          )
          if (!existing) {
            toCreate.push(i)
          } else if (existing && existing.verified !== i.verified) {
            toUpdate.push(i)
          }
        }

        const toUpdateVerified = toUpdate.filter((i) => i.verified)
        const verified = toUpdateVerified.concat(toCreate)
        if (verified.length > 0) {
          const existing = await OrganizationRepository.findByVerifiedIdentities(
            verified,
            repoOptions,
          )
          if (existing && existing.id !== id) {
            throw new Error(
              `Organization identities ${JSON.stringify(
                verified,
              )} already exist in another organization!`,
            )
          }
        }

        if (toCreate.length > 0) {
          for (const i of toCreate) {
            // add the identity
            await OrganizationRepository.addIdentity(id, i, repoOptions)
          }
        }

        if (toUpdate.length > 0) {
          for (const i of toUpdate) {
            // update the identity
            await OrganizationRepository.updateIdentity(id, i, repoOptions)
          }
        }
      }

      const record = await OrganizationRepository.update(
        id,
        data,
        repoOptions,
        overrideIdentities,
        manualChange,
      )

      if (
        !skipAffiliationBlockUpdate &&
        typeof data.isAffiliationBlocked === 'boolean' &&
        data.isAffiliationBlocked !== existingOrg.isAffiliationBlocked
      ) {
        await applyOrganizationAffiliationPolicyToMembers(qx, record.id, !data.isAffiliationBlocked)
        if (data.isAffiliationBlocked) {
          segmentOnlyMemberIds = await deleteOrganizationSegmentAffiliations(qx, record.id)
        }
        recalculateAffiliations = true
      }

      if (data.isAffiliationBlocked === true) {
        await deleteFakeOrganizationSuggestion(qx, record.id)
        await approvePendingOrganizationProjectMatches(
          qx,
          record.id,
          this.options.currentUser?.id ?? null,
        )
      }

      afterOuterCommit(tx, () =>
        markOrganizationsChanged(this.options.redis, [record.id], this.log),
      )
      await SequelizeRepository.commitTransaction(tx)

      if (syncToOpensearch || recalculateAffiliations) {
        await this.startOrganizationUpdateWorkflow(record.id, {
          syncToOpensearch,
          recalculateAffiliations,
        })
      }

      for (const memberId of segmentOnlyMemberIds) {
        await signalMemberUpdate(this.options.temporal, memberId, 'ui-organization-update')
      }

      return record
    } catch (error) {
      if (tx) {
        await SequelizeRepository.rollbackTransaction(tx)
      }

      SequelizeRepository.handleUniqueFieldError(error, this.options.language, 'organization')

      throw error
    }
  }

  async destroyAll(ids) {
    const transaction = await SequelizeRepository.createTransaction(this.options)

    try {
      for (const id of ids) {
        await OrganizationRepository.destroy(
          id,
          {
            ...this.options,
            transaction,
          },
          true,
        )
      }

      afterOuterCommit(transaction, () =>
        markOrganizationsChanged(this.options.redis, ids, this.log),
      )
      await SequelizeRepository.commitTransaction(transaction)

      const searchSyncService = new SearchSyncService(this.options, SyncMode.ASYNCHRONOUS)

      for (const id of ids) {
        await searchSyncService.triggerRemoveOrganization(id)
      }
    } catch (error) {
      await SequelizeRepository.rollbackTransaction(transaction)
      throw error
    }
  }

  async findById(id: string, segmentId?: string) {
    return OrganizationRepository.findById(id, this.options, segmentId)
  }

  async findAllAutocomplete(data) {
    const { filter, orderBy, limit, offset, segments } = data
    return OrganizationRepository.findAndCountAll(
      {
        filter,
        orderBy,
        limit,
        offset,
        segmentId: segments?.[0],
        fields: ['id', 'segmentId', 'displayName', 'memberCount', 'activityCount', 'logo'],
        include: { aggregates: false, identities: false, lfxMemberships: true },
      },
      this.options,
    )
  }

  async findAndCountAll(args) {
    return OrganizationRepository.findAndCountAll(args, this.options)
  }

  async findByIds(ids: string[]) {
    return OrganizationRepository.findByIds(ids, this.options)
  }

  async query(data) {
    const { filter: rawFilter, orderBy, limit, offset, segments, search: rawSearch } = data
    const searchTerm =
      typeof rawSearch === 'string' && rawSearch.trim() ? rawSearch.trim() : undefined

    // Strip frontend-state keys that are never valid filter columns or operators.
    // These can appear when the raw Pinia filter state is sent instead of the
    // processed output of buildApiFilter.
    const { search: _s, relation: _r, order: _o, settings: _st, ...filter } = rawFilter ?? {}

    return OrganizationRepository.findAndCountAll(
      {
        filter,
        search: searchTerm,
        orderBy,
        limit,
        offset,
        segmentId: segments.length > 0 ? segments[0] : undefined,
        fields: ['id', 'segmentId', 'displayName', 'memberCount', 'activityCount', 'logo'],
        include: { aggregates: true, identities: true, lfxMemberships: true },
      },
      this.options,
    )
  }

  async listOrganizationsAcrossAllSegments(args) {
    const { filter, orderBy, limit, offset } = args
    return OrganizationRepository.findAndCountAll(
      {
        filter,
        orderBy,
        limit,
        offset,
        segmentId: undefined,
        fields: ['id', 'logo', 'displayName', 'isTeamOrganization'],
        include: { aggregates: true, identities: true, segments: true, lfxMemberships: true },
      },
      this.options,
    )
  }

  async destroyBulk(ids) {
    const transaction = await SequelizeRepository.createTransaction(this.options)

    try {
      await OrganizationRepository.destroyBulk(
        ids,
        {
          ...this.options,
          transaction,
        },
        true,
      )

      afterOuterCommit(transaction, () =>
        markOrganizationsChanged(this.options.redis, ids, this.log),
      )
      await SequelizeRepository.commitTransaction(transaction)

      const searchSyncService = new SearchSyncService(this.options)

      for (const id of ids) {
        await searchSyncService.triggerRemoveOrganization(id)
      }
    } catch (error) {
      await SequelizeRepository.rollbackTransaction(transaction)
      throw error
    }
  }

  async startOrganizationUpdateWorkflow(
    organizationId: string,
    { syncToOpensearch = false, recalculateAffiliations = false },
  ) {
    await this.options.temporal.workflow.start('organizationUpdate', {
      taskQueue: 'profiles',
      workflowId: `${TemporalWorkflowId.ORGANIZATION_UPDATE}/${organizationId}`,
      workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
      retry: {
        maximumAttempts: 10,
      },
      args: [
        {
          organization: {
            id: organizationId,
          },
          recalculateAffiliations,
          syncOptions: {
            doSync: syncToOpensearch,
          },
        },
      ],
    })
  }
}
