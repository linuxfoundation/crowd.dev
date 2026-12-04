import { patched, proxyActivities } from '@temporalio/workflow'

import { IMemberIdentity, MergeActionState, MergeActionStep } from '@crowd/types'

import * as activities from '../activities'

const {
  deleteMember,
  deleteOrganization,
  finishOrganizationMergingUpdateActivities,
  moveOrganizationSlugsToMergedOrganization,
  notifyFrontendOrganizationMergeSuccessful,
  notifyFrontendOrganizationUnmergeSuccessful,
  recalculateActivityAffiliationsOfMemberAsync,
  recalculateActivityAffiliationsOfOrganizationAsync,
  setMergeAction,
  syncMember,
  notifyFrontendMemberMergeSuccessful,
  notifyFrontendMemberUnmergeSuccessful,
  syncRemoveMember,
  finishMemberMergingUpdateActivities,
  finishMemberUnmergingUpdateActivities,
} = proxyActivities<typeof activities>({
  startToCloseTimeout: '2 hours',
})

const { syncOrganization } = proxyActivities<typeof activities>({
  startToCloseTimeout: '2 hours',
  heartbeatTimeout: '5 minutes',
})

export async function deleteOrphanMember(memberId: string): Promise<void> {
  await deleteMember(memberId)
}

export async function finishMemberMerging(
  primaryId: string,
  secondaryId: string,
  primaryDisplayName: string,
  secondaryDisplayName: string,
  userId?: string,
): Promise<void> {
  await setMergeAction(primaryId, secondaryId, {
    step: MergeActionStep.MERGE_ASYNC_STARTED,
  })
  await finishMemberMergingUpdateActivities(secondaryId, primaryId)
  await recalculateActivityAffiliationsOfMemberAsync(primaryId, 'member-merge')
  await syncMember(primaryId)
  await syncRemoveMember(secondaryId)

  await deleteMember(secondaryId)

  await setMergeAction(primaryId, secondaryId, {
    state: 'merged' as MergeActionState,
    step: MergeActionStep.MERGE_DONE,
  })

  if (userId) {
    await notifyFrontendMemberMergeSuccessful(
      primaryId,
      secondaryId,
      primaryDisplayName,
      secondaryDisplayName,
      userId,
    )
  }
}

export async function finishMemberUnmerging(
  primaryId: string,
  secondaryId: string,
  identities: IMemberIdentity[],
  primaryDisplayName: string,
  secondaryDisplayName: string,
  userId: string,
): Promise<void> {
  await setMergeAction(primaryId, secondaryId, {
    step: MergeActionStep.UNMERGE_ASYNC_STARTED,
  })
  await finishMemberUnmergingUpdateActivities(primaryId, secondaryId, identities)
  await syncMember(primaryId)
  await syncMember(secondaryId)
  await recalculateActivityAffiliationsOfMemberAsync(primaryId, 'member-unmerge')
  await recalculateActivityAffiliationsOfMemberAsync(secondaryId, 'member-unmerge')
  await setMergeAction(primaryId, secondaryId, {
    state: 'unmerged' as MergeActionState,
    step: MergeActionStep.UNMERGE_DONE,
  })
  await notifyFrontendMemberUnmergeSuccessful(
    primaryId,
    secondaryId,
    primaryDisplayName,
    secondaryDisplayName,
    userId,
  )
}

export async function finishOrganizationMerging(
  primaryId: string,
  secondaryId: string,
  original: string,
  toMerge: string,
  shouldRecalculateAffiliations: boolean,
  userId: string,
): Promise<void> {
  await setMergeAction(primaryId, secondaryId, {
    step: MergeActionStep.MERGE_ASYNC_STARTED,
  })
  await finishOrganizationMergingUpdateActivities(secondaryId, primaryId)

  if (shouldRecalculateAffiliations) {
    await recalculateActivityAffiliationsOfOrganizationAsync(primaryId)
  }

  const syncStart = new Date()
  await syncOrganization(primaryId, syncStart)
  // patched() keeps merges already in flight on their old command sequence.
  if (patched('issue-1211-merge-slug-aliases')) {
    await moveOrganizationSlugsToMergedOrganization(secondaryId, primaryId)
  }
  await deleteOrganization(secondaryId)
  await setMergeAction(primaryId, secondaryId, {
    state: 'merged' as MergeActionState,
    step: MergeActionStep.MERGE_DONE,
  })
  await notifyFrontendOrganizationMergeSuccessful(primaryId, secondaryId, original, toMerge, userId)
}

export async function finishOrganizationUnmerging(
  primaryId: string,
  secondaryId: string,
  primaryDisplayName: string,
  secondaryDisplayName: string,
  userId: string,
): Promise<void> {
  await setMergeAction(primaryId, secondaryId, {
    step: MergeActionStep.UNMERGE_ASYNC_STARTED,
  })
  await recalculateActivityAffiliationsOfOrganizationAsync(primaryId)
  await recalculateActivityAffiliationsOfOrganizationAsync(secondaryId)
  const syncStart = new Date()
  await syncOrganization(primaryId, syncStart)
  await syncOrganization(secondaryId, syncStart)
  await setMergeAction(primaryId, secondaryId, {
    state: 'unmerged' as MergeActionState,
    step: MergeActionStep.UNMERGE_DONE,
  })
  await notifyFrontendOrganizationUnmergeSuccessful(
    primaryId,
    secondaryId,
    primaryDisplayName,
    secondaryDisplayName,
    userId,
  )
}
