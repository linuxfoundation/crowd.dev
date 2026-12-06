// Leaf segment aggregate calculation
import {
  calculateAllMemberLeafAggregates,
  calculateAllOrganizationLeafAggregates,
} from './activities/calculateLeafSegmentAggregates'
import { getLLMResult } from './activities/common'
import {
  getCountryScanWindow,
  inferNextMemberCountries,
  inferNextOrganizationCountries,
  saveCountryScanSyncedAt,
} from './activities/countryInference'
import {
  createMemberBotSuggestion,
  createMemberNoBot,
  getMemberForBotAnalysis,
  removeMemberOrganizations,
  updateMemberAttributes,
} from './activities/member/botSuggestion'
import {
  calculateProjectGroupMemberAggregates,
  calculateProjectMemberAggregates,
  getSegmentHierarchy,
} from './activities/member/memberAggregates'
import {
  syncMember,
  triggerMemberAffiliationsRefresh,
  updateMemberAffiliations,
} from './activities/member/memberUpdate'
import { getGitAuthorsPage, resolveGitAuthor } from './activities/member/resolveGitAuthors'
import {
  createFakeOrganizationSuggestion,
  getOrganizationForFakeAnalysis,
  markOrganizationAsFake,
} from './activities/organization/fakeAnalysis'
import {
  calculateProjectGroupOrganizationAggregates,
  calculateProjectOrganizationAggregates,
} from './activities/organization/organizationAggregates'
import {
  findMembersInOrganization,
  syncOrganization,
} from './activities/organization/organizationUpdate'
import {
  getOrganizationProjectMatchEvidence,
  getOrganizationProjectMatchEvidenceFromReplica,
  getOrganizationProjectMatchesToAnalyze,
  recordOrganizationProjectMatchRecommendation,
} from './activities/organization/projectMatchAnalysis'

export {
  updateMemberAffiliations,
  triggerMemberAffiliationsRefresh,
  syncMember,
  syncOrganization,
  findMembersInOrganization,
  getOrganizationForFakeAnalysis,
  markOrganizationAsFake,
  createFakeOrganizationSuggestion,
  getOrganizationProjectMatchesToAnalyze,
  getOrganizationProjectMatchEvidence,
  getOrganizationProjectMatchEvidenceFromReplica,
  recordOrganizationProjectMatchRecommendation,
  // Member aggregates
  getSegmentHierarchy,
  calculateProjectMemberAggregates,
  calculateProjectGroupMemberAggregates,
  // Organization aggregates
  calculateProjectOrganizationAggregates,
  calculateProjectGroupOrganizationAggregates,
  getMemberForBotAnalysis,
  updateMemberAttributes,
  removeMemberOrganizations,
  createMemberBotSuggestion,
  createMemberNoBot,
  getLLMResult,
  // Leaf segment aggregate calculation (scheduled every 5 minutes)
  calculateAllMemberLeafAggregates,
  calculateAllOrganizationLeafAggregates,
  getCountryScanWindow,
  saveCountryScanSyncedAt,
  inferNextMemberCountries,
  inferNextOrganizationCountries,
  getGitAuthorsPage,
  resolveGitAuthor,
}
