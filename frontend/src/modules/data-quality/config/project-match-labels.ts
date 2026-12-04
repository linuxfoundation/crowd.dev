// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type {
  DataQualityOrganizationProjectMatch,
  DataQualityProjectMatchLevel,
  DataQualityProjectMatchSource,
} from '@/modules/data-quality/types/DataQualitySuggestion';

export const ORGANIZATION_ISSUE_TYPES = [
  'merge-suggestions',
  'fake-suggestions',
  'project-matches',
] as const;

export type OrganizationIssueType = (typeof ORGANIZATION_ISSUE_TYPES)[number];

const sourceLabels: Record<DataQualityProjectMatchSource, string> = {
  'segment-created': 'Found when the project was created',
  'organization-created': 'Found when the company was created',
  backfill: 'Found in a review of existing companies',
};

const levelLabels: Record<DataQualityProjectMatchLevel, string> = {
  projectGroup: 'Project group',
  project: 'Project',
  subproject: 'Sub-project',
};

export const projectMatchSourceLabel = (source: DataQualityProjectMatchSource): string =>
  sourceLabels[source] ?? 'Found by a name match';

export const projectMatchLevelLabel = (level: DataQualityProjectMatchLevel): string =>
  levelLabels[level] ?? 'Project';

const sameName = (first: string, second: string): boolean =>
  first.trim().toLowerCase() === second.trim().toLowerCase();

export const projectMatchParentName = (
  match: Pick<DataQualityOrganizationProjectMatch, 'segmentName' | 'matchedSegmentName'>,
): string | null =>
  sameName(match.segmentName, match.matchedSegmentName) ? null : match.segmentName;

export const organizationIssueTypeFromQuery = (value: unknown): OrganizationIssueType =>
  ORGANIZATION_ISSUE_TYPES.find((type) => type === value) ?? 'merge-suggestions';
