// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type {
  DataQualityProjectMatchLevel,
  DataQualityProjectMatchSource,
} from '@/modules/data-quality/types/DataQualitySuggestion';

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
