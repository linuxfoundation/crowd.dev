// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from 'vitest';
import {
  projectMatchLevelLabel,
  projectMatchSourceLabel,
} from '@/modules/data-quality/config/project-match-labels';
import type {
  DataQualityProjectMatchLevel,
  DataQualityProjectMatchSource,
} from '@/modules/data-quality/types/DataQualitySuggestion';

describe('projectMatchSourceLabel', () => {
  it.each<[DataQualityProjectMatchSource, string]>([
    ['segment-created', 'Found when the project was created'],
    ['organization-created', 'Found when the company was created'],
    ['backfill', 'Found in a review of existing companies'],
  ])('describes %s', (source, label) => {
    expect(projectMatchSourceLabel(source)).toBe(label);
  });

  it('falls back to a generic label for a source it does not know', () => {
    expect(projectMatchSourceLabel('llm-review' as DataQualityProjectMatchSource)).toBe(
      'Found by a name match',
    );
  });
});

describe('projectMatchLevelLabel', () => {
  it.each<[DataQualityProjectMatchLevel, string]>([
    ['projectGroup', 'Project group'],
    ['project', 'Project'],
    ['subproject', 'Sub-project'],
  ])('names the %s level', (level, label) => {
    expect(projectMatchLevelLabel(level)).toBe(label);
  });

  it('falls back to "Project" for a level it does not know', () => {
    expect(projectMatchLevelLabel('workspace' as DataQualityProjectMatchLevel)).toBe('Project');
  });
});
