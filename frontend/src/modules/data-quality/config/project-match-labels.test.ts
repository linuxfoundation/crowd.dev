// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from 'vitest';
import {
  organizationIssueTypeFromQuery,
  projectMatchLevelLabel,
  projectMatchParentName,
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

describe('projectMatchParentName', () => {
  it('has no parent to show when the row is stored on the level that matched', () => {
    expect(
      projectMatchParentName({ segmentName: 'CHAOSS', matchedSegmentName: 'CHAOSS' }),
    ).toBeNull();
  });

  it('ignores case and surrounding spaces when comparing the two names', () => {
    expect(
      projectMatchParentName({ segmentName: 'Zephyr', matchedSegmentName: ' zephyr ' }),
    ).toBeNull();
  });

  it('names the level the row is stored on when another level matched', () => {
    expect(
      projectMatchParentName({ segmentName: 'Ropomoda', matchedSegmentName: 'Syncfiddle Project' }),
    ).toBe('Ropomoda');
  });
});

describe('organizationIssueTypeFromQuery', () => {
  it.each(['merge-suggestions', 'fake-suggestions', 'project-matches'])(
    'opens %s when the url asks for it',
    (type) => {
      expect(organizationIssueTypeFromQuery(type)).toBe(type);
    },
  );

  it.each([undefined, null, '', 'bot-suggestions', ['project-matches']])(
    'opens merge suggestions for %s',
    (value) => {
      expect(organizationIssueTypeFromQuery(value)).toBe('merge-suggestions');
    },
  );
});
