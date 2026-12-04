// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from 'vitest';
import {
  projectMatchAnalyzedOn,
  projectMatchEvidenceFacts,
  projectMatchRecommendationBadge,
  projectMatchRecommendationLabel,
} from '@/modules/data-quality/config/project-match-recommendation';
import type { DataQualityProjectMatchRecommendation } from '@/modules/data-quality/types/DataQualitySuggestion';

describe('projectMatchRecommendationLabel', () => {
  it.each<[DataQualityProjectMatchRecommendation, string]>([
    ['block', 'AI suggests: block affiliations'],
    ['keep', 'AI suggests: keep affiliations'],
    ['unsure', 'AI is unsure'],
  ])('labels %s', (recommendation, label) => {
    expect(projectMatchRecommendationLabel(recommendation)).toBe(label);
  });

  it('treats a recommendation it does not know as unsure', () => {
    expect(projectMatchRecommendationLabel('merge' as DataQualityProjectMatchRecommendation)).toBe(
      'AI is unsure',
    );
  });
});

describe('projectMatchRecommendationBadge', () => {
  it('makes a suggested block stand out from the other two', () => {
    expect(projectMatchRecommendationBadge('block')).toBe('warning');
    expect(projectMatchRecommendationBadge('keep')).toBe('secondary');
    expect(projectMatchRecommendationBadge('unsure')).toBe('tertiary');
  });
});

describe('projectMatchEvidenceFacts', () => {
  it('summarizes people, company email roles, domains and titles', () => {
    expect(
      projectMatchEvidenceFacts({
        organization: {
          people: 136,
          roles: 201,
          rolesBySource: { 'email-domain': 88, ui: 113 },
          verifiedDomains: ['hashgraph.com', 'swirldslabs.com'],
          commonTitles: [
            { title: 'Senior Software Engineer', roles: 11 },
            { title: 'Staff Software Engineer', roles: 11 },
            { title: 'Principal Software Engineer', roles: 6 },
            { title: 'Intern', roles: 2 },
          ],
        },
      }),
    ).toEqual([
      '136 people',
      '88 of 201 roles from a company email',
      'Domains: hashgraph.com, swirldslabs.com',
      'Titles: Senior Software Engineer (11), Staff Software Engineer (11), Principal Software Engineer (6)',
    ]);
  });

  it('says zero when no role comes from a company email', () => {
    expect(
      projectMatchEvidenceFacts({
        organization: { people: 47, roles: 47, rolesBySource: { ui: 47 } },
      }),
    ).toEqual(['47 people', '0 of 47 roles from a company email']);
  });

  it('says nothing about company email roles when their sources were not gathered', () => {
    expect(projectMatchEvidenceFacts({ organization: { people: 40, roles: 47 } })).toEqual([
      '40 people',
    ]);
  });

  it('uses the singular for one person and one role', () => {
    expect(
      projectMatchEvidenceFacts({
        organization: { people: 1, roles: 1, rolesBySource: { 'email-domain': 1 } },
      }),
    ).toEqual(['1 person', '1 of 1 role from a company email']);
  });

  it('leaves out what the record does not have', () => {
    expect(
      projectMatchEvidenceFacts({
        organization: { people: 0, roles: 0, verifiedDomains: [], commonTitles: [] },
      }),
    ).toEqual(['0 people']);
  });

  it.each([null, undefined, {}])('shows nothing for %s', (evidence) => {
    expect(projectMatchEvidenceFacts(evidence)).toEqual([]);
  });
});

describe('projectMatchEvidenceFacts with many domains', () => {
  it('lists three domains and counts the rest', () => {
    expect(
      projectMatchEvidenceFacts({
        organization: { verifiedDomains: ['a.org', 'b.org', 'c.org', 'd.org', 'e.org'] },
      }),
    ).toEqual(['Domains: a.org, b.org, c.org and 2 more']);
  });
});

describe('projectMatchAnalyzedOn', () => {
  it('says when the evidence was gathered', () => {
    expect(projectMatchAnalyzedOn('2026-12-02T14:03:35.203Z')).toBe('Analyzed on Dec 2, 2026');
  });

  it.each([null, undefined, '', 'not a date'])('says nothing for %s', (value) => {
    expect(projectMatchAnalyzedOn(value)).toBeNull();
  });
});
