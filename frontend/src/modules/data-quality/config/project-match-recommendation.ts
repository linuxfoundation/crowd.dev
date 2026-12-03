// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type {
  DataQualityProjectMatchEvidence,
  DataQualityProjectMatchRecommendation,
} from '@/modules/data-quality/types/DataQualitySuggestion';
import type { BadgeType } from '@/ui-kit/badge/types/BadgeType';

const COMPANY_EMAIL_SOURCE = 'email-domain';
const MAX_TITLES = 3;
const MAX_DOMAINS = 3;

const labels: Record<DataQualityProjectMatchRecommendation, string> = {
  block: 'AI suggests: block affiliations',
  keep: 'AI suggests: keep affiliations',
  unsure: 'AI is unsure',
};

const badges: Record<DataQualityProjectMatchRecommendation, BadgeType> = {
  block: 'warning',
  keep: 'secondary',
  unsure: 'tertiary',
};

export const projectMatchRecommendationLabel = (
  recommendation: DataQualityProjectMatchRecommendation,
): string => labels[recommendation] ?? labels.unsure;

export const projectMatchRecommendationBadge = (
  recommendation: DataQualityProjectMatchRecommendation,
): BadgeType => badges[recommendation] ?? badges.unsure;

const plural = (count: number, one: string, many: string): string =>
  `${count} ${count === 1 ? one : many}`;

export const projectMatchEvidenceFacts = (
  evidence?: DataQualityProjectMatchEvidence | null,
): string[] => {
  const organization = evidence?.organization;
  if (!organization) {
    return [];
  }

  const facts: string[] = [];

  if (typeof organization.people === 'number') {
    facts.push(plural(organization.people, 'person', 'people'));
  }

  if (
    typeof organization.roles === 'number' &&
    organization.roles > 0 &&
    organization.rolesBySource
  ) {
    const fromCompanyEmail = organization.rolesBySource[COMPANY_EMAIL_SOURCE] ?? 0;
    facts.push(
      `${fromCompanyEmail} of ${plural(organization.roles, 'role', 'roles')} from a company email`,
    );
  }

  if (organization.verifiedDomains?.length) {
    const shown = organization.verifiedDomains.slice(0, MAX_DOMAINS).join(', ');
    const more = organization.verifiedDomains.length - MAX_DOMAINS;
    facts.push(`Domains: ${shown}${more > 0 ? ` and ${more} more` : ''}`);
  }

  if (organization.commonTitles?.length) {
    const titles = organization.commonTitles
      .slice(0, MAX_TITLES)
      .map(({ title, roles }) => `${title} (${roles})`);
    facts.push(`Titles: ${titles.join(', ')}`);
  }

  return facts;
};

export const projectMatchAnalyzedOn = (recommendedAt?: string | null): string | null => {
  const date = recommendedAt ? new Date(recommendedAt) : null;
  if (!date || Number.isNaN(date.getTime())) {
    return null;
  }

  const day = date.toLocaleDateString('en-US', {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    timeZone: 'UTC',
  });

  return `Analyzed on ${day}`;
};
