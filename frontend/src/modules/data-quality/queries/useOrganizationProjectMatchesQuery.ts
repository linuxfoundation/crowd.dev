// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { computed } from 'vue';
import { useInfiniteQuery } from '@tanstack/vue-query';
import {
  fetchOrganizationProjectMatches,
  type SuggestionsPage,
} from '@/modules/organization/services/organization.api.service';
import type { DataQualityOrganizationProjectMatch } from '@/modules/data-quality/types/DataQualitySuggestion';
import { queryKeys } from '@/shared/queries/keys';

const PAGE_SIZE = 20;

export const useOrganizationProjectMatchesQuery = () => {
  const query = useInfiniteQuery({
    queryKey: queryKeys.organizationProjectMatches.all,
    queryFn: ({ pageParam }): Promise<SuggestionsPage<DataQualityOrganizationProjectMatch>> =>
      fetchOrganizationProjectMatches(PAGE_SIZE, pageParam),
    getNextPageParam: (lastPage, pages) => {
      if (lastPage.rows.length === 0) {
        return undefined;
      }

      const loaded = pages.reduce((sum, page) => sum + page.rows.length, 0);
      return loaded < Number(lastPage.count) ? loaded : undefined;
    },
    initialPageParam: 0,
    refetchOnWindowFocus: false,
  });

  const matches = computed(() => query.data.value?.pages.flatMap(({ rows }) => rows) ?? []);

  return { ...query, matches };
};
