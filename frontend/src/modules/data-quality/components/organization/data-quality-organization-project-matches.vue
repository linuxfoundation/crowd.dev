<template>
  <div>
    <div v-if="isPending" class="flex justify-center py-20">
      <lf-spinner />
    </div>
    <div v-else-if="isError && matches.length === 0" class="flex flex-col items-center pt-16">
      <p class="text-sm text-center text-gray-600 leading-5">
        We couldn't load the project name matches. Reload the page to try again.
      </p>
    </div>
    <lf-scroll-body-controll v-else-if="matches.length > 0" @bottom="loadMore()">
      <lf-data-quality-organization-project-match-item
        v-for="match of matches"
        :key="match.id"
        :match="match"
      >
        <template #action>
          <div class="flex gap-3 shrink-0">
            <lf-button
              type="secondary"
              size="small"
              :disabled="isDeciding"
              @click="reject(match)"
            >
              Keep affiliations
            </lf-button>
            <lf-button
              type="danger"
              size="small"
              :disabled="isDeciding"
              @click="block(match)"
            >
              Block affiliations
            </lf-button>
          </div>
        </template>
      </lf-data-quality-organization-project-match-item>
      <div v-if="hasNextPage" class="pt-4 flex items-center gap-4">
        <lf-button
          type="primary-ghost"
          loading-text="Loading matches..."
          :loading="isFetchingNextPage"
          :disabled="isDeciding"
          @click="loadMore()"
        >
          Load more
        </lf-button>
        <p v-if="isFetchNextPageError" class="text-small text-red-500">
          We couldn't load more matches. Try again.
        </p>
      </div>
    </lf-scroll-body-controll>
    <div v-else class="flex flex-col items-center pt-16">
      <lf-icon name="shuffle" :size="160" class="text-gray-200 flex items-center mb-8" />
      <h5 class="text-center text-lg font-semibold mb-4">
        No project name matches
      </h5>
      <p class="text-sm text-center text-gray-600 leading-5">
        No company is waiting for a decision because it shares its name with an LF project
      </p>
    </div>
  </div>
</template>

<script lang="ts" setup>
import { computed } from 'vue';
import { isAxiosError } from 'axios';
import escapeHtml from 'lodash/escape';
import { useMutation } from '@tanstack/vue-query';
import LfDataQualityOrganizationProjectMatchItem
  from '@/modules/data-quality/components/organization/data-quality-organization-project-match-item.vue';
import { useOrganizationProjectMatchesQuery } from '@/modules/data-quality/queries/useOrganizationProjectMatchesQuery';
import type { DataQualityOrganizationProjectMatch } from '@/modules/data-quality/types/DataQualitySuggestion';
import {
  blockAffiliations,
  rejectOrganizationProjectMatch,
} from '@/modules/organization/services/organization.api.service';
import ConfirmDialog from '@/shared/dialog/confirm-dialog';
import { ToastStore } from '@/shared/message/notification';
import { useInvalidate } from '@/shared/queries/invalidate';
import LfButton from '@/ui-kit/button/Button.vue';
import LfIcon from '@/ui-kit/icon/Icon.vue';
import LfScrollBodyControll from '@/ui-kit/scrollcontroll/ScrollBodyControll.vue';
import LfSpinner from '@/ui-kit/spinner/Spinner.vue';

defineOptions({
  name: 'LfDataQualityOrganizationProjectMatches',
});

const invalidate = useInvalidate();

const {
  matches,
  isPending,
  isError,
  hasNextPage,
  isFetchingNextPage,
  isFetchNextPageError,
  fetchNextPage,
} = useOrganizationProjectMatchesQuery();

const onError = (error: unknown) => {
  const message = isAxiosError(error) && typeof error.response?.data === 'string'
    ? error.response.data
    : 'Something went wrong';
  ToastStore.error(message);
  return invalidate.organizationProjectMatches();
};

const rejectMutation = useMutation({
  mutationFn: (match: DataQualityOrganizationProjectMatch) => rejectOrganizationProjectMatch(match.id),
  onSuccess: (_, match) => {
    ToastStore.success(`Affiliations kept for ${match.displayName}`);
    return invalidate.organizationProjectMatches();
  },
  onError,
});

const blockMutation = useMutation({
  mutationFn: (match: DataQualityOrganizationProjectMatch) => blockAffiliations(match.organizationId),
  onSuccess: (_, match) => {
    ToastStore.success(`Affiliations blocked for ${match.displayName}`);
    return Promise.all([invalidate.organizationProjectMatches(), invalidate.organizations()]);
  },
  onError,
});

const isDeciding = computed(() => rejectMutation.isPending.value || blockMutation.isPending.value);

const reject = (match: DataQualityOrganizationProjectMatch) => {
  if (!isDeciding.value) {
    rejectMutation.mutate(match);
  }
};

const block = (match: DataQualityOrganizationProjectMatch) => {
  if (isDeciding.value) {
    return;
  }

  ConfirmDialog({
    type: 'danger',
    title: 'Block affiliations',
    message: `People will no longer be affiliated with ${escapeHtml(match.displayName)}, in any project. `
      + 'Use this when the company is the project itself, not an employer.',
    confirmButtonText: 'Block affiliations',
    cancelButtonText: 'Cancel',
    icon: 'fa-ban fa-light',
  })
    .then(() => blockMutation.mutate(match))
    .catch(() => undefined);
};

const loadMore = () => {
  if (hasNextPage.value && !isFetchingNextPage.value && !isDeciding.value) {
    fetchNextPage();
  }
};
</script>
