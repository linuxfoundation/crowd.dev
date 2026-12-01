<template>
  <article class="border-b border-gray-100 py-5 flex items-center justify-between gap-4">
    <div class="flex items-center gap-4 min-w-0">
      <lf-avatar
        :src="match.logo ?? undefined"
        :name="match.displayName"
        :size="32"
        img-class="!object-contain"
      >
        <template #placeholder>
          <div class="w-full h-full bg-gray-50 flex items-center justify-center">
            <lf-icon name="house-building" :size="16" class="text-gray-400" />
          </div>
        </template>
      </lf-avatar>
      <div class="flex flex-col gap-1 min-w-0">
        <div class="flex items-center gap-2">
          <router-link
            :to="{ name: 'organizationView', params: { id: match.organizationId } }"
            target="_blank"
            class="text-medium font-semibold truncate text-black hover:text-primary-500"
            style="max-width: 30ch"
          >
            {{ match.displayName }}
          </router-link>
          <span class="text-small text-gray-500">
            {{ formatNumberToCompact(+match.activityCount) }} activities
          </span>
        </div>
        <p class="text-small text-gray-500 truncate">
          Same name as the LF {{ projectMatchLevelLabel(match.segmentType).toLowerCase() }}
          <span class="font-semibold text-gray-900">{{ match.segmentName }}</span>
          · {{ projectMatchSourceLabel(match.detectedBy) }}
        </p>
      </div>
    </div>
    <slot name="action" />
  </article>
</template>

<script lang="ts" setup>
import type { DataQualityOrganizationProjectMatch } from '@/modules/data-quality/types/DataQualitySuggestion';
import {
  projectMatchLevelLabel,
  projectMatchSourceLabel,
} from '@/modules/data-quality/config/project-match-labels';
import LfAvatar from '@/ui-kit/avatar/Avatar.vue';
import LfIcon from '@/ui-kit/icon/Icon.vue';
import { formatNumberToCompact } from '@/utils/number';

defineOptions({
  name: 'LfDataQualityOrganizationProjectMatchItem',
});

defineProps<{
  match: DataQualityOrganizationProjectMatch,
}>();
</script>
