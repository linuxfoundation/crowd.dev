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
        <p class="text-small text-gray-500 truncate" :title="description">
          <template v-if="parentName">
            Same name as
            <span class="font-semibold text-gray-900">{{ match.matchedSegmentName }}</span>,
            recorded on the LF {{ levelLabel }}
            <span class="font-semibold text-gray-900">{{ parentName }}</span>
          </template>
          <template v-else>
            Same name as the LF {{ levelLabel }}
            <span class="font-semibold text-gray-900">{{ match.segmentName }}</span>
          </template>
          · {{ projectMatchSourceLabel(match.detectedBy) }}
        </p>
        <div v-if="match.recommendation" class="flex flex-col gap-1 pt-1">
          <div class="flex items-start gap-2">
            <lf-badge
              :type="projectMatchRecommendationBadge(match.recommendation)"
              size="small"
              class="!font-semibold shrink-0"
            >
              {{ projectMatchRecommendationLabel(match.recommendation) }}
            </lf-badge>
            <p v-if="match.recommendationReason" class="text-small text-gray-900 min-w-0 break-words">
              {{ match.recommendationReason }}
            </p>
          </div>
          <p v-if="evidenceFacts.length > 0" class="text-tiny text-gray-500 break-words">
            {{ evidenceFacts.join(' · ') }}
          </p>
        </div>
      </div>
    </div>
    <slot name="action" />
  </article>
</template>

<script lang="ts" setup>
import type { DataQualityOrganizationProjectMatch } from '@/modules/data-quality/types/DataQualitySuggestion';
import { computed } from 'vue';
import {
  projectMatchLevelLabel,
  projectMatchParentName,
  projectMatchSourceLabel,
} from '@/modules/data-quality/config/project-match-labels';
import {
  projectMatchAnalyzedOn,
  projectMatchEvidenceFacts,
  projectMatchRecommendationBadge,
  projectMatchRecommendationLabel,
} from '@/modules/data-quality/config/project-match-recommendation';
import LfAvatar from '@/ui-kit/avatar/Avatar.vue';
import LfBadge from '@/ui-kit/badge/Badge.vue';
import LfIcon from '@/ui-kit/icon/Icon.vue';
import { formatNumberToCompact } from '@/utils/number';

defineOptions({
  name: 'LfDataQualityOrganizationProjectMatchItem',
});

const props = defineProps<{
  match: DataQualityOrganizationProjectMatch,
}>();

const parentName = computed(() => projectMatchParentName(props.match));
const levelLabel = computed(() => projectMatchLevelLabel(props.match.segmentType).toLowerCase());
const evidenceFacts = computed(() => {
  const facts = projectMatchEvidenceFacts(props.match.recommendationEvidence);
  const analyzedOn = projectMatchAnalyzedOn(props.match.recommendedAt);

  return analyzedOn ? [...facts, analyzedOn] : facts;
});
const description = computed(() => {
  const project = parentName.value
    ? `Same name as ${props.match.matchedSegmentName}, recorded on the LF ${levelLabel.value} ${parentName.value}`
    : `Same name as the LF ${levelLabel.value} ${props.match.segmentName}`;

  return `${project} · ${projectMatchSourceLabel(props.match.detectedBy)}`;
});
</script>
