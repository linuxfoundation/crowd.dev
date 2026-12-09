<template>
  <lf-button type="outline" @click="isSettingsDrawerOpen = true">
    <lf-icon name="link-simple" />
    <slot>Connect</slot>
  </lf-button>

  <lf-github-nango-settings-drawer
    v-if="isSettingsDrawerOpen"
    v-model="isSettingsDrawerOpen"
    :integration="existingIntegration"
    :segment-id="props.segmentId"
    :grandparent-id="props.grandparentId"
    @connected="emit('connected')"
  />
</template>

<script setup lang="ts">
import type { Integration } from '@/modules/admin/modules/integration/types/Integration';
import type { GitHubSettings } from '@/config/integrations/github-nango/types/GithubSettings';
import { computed, ref } from 'vue';
import LfButton from '@/ui-kit/button/Button.vue';
import LfIcon from '@/ui-kit/icon/Icon.vue';
import LfGithubNangoSettingsDrawer from '@/config/integrations/github-nango/components/settings/github-settings-drawer.vue';

defineOptions({
  name: 'LfGithubConnect',
});

const props = defineProps<{
  integration: Integration<GitHubSettings> | undefined,
  segmentId: string | null;
  grandparentId: string | null;
}>();

const emit = defineEmits<{(e: 'connected'): void }>();

const existingIntegration = computed(() => (props.integration?.id ? props.integration : undefined));
const isSettingsDrawerOpen = ref(false);
</script>
