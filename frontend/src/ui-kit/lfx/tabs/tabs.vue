<template>
  <div class="lfx-c-tabs" :class="`lfx-c-tabs--${props.size}`">
    <slot />
  </div>
</template>

<script setup lang="ts">
import { onMounted, watch } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import type { TabsSize } from '@/ui-kit/tabs/types/TabsSize';

defineOptions({
  name: 'LfxTabs',
});

const props = withDefaults(defineProps<{
  size?: TabsSize,
  fragment?: boolean,
}>(), {
  size: 'medium',
  fragment: true,
});

const route = useRoute();
const router = useRouter();

const model = defineModel<string>({ default: '' });

watch(model, () => {
  if (props.fragment) {
    router.replace({
      ...route,
      hash: `#${model.value}`,
    });
  }
});

const readHash = () => {
  if (!props.fragment) {
    return;
  }
  const hash = route?.hash.replace('#', '');
  if (hash && hash !== model.value) {
    model.value = hash;
  }
};

onMounted(() => {
  readHash();
});

watch(() => route?.hash, () => {
  readHash();
});
</script>
