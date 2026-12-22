<template>
  <label
    class="c-radio"
    :class="[
      `c-radio--${props.size}`,
    ]"
  >
    <input v-model="checked" type="radio" :value="props.value" :disabled="props.disabled" :name="props.name">
    <span class="flex flex-col">
      <slot />
    </span>
  </label>
</template>

<script setup lang="ts">
import type { RadioSize } from '@/ui-kit/radio/types/RadioSize';

defineOptions({
  name: 'LfRadio',
});

const props = withDefaults(defineProps<{
  size?: RadioSize,
  value?: string,
  name?: string,
  disabled?: boolean,
}>(), {
  size: 'medium',
  value: '',
  name: '',
  disabled: false,
});

const checked = defineModel<string>({ required: true });
</script>
