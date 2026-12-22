<template>
  <label
    class="c-checkbox"
    :class="[
      `c-checkbox--${props.size}`,
      props.multiple && 'c-checkbox--multiple',
    ]"
  >
    <input v-model="checked" :indeterminate="indeterminate" type="checkbox" :value="props.value" :disabled="props.disabled">
    <span class="flex flex-col">
      <slot />
    </span>
  </label>
</template>

<script setup lang="ts">
import type { CheckboxSize } from '@/ui-kit/checkbox/types/CheckboxSize';

defineOptions({
  name: 'LfCheckbox',
});

const props = withDefaults(defineProps<{
  size?: CheckboxSize,
  value?: string | boolean,
  disabled?: boolean,
  multiple?: boolean,
  indeterminate?: boolean,
}>(), {
  size: 'medium',
  value: true,
  disabled: false,
  multiple: false,
  indeterminate: false,
});

const checked = defineModel<string | boolean | string[]>({ required: true });
</script>
