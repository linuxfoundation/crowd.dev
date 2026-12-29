<template>
  <label
    class="c-switch"
    :class="[
      `c-switch--${props.size}`,
    ]"
  >
    <span v-if="$slots.inactive" class="flex flex-col">
      <slot name="inactive" />
    </span>
    <input v-model="checked" type="checkbox" :value="props.value" :disabled="props.disabled">
    <span v-if="$slots.default" class="flex flex-col">
      <slot />
    </span>
  </label>
</template>

<script setup lang="ts">
import type { CheckboxSize } from '@/ui-kit/checkbox/types/CheckboxSize';

defineOptions({
  name: 'LfSwitch',
});

const props = withDefaults(defineProps<{
  size?: CheckboxSize,
  value?: string | boolean,
  disabled?: boolean,
}>(), {
  size: 'small',
  value: true,
  disabled: false,
});

const checked = defineModel<string | boolean>({ required: true });
</script>
