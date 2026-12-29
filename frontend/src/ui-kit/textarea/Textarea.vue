<template>
  <div class="c-input" :class="['c-input', { 'is-invalid': props.invalid }]">
    <textarea :id="id" v-model="value" :placeholder="props.placeholder" :disabled="props.disabled" class="h-full" v-bind="$attrs" />
  </div>
</template>

<script setup lang="ts">
import { useFieldControl } from '@/ui-kit/field/useFieldControl';

defineOptions({
  name: 'LfTextarea',
});

const props = withDefaults(defineProps<{
  placeholder?: string,
  disabled?: boolean,
  invalid?: boolean,
}>(), {
  placeholder: '',
  disabled: false,
  invalid: false,
});

const value = defineModel<string | number>({ required: true });
const id = useFieldControl();
</script>
