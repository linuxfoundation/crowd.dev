<template>
  <label
    class="c-input"
    :class="{
      'is-disabled': props.disabled,
      'is-invalid': props.invalid,
    }"
  >
    <div v-if="$slots['prefix']" class="c-input__prefix">
      <slot name="prefix" />
    </div>
    <input
      v-model="value"
      :placeholder="props.placeholder"
      :type="props.type"
      :disabled="props.disabled"
      v-bind="$attrs"
    />
    <div v-if="$slots.suffix" class="c-input__suffix">
      <slot name="suffix" />
    </div>
  </label>
</template>

<script setup lang="ts">
defineOptions({
  name: 'LfInput',
});

const props = withDefaults(defineProps<{
  placeholder?: string,
  disabled?: boolean,
  invalid?: boolean,
  type?: string,
}>(), {
  placeholder: '',
  disabled: false,
  invalid: false,
  type: 'text',
});

const value = defineModel<string | number>({ required: true });
</script>
