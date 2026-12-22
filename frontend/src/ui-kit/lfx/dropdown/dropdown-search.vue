<!--
Copyright (c) 2025 The Linux Foundation and each contributor.
SPDX-License-Identifier: MIT
-->
<template>
  <label
    class="flex items-center justify-between px-3 py-2 gap-2"
    @click.stop
  >
    <lf-icon
      name="search"
      :size="16"
      class="text-neutral-400"
    />
    <input
      v-model="model"
      type="text"
      class="!outline-none !shadow-none flex-grow text-sm text-neutral-900 leading-5"
      :placeholder="props.placeholder || 'Search...'"
      @input="changedValue"
    />
    <lf-icon
      v-if="model.length > 0"
      name="circle-xmark"
      :size="16"
      type="solid"
      class="text-neutral-300 cursor-pointer"
      @click="
        model = '';
        changedValue();
      "
    />
  </label>
</template>

<script setup lang="ts">
import { ref, toValue } from 'vue';
import { debounce } from 'lodash-es';
import LfIcon from '@/ui-kit/icon/Icon.vue';

const props = defineProps<{
  placeholder?: string;
  lazy?: boolean;
}>();

const modelValue = defineModel<string>({ required: true });

const model = ref(toValue(modelValue));

const debouncedEmit = debounce((value: string) => {
  modelValue.value = value;
}, 300);

const changedValue = () => {
  if (props.lazy) {
    debouncedEmit(model.value);
  } else {
    modelValue.value = model.value;
  }
};
</script>
