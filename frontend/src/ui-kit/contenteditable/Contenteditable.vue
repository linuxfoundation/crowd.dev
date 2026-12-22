<template>
  <div
    v-bind="$attrs"
    ref="editable"
    contenteditable
    class="outline-none"
    @input="onInput"
  />
</template>

<script setup lang="ts">
import {
  onMounted, ref, toValue, useTemplateRef, watch,
} from 'vue';

defineOptions({
  name: 'LfConteneditable',
});

const model = defineModel<string>({ required: true });

const editable = useTemplateRef<HTMLElement>('editable');
const proxy = ref<string>(toValue(model));
const onInput = (e: Event) => {
  // shortcut: cast hides a null target; input events always have one. revisit: if onInput is reused
  const value = (e.target as HTMLElement).innerText;
  proxy.value = value;
  model.value = value;
};

const setDefualtValue = () => {
  if (editable.value) {
    editable.value.innerText = model.value;
  }
};

watch(model, () => {
  if (proxy.value !== model.value) {
    setDefualtValue();
  }
});

onMounted(() => {
  setDefualtValue();
});
</script>
