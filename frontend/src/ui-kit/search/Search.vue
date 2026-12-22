<template>
  <lf-input v-model="valueProxy">
    <template #prefix>
      <lf-icon name="search" />
    </template>
    <template v-if="typeof valueProxy === 'string' && valueProxy.length" #suffix>
      <div @click="valueProxy = ''">
        <lf-icon name="xmark-circle" type="regular" class="text-gray-300" />
      </div>
    </template>
  </lf-input>
</template>

<script setup lang="ts">
import { ref, toValue, watch } from 'vue';
import { debounce } from 'lodash';
import LfInput from '@/ui-kit/input/Input.vue';
import LfIcon from '@/ui-kit/icon/Icon.vue';

defineOptions({
  name: 'LfSearch',
});

const props = defineProps<{
  lazy?: boolean,
}>();

const model = defineModel<string | number>({ required: true });

const valueProxy = ref<string | number>(toValue(model));

const emitValue = (value: string | number) => {
  model.value = value;
};

const debouncedEmitValue = debounce(emitValue, 300);

watch(valueProxy, (newVal) => {
  if (props.lazy) {
    debouncedEmitValue(newVal);
  } else {
    emitValue(newVal);
  }
});

watch(model, (newVal) => {
  valueProxy.value = newVal;
});
</script>
