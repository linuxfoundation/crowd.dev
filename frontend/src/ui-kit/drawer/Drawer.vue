<template>
  <div v-if="isDrawerOpened">
    <teleport to="body">
      <div class="c-drawer" @click="clickOutsideClose()">
        <div class="c-drawer__content" :style="{ 'max-width': props.width }" v-bind="$attrs" @click.stop>
          <slot :close="close" />
        </div>
      </div>
    </teleport>
  </div>
</template>

<script lang="ts" setup>
import { watch } from 'vue';

defineOptions({
  name: 'LfDrawer',
});

const props = withDefaults(defineProps<{
  width?: string,
  closeFunction?:() => boolean,
}>(), {
  width: '37.5rem',
  closeFunction: () => true,
});

const isDrawerOpened = defineModel<boolean>({ required: true });

const close = () => {
  isDrawerOpened.value = false;
};

const clickOutsideClose = () => {
  const canClose = props.closeFunction();
  if (canClose) {
    close();
  }
};

const onEscapeKeyUp = (event: KeyboardEvent) => {
  if (event.which === 27) {
    clickOutsideClose();
  }
};

watch(isDrawerOpened, (show: boolean) => {
  if (!show) {
    window.removeEventListener('keyup', onEscapeKeyUp);
  } else {
    window.addEventListener('keyup', onEscapeKeyUp);
  }
}, { immediate: true });
</script>
