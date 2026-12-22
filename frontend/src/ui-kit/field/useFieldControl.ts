// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { inject, onUnmounted, provide, ref, useId } from 'vue';
import type { InjectionKey, Ref } from 'vue';

const fieldControlKey: InjectionKey<Ref<string | undefined>> = Symbol('fieldControl');

export const provideFieldControl = (): Ref<string | undefined> => {
  const controlId = ref<string>();
  provide(fieldControlKey, controlId);
  return controlId;
};

// The first control inside a field becomes the one its label points to.
export const useFieldControl = (): string => {
  const id = useId();
  const controlId = inject(fieldControlKey, undefined);

  if (controlId && !controlId.value) {
    controlId.value = id;
    onUnmounted(() => {
      controlId.value = undefined;
    });
  }

  return id;
};
