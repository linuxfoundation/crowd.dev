// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type { Component } from 'vue';
import type { RouteRecordRaw } from 'vue-router';

export interface AppModule {
  routes?: RouteRecordRaw[];
  components?: Record<string, Component>;
}
