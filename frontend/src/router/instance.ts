// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type { Router } from 'vue-router';

let routerInstance: Router;

export const setRouter = (router: Router): void => {
  routerInstance = router;
};

export const getRouter = (): Router => routerInstance;
