// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const completeEnv: Record<string, string> = {
  VUE_APP_FRONTEND_HOST: 'localhost:8081',
  VUE_APP_FRONTEND_PROTOCOL: 'http',
  VUE_APP_BACKEND_URL: 'http://localhost:8080/api',
  VUE_APP_WEBSOCKETS_URL: 'http://localhost:8080',
  VUE_APP_ENV: 'local',
  VUE_APP_AUTH0_DOMAIN: 'auth.test',
  VUE_APP_AUTH0_CLIENT_ID: 'client',
  VUE_APP_AUTH0_DATABASE: 'database',
  VUE_APP_LF_TENANT_ID: 'tenant',
};

const loadConfig = (overrides: Record<string, string> = {}) => {
  Object.entries({ ...completeEnv, ...overrides }).forEach(([key, value]) =>
    vi.stubEnv(key, value),
  );
  return import('@/config');
};

describe('config', () => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});

  beforeEach(() => {
    vi.resetModules();
    warn.mockClear();
  });

  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it.each([
    ['production', [true, false, false]],
    ['staging', [false, true, false]],
    ['local', [false, false, true]],
  ])('derives the environment flags for %s', async (env, expected) => {
    const { isProduction, isStaging, isLocal } = await loadConfig({ VUE_APP_ENV: env });

    expect([isProduction, isStaging, isLocal]).toEqual(expected);
  });

  it('stays quiet when every required key is set', async () => {
    const { validateConfig } = await loadConfig();
    validateConfig();

    expect(warn).not.toHaveBeenCalled();
  });

  it('names the missing keys', async () => {
    const { validateConfig } = await loadConfig({
      VUE_APP_LF_TENANT_ID: '',
      VUE_APP_AUTH0_DOMAIN: '',
    });
    validateConfig();

    expect(warn).toHaveBeenCalledWith(
      '[config] missing or unsubstituted: VUE_APP_AUTH0_DOMAIN, VUE_APP_LF_TENANT_ID',
    );
  });

  it('reports placeholders the entrypoint did not replace', async () => {
    const { validateConfig } = await loadConfig({ VUE_APP_BACKEND_URL: '' });
    validateConfig();

    expect(warn).toHaveBeenCalledWith(expect.stringContaining('VUE_APP_BACKEND_URL'));
  });

  it('stays quiet in production', async () => {
    const { validateConfig } = await loadConfig({
      VUE_APP_ENV: 'production',
      VUE_APP_LF_TENANT_ID: '',
    });
    validateConfig();

    expect(warn).not.toHaveBeenCalled();
  });
});
