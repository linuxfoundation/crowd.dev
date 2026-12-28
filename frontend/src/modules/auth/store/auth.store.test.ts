import { createPinia, setActivePinia } from 'pinia';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const storage = vi.hoisted(() => new Map<string, string>());
const mocks = vi.hoisted(() => ({
  auth0Logout: vi.fn<() => Promise<string>>(),
  signOut: vi.fn<() => Promise<void>>(),
}));

vi.mock('@/config', () => ({ default: {}, isProduction: false, isStaging: false }));
vi.mock('@/modules/auth/services/auth0.service', () => ({
  Auth0Service: { logout: mocks.auth0Logout },
}));
vi.mock('@/modules/auth/services/auth.api.service', () => ({
  AuthApiService: { signOut: mocks.signOut },
}));
vi.mock('@/modules/auth/auth.socket', () => ({ disconnectSocket: vi.fn() }));
vi.mock('@/shared/error/errors', () => ({ default: {} }));
vi.mock('@/shared/modules/monitoring/identify', () => ({ default: vi.fn() }));
vi.mock('@/shared/modules/monitoring/useSessionTracking', () => ({ default: vi.fn() }));
vi.mock('@/utils/datadog/rum', () => ({ setRumUser: vi.fn() }));
vi.mock('@/utils/intercom', () => ({ boot: vi.fn(), shutdown: vi.fn() }));

describe('useAuthStore logout', () => {
  beforeEach(() => {
    vi.stubGlobal('localStorage', {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, value),
      removeItem: (key: string) => storage.delete(key),
    });
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    setActivePinia(createPinia());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    mocks.auth0Logout.mockReset();
    mocks.signOut.mockReset();
  });

  async function logoutWithStoredToken() {
    const { AuthService } = await import('@/modules/auth/services/auth.service');
    const { useAuthStore } = await import('./auth.store');
    AuthService.setToken('user-token');
    const tokenAt = {
      signOut: 'not called' as string | null,
      auth0Logout: 'not called' as string | null,
    };
    mocks.signOut.mockImplementation(() => {
      tokenAt.signOut = AuthService.getToken();
      return Promise.resolve();
    });
    mocks.auth0Logout.mockImplementation(() => {
      tokenAt.auth0Logout = AuthService.getToken();
      return Promise.resolve('auth0-result');
    });

    return { tokenAt, useAuthStore };
  }

  it('ends the api session with the stored token, then removes it before the Auth0 logout', async () => {
    const { tokenAt, useAuthStore } = await logoutWithStoredToken();

    const result = await useAuthStore().logout();

    expect(tokenAt.signOut).toBe('user-token');
    expect(tokenAt.auth0Logout).toBeNull();
    expect(result).toBe('auth0-result');
  });

  it('still removes the token and logs out of Auth0 when the sign-out request fails', async () => {
    const { tokenAt, useAuthStore } = await logoutWithStoredToken();
    mocks.signOut.mockRejectedValue(new Error('network'));

    const result = await useAuthStore().logout();

    expect(tokenAt.auth0Logout).toBeNull();
    expect(result).toBe('auth0-result');
  });
});
