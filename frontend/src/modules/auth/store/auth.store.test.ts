import { createPinia, setActivePinia } from 'pinia';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const storage = vi.hoisted(() => new Map<string, string>());
const mocks = vi.hoisted(() => ({
  auth0Logout: vi.fn<() => Promise<string>>(),
  signOut: vi.fn<(token: string) => Promise<void>>(),
  ssoGetToken: vi.fn<() => Promise<string>>(),
}));

vi.mock('@/config', () => ({ default: {}, isProduction: false, isStaging: false }));
vi.mock('@/modules/auth/services/auth0.service', () => ({
  Auth0Service: { logout: mocks.auth0Logout },
}));
vi.mock('@/modules/auth/services/auth.api.service', () => ({
  AuthApiService: { signOut: mocks.signOut, ssoGetToken: mocks.ssoGetToken },
}));
vi.mock('@/modules/auth/auth.socket', () => ({ disconnectSocket: vi.fn() }));
vi.mock('@/shared/error/errors', () => ({ default: {} }));
vi.mock('@/shared/modules/monitoring/identify', () => ({ default: vi.fn() }));
vi.mock('@/shared/modules/monitoring/useSessionTracking', () => ({ default: vi.fn() }));
vi.mock('@/utils/datadog/rum', () => ({ setRumUser: vi.fn() }));
vi.mock('@/utils/intercom', () => ({ boot: vi.fn(), shutdown: vi.fn() }));

describe('useAuthStore sign-out', () => {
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
    mocks.ssoGetToken.mockReset();
  });

  async function storeWithToken() {
    const { AuthService } = await import('@/modules/auth/services/auth.service');
    const { useAuthStore } = await import('./auth.store');
    AuthService.setToken('user-token');
    const tokenAtAuth0Logout = { value: 'not called' as string | null };
    mocks.auth0Logout.mockImplementation(() => {
      tokenAtAuth0Logout.value = AuthService.getToken();
      return Promise.resolve('auth0-result');
    });

    return { store: useAuthStore(), tokenAtAuth0Logout };
  }

  it('ends the api session with the stored token without waiting for it to remove the token and log out of Auth0', async () => {
    const { store, tokenAtAuth0Logout } = await storeWithToken();
    mocks.signOut.mockReturnValue(new Promise(() => {}));

    const result = await store.signOut();

    expect(mocks.signOut).toHaveBeenCalledWith('user-token');
    expect(tokenAtAuth0Logout.value).toBeNull();
    expect(result).toBe('auth0-result');
  });

  it('still logs out when the sign-out request fails', async () => {
    const { store, tokenAtAuth0Logout } = await storeWithToken();
    mocks.signOut.mockRejectedValue(new Error('network'));

    await expect(store.signOut()).resolves.toBe('auth0-result');
    expect(tokenAtAuth0Logout.value).toBeNull();
  });

  it('logs out locally without ending the api session when the sign-in callback fails', async () => {
    const { store, tokenAtAuth0Logout } = await storeWithToken();
    mocks.ssoGetToken.mockRejectedValue(new Error('exchange failed'));

    await store.authCallback('id-token');

    expect(mocks.signOut).not.toHaveBeenCalled();
    expect(tokenAtAuth0Logout.value).toBeNull();
  });
});
