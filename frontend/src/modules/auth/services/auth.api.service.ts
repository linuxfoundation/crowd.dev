import authAxios from '@/shared/axios/auth-axios';
import type { User } from '@/modules/auth/types/User.type';

class AuthApiServiceClass {
  ssoGetToken(idToken: string): Promise<string> {
    return authAxios
      .post('/auth/sso/callback', {
        idToken,
      })
      .then((response) => response.data);
  }

  fetchMe(): Promise<User> {
    return authAxios
      .get('/auth/me', {
        params: {
          excludeSegments: true,
        },
      })
      .then((response) => response.data);
  }

  signOut(token: string): Promise<void> {
    return authAxios
      .post('/auth/sign-out', undefined, {
        headers: { Authorization: token },
        timeout: 5000,
        adapter: 'fetch',
        fetchOptions: { keepalive: true },
      })
      .then(() => undefined);
  }
}

export const AuthApiService = new AuthApiServiceClass();
