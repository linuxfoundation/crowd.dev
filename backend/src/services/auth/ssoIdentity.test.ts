import { describe, expect, it } from 'vitest'

import { canLinkSsoIdentity } from './ssoIdentity'

const LINKED_USER = { provider: 'auth0', providerId: 'auth0|111' }

describe('canLinkSsoIdentity', () => {
  it('allows a user already linked to the same provider id', () => {
    expect(
      canLinkSsoIdentity(LINKED_USER, {
        provider: 'auth0',
        providerId: 'auth0|111',
        emailVerified: false,
      }),
    ).toBe(true)
  })

  it('allows linking a user found by email when the provider verified that email', () => {
    expect(
      canLinkSsoIdentity(LINKED_USER, {
        provider: 'auth0',
        providerId: 'auth0|222',
        emailVerified: true,
      }),
    ).toBe(true)
  })

  it.each([false, undefined, 'true'])(
    'refuses to link a user found by email when email_verified is %j',
    (emailVerified) => {
      expect(
        canLinkSsoIdentity(LINKED_USER, {
          provider: 'auth0',
          providerId: 'auth0|222',
          emailVerified,
        }),
      ).toBe(false)
    },
  )

  it('refuses to link a user without a provider when the email is not verified', () => {
    expect(
      canLinkSsoIdentity(
        { provider: null, providerId: null },
        { provider: 'auth0', providerId: 'auth0|222', emailVerified: false },
      ),
    ).toBe(false)
  })
})
