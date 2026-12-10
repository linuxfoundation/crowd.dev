interface ILinkedIdentity {
  provider: string | null
  providerId: string | null
}

interface ISsoIdentity {
  provider: string
  providerId: string
  emailVerified: unknown
}

export function canLinkSsoIdentity(user: ILinkedIdentity, identity: ISsoIdentity): boolean {
  const alreadyLinked =
    user.provider === identity.provider && user.providerId === identity.providerId

  return alreadyLinked || identity.emailVerified === true
}
