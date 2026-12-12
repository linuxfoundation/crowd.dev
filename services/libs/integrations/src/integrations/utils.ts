import { AxiosRequestConfig } from 'axios'

import { IMemberAttribute } from '@crowd/types'

export const pickAttributes = (
  names: string[],
  attributes: IMemberAttribute[],
): IMemberAttribute[] => {
  return attributes.filter((attribute) => names.includes(attribute.name))
}

export const roundToNearestMinute = (eventTS: string): string => {
  const roundToMS: number = 1000 * 60 * 1
  const eventTSDate: Date = new Date(eventTS)

  return new Date(Math.round(eventTSDate.getTime() / roundToMS) * roundToMS).toISOString()
}

const CREDENTIAL_KEY =
  /^(token|access_?token|refresh_?token|oauth2_access_token|client_?secret|secret_?key|password|authorization)$/i

const REDACTED = '[redacted]'

const MAX_REDACT_DEPTH = 5
const TRUNCATED = '[truncated]'

const isPlainObject = (value: unknown): value is Record<string, unknown> => {
  if (!value || typeof value !== 'object') {
    return false
  }
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

const redactValue = (value: unknown, depth: number): unknown => {
  if (depth > MAX_REDACT_DEPTH && value !== null && typeof value === 'object') {
    return TRUNCATED
  }
  if (Array.isArray(value)) {
    return value.map((item) => redactValue(item, depth + 1))
  }
  if (!isPlainObject(value)) {
    return value
  }

  return Object.fromEntries(
    Object.entries(value).map(([key, field]) => [
      key,
      CREDENTIAL_KEY.test(key) ? REDACTED : redactValue(field, depth + 1),
    ]),
  )
}

export const redactCredentials = <T>(value: T): T => redactValue(value, 0) as T

const isCredentialQueryKey = (encodedKey: string): boolean => {
  try {
    return CREDENTIAL_KEY.test(decodeURIComponent(encodedKey))
  } catch {
    return CREDENTIAL_KEY.test(encodedKey)
  }
}

const redactQueryString = (query: string): string[] =>
  query
    .split('&')
    .filter((pair) => pair.length > 0)
    .map((pair) => {
      const key = pair.split('=')[0]
      return isCredentialQueryKey(key) ? `${key}=${encodeURIComponent(REDACTED)}` : pair
    })

export const getLoggableUrl = (config?: AxiosRequestConfig): string | undefined => {
  const url = config?.url

  if (!config?.params && !url?.includes('?')) {
    return url
  }

  const fullUrl = url ?? ''
  const queryStart = fullUrl.indexOf('?')
  const base = queryStart === -1 ? fullUrl : fullUrl.slice(0, queryStart)
  const queryParams = queryStart === -1 ? [] : redactQueryString(fullUrl.slice(queryStart + 1))

  for (const [key, value] of Object.entries(config?.params ?? {})) {
    const shown = CREDENTIAL_KEY.test(key) ? REDACTED : String(value)
    queryParams.push(`${key}=${encodeURIComponent(shown)}`)
  }

  return `${base}?${queryParams.join('&')}`
}
