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

export const redactCredentials = <T>(value: T): T => {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    return value
  }

  return Object.fromEntries(
    Object.entries(value).map(([key, field]) => [key, CREDENTIAL_KEY.test(key) ? REDACTED : field]),
  ) as T
}

export const getLoggableUrl = (config?: AxiosRequestConfig): string | undefined => {
  if (!config?.params) {
    return config?.url
  }

  const queryParams = Object.entries(config.params).map(([key, value]) => {
    const shown = CREDENTIAL_KEY.test(key) ? REDACTED : String(value)
    return `${key}=${encodeURIComponent(shown)}`
  })

  return `${config.url}?${queryParams.join('&')}`
}
