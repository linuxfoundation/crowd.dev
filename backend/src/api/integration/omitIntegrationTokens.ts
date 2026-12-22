import { omit } from 'lodash'

const omitTokens = (integration: Record<string, unknown>) =>
  omit(integration, ['token', 'refreshToken'])

export const omitIntegrationTokens = (payload: Record<string, unknown>) =>
  Array.isArray(payload?.rows)
    ? { ...payload, rows: payload.rows.map(omitTokens) }
    : omitTokens(payload)
