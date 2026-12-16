import { LlmModelType } from '@crowd/types'

import { MAX_JOB_TIMEOUT_SEC, MAX_VERIFY_TIMEOUT_SEC } from './scarf-lfx/retryPolicy'

function requireEnv(name: string): string {
  const val = process.env[name]
  if (!val) throw new Error(`Missing required environment variable: ${name}`)
  return val
}

function requireEnvInt(name: string): number {
  return parseInt(requireEnv(name), 10)
}

export function getPackagesTinybirdToken(): string {
  return requireEnv('CROWD_PACKAGES_TB_TOKEN')
}

// Needs DATASOURCES:CREATE: the Scarf LFX import replaces and deletes days of its datasources.
export function getScarfTinybirdToken(): string {
  return requireEnv('CROWD_SCARF_TB_TOKEN')
}

export function getPackagesDbConfig() {
  return {
    host: requireEnv('CROWD_PACKAGES_DB_WRITE_HOST'),
    port: requireEnvInt('CROWD_PACKAGES_DB_PORT'),
    database: requireEnv('CROWD_PACKAGES_DB_DATABASE'),
    user: requireEnv('CROWD_PACKAGES_DB_USERNAME'),
    password: requireEnv('CROWD_PACKAGES_DB_PASSWORD'),
  }
}

export function getCdpDbConfig() {
  return {
    host: requireEnv('CROWD_DB_READ_HOST'),
    port: requireEnvInt('CROWD_DB_PORT'),
    database: requireEnv('CROWD_DB_DATABASE'),
    user: requireEnv('CROWD_DB_USERNAME'),
    password: requireEnv('CROWD_DB_PASSWORD'),
  }
}

export function getGithubAppConfig() {
  const rawPrivateKey = requireEnv('CROWD_GITHUB_PRIVATE_KEY')
  const privateKeyPem = Buffer.from(rawPrivateKey, 'base64').toString('ascii')

  const rawIds = process.env.ENRICHER_GITHUB_INSTALLATION_IDS ?? ''
  const installationIdOverrides = rawIds
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => parseInt(s, 10))
    .filter((n) => !isNaN(n))

  return {
    appId: requireEnv('CROWD_GITHUB_APP_ID'),
    privateKeyPem,
    installationIdOverrides,
  }
}

export function getEnricherConfig() {
  return {
    updateIntervalHours: requireEnvInt('ENRICHER_REPO_UPDATE_INTERVAL_HOURS'),
    idleSleepSec: requireEnvInt('ENRICHER_IDLE_SLEEP_SEC'),
    concurrency: parseInt(process.env.ENRICHER_CONCURRENCY ?? '150', 10),
    fetchTimeoutMs: parseInt(process.env.ENRICHER_FETCH_TIMEOUT_MS ?? '10000', 10),
  }
}

export function getSecurityContactsConfig() {
  return {
    // Sent on all registry calls; crates.io rejects requests without an identifying UA.
    userAgent: requireEnv('SECURITY_CONTACTS_USER_AGENT'),
  }
}

export function getMavenConfig() {
  return {
    batchSize: requireEnvInt('MAVEN_FETCHER_BATCH_SIZE'),
    concurrency: requireEnvInt('MAVEN_FETCHER_CONCURRENCY'),
    nonCriticalBatchSize: requireEnvInt('MAVEN_FETCHER_NON_CRITICAL_BATCH_SIZE'),
    nonCriticalConcurrency: requireEnvInt('MAVEN_FETCHER_NON_CRITICAL_CONCURRENCY'),
    refreshDays: requireEnvInt('MAVEN_FETCHER_REFRESH_DAYS'),
    groupDelayMs: requireEnvInt('MAVEN_FETCHER_GROUP_DELAY_MS'),
  }
}

export function getCargoConfig() {
  return {
    dumpUrl: process.env.CARGO_DUMP_URL ?? 'https://static.crates.io/db-dump.tar.gz',
  }
}

export function getGoConfig() {
  return {
    fetchTimeoutMs: parseInt(process.env.GO_FETCH_TIMEOUT_MS ?? '15000', 10),
    proxyConcurrency: Math.max(1, parseInt(process.env.GO_PROXY_CONCURRENCY ?? '10', 10)),
  }
}

export function getNuGetConfig() {
  return {
    batchSize: parseInt(process.env.NUGET_FETCHER_BATCH_SIZE ?? '1000', 10),
    concurrency: parseInt(process.env.NUGET_FETCHER_CONCURRENCY ?? '20', 10),
    groupDelayMs: parseInt(process.env.NUGET_FETCHER_GROUP_DELAY_MS ?? '0', 10),
    isCritical: (process.env.NUGET_FETCHER_IS_CRITICAL ?? 'false') === 'true',
  }
}

export function getRubyGemsConfig() {
  return {
    batchSize: parseInt(process.env.RUBYGEMS_FETCHER_BATCH_SIZE ?? '15000', 10),
    concurrency: parseInt(process.env.RUBYGEMS_FETCHER_CONCURRENCY ?? '8', 10),
  }
}

export function getRubyGemsCriticalConfig() {
  return {
    batchSize: parseInt(process.env.RUBYGEMS_CRITICAL_FETCHER_BATCH_SIZE ?? '5000', 10),
    concurrency: parseInt(process.env.RUBYGEMS_CRITICAL_FETCHER_CONCURRENCY ?? '4', 10),
  }
}

export function getDockerhubConfig() {
  return {
    hubBaseUrl: requireEnv('DOCKERHUB_API_BASE_URL'),
    batchSize: requireEnvInt('DOCKERHUB_BATCH_SIZE'),
    refreshIntervalHours: requireEnvInt('DOCKERHUB_REFRESH_INTERVAL_HOURS'),
    discoveryIntervalDays: requireEnvInt('DOCKERHUB_DISCOVERY_INTERVAL_DAYS'),
    idleSleepSec: requireEnvInt('DOCKERHUB_IDLE_SLEEP_SEC'),
  }
}

export function getReportingProtocolConfig() {
  return {
    parseBatchSize: parseInt(process.env.REPORTING_PROTOCOL_PARSE_BATCH_SIZE ?? '200', 10),
    assembleBatchSize: parseInt(process.env.REPORTING_PROTOCOL_ASSEMBLE_BATCH_SIZE ?? '2000', 10),
    concurrency: parseInt(process.env.REPORTING_PROTOCOL_CONCURRENCY ?? '10', 10),
    fetchTimeoutMs: parseInt(process.env.REPORTING_PROTOCOL_FETCH_TIMEOUT_MS ?? '15000', 10),
    llmModelId: process.env.REPORTING_PROTOCOL_LLM_MODEL_ID ?? LlmModelType.CLAUDE_HAIKU_4_5,
    llmTimeoutMs: parseInt(process.env.REPORTING_PROTOCOL_LLM_TIMEOUT_MS ?? '60000', 10),
    llmConcurrency: parseInt(process.env.REPORTING_PROTOCOL_LLM_CONCURRENCY ?? '4', 10),
    llmAccessKeyId: process.env.CROWD_AWS_BEDROCK_ACCESS_KEY_ID,
    llmSecretAccessKey: process.env.CROWD_AWS_BEDROCK_SECRET_ACCESS_KEY,
  }
}

export interface BedrockCredentials {
  accessKeyId: string
  secretAccessKey: string
}

export function getBedrockCredentials(): BedrockCredentials | null {
  const accessKeyId = process.env.CROWD_AWS_BEDROCK_ACCESS_KEY_ID
  const secretAccessKey = process.env.CROWD_AWS_BEDROCK_SECRET_ACCESS_KEY
  if (!accessKeyId || !secretAccessKey) {
    return null
  }
  return { accessKeyId, secretAccessKey }
}

export function getScorecardConfig() {
  return {
    apiBaseUrl: process.env.SCORECARD_API_BASE_URL ?? 'https://api.securityscorecards.dev',
    concurrency: Math.max(1, parseInt(process.env.SCORECARD_API_CONCURRENCY ?? '20', 10)),
    fetchTimeoutMs: parseInt(process.env.SCORECARD_API_FETCH_TIMEOUT_MS ?? '15000', 10),
  }
}

export function getScarfLfxImportConfig() {
  const config = {
    s3: {
      uri: requireEnv('CROWD_SCARF_S3_URI'),
      region: requireEnv('CROWD_SCARF_S3_REGION'),
      endpoint: process.env.CROWD_SCARF_S3_ENDPOINT || undefined,
      accessKeyId: requireEnv('CROWD_SCARF_S3_ACCESS_KEY_ID'),
      secretAccessKey: requireEnv('CROWD_SCARF_S3_SECRET_ACCESS_KEY'),
      presignTtlSec: requireEnvInt('SCARF_LFX_PRESIGN_TTL_SEC'),
    },
    jobTimeoutSec: requireEnvInt('SCARF_LFX_JOB_TIMEOUT_SEC'),
    verifyTimeoutSec: requireEnvInt('SCARF_LFX_VERIFY_TIMEOUT_SEC'),
  }
  for (const [name, value] of [
    ['SCARF_LFX_PRESIGN_TTL_SEC', config.s3.presignTtlSec],
    ['SCARF_LFX_JOB_TIMEOUT_SEC', config.jobTimeoutSec],
    ['SCARF_LFX_VERIFY_TIMEOUT_SEC', config.verifyTimeoutSec],
  ] as const) {
    if (!Number.isSafeInteger(value) || value <= 0) {
      throw new Error(`${name} must be a positive number of seconds`)
    }
  }
  if (config.jobTimeoutSec > MAX_JOB_TIMEOUT_SEC) {
    throw new Error(
      `SCARF_LFX_JOB_TIMEOUT_SEC must be at most ${MAX_JOB_TIMEOUT_SEC} ` +
        'so the import activity does not time out first',
    )
  }
  if (config.verifyTimeoutSec > MAX_VERIFY_TIMEOUT_SEC) {
    throw new Error(
      `SCARF_LFX_VERIFY_TIMEOUT_SEC must be at most ${MAX_VERIFY_TIMEOUT_SEC} ` +
        'so the finish activity does not time out first',
    )
  }
  if (config.s3.presignTtlSec <= config.jobTimeoutSec) {
    throw new Error('SCARF_LFX_PRESIGN_TTL_SEC must be longer than SCARF_LFX_JOB_TIMEOUT_SEC')
  }
  return config
}
