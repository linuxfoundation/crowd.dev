import { LlmModelType, LlmQueryType } from './enums'

export interface ILlmHistoryEntry extends ILlmResponse {
  type: LlmQueryType
  entityId?: string
  metadata?: Record<string, unknown>
}

export interface ILlmResponse {
  model: LlmModelType
  prompt: string
  answer: string
  inputTokenCount: number
  outputTokenCount: number
  responseTimeSeconds: number
}

export interface ILlmResult<T> extends ILlmResponse {
  result: T
}

export interface ILlmSettings {
  modelId: LlmModelType
  arguments: unknown
}

export interface ILlmPricing {
  costPer1000InputTokens: number
  costPer1000OutputTokens: number
}

export const LLM_MODEL_REGION_MAP: Record<LlmModelType, string> = {
  [LlmModelType.CLAUDE_3_OPUS]: 'us-west-2',
  [LlmModelType.CLAUDE_3_5_SONNET]: 'us-east-1',
  [LlmModelType.CLAUDE_3_5_SONNET_V2]: 'us-west-2',
  [LlmModelType.CLAUDE_SONNET_4]: 'us-east-1',
  [LlmModelType.CLAUDE_SONNET_5]: 'us-east-1',
  [LlmModelType.CLAUDE_SONNET_5_5]: 'us-east-1',
  [LlmModelType.CLAUDE_HAIKU_4_5]: 'us-east-1',
}

// to estimate costs - these numbers can change
export const LLM_MODEL_PRICING_MAP: Record<LlmModelType, ILlmPricing> = {
  [LlmModelType.CLAUDE_3_OPUS]: {
    costPer1000InputTokens: 0.015,
    costPer1000OutputTokens: 0.075,
  },
  [LlmModelType.CLAUDE_3_5_SONNET]: {
    costPer1000InputTokens: 0.003,
    costPer1000OutputTokens: 0.015,
  },
  [LlmModelType.CLAUDE_3_5_SONNET_V2]: {
    costPer1000InputTokens: 0.003,
    costPer1000OutputTokens: 0.015,
  },
  [LlmModelType.CLAUDE_SONNET_4]: {
    costPer1000InputTokens: 0.003,
    costPer1000OutputTokens: 0.015,
  },
  [LlmModelType.CLAUDE_SONNET_5]: {
    costPer1000InputTokens: 0.002,
    costPer1000OutputTokens: 0.01,
  },
  [LlmModelType.CLAUDE_SONNET_5_5]: {
    costPer1000InputTokens: 0.002,
    costPer1000OutputTokens: 0.01,
  },
  [LlmModelType.CLAUDE_HAIKU_4_5]: {
    costPer1000InputTokens: 0.001,
    costPer1000OutputTokens: 0.005,
  },
}

export function estimateLlmCostUsd(
  modelId: string,
  inputTokens: number,
  outputTokens: number,
): number | null {
  if (!Object.prototype.hasOwnProperty.call(LLM_MODEL_PRICING_MAP, modelId)) {
    return null
  }
  const pricing = LLM_MODEL_PRICING_MAP[modelId as LlmModelType]

  return (
    (inputTokens / 1000) * pricing.costPer1000InputTokens +
    (outputTokens / 1000) * pricing.costPer1000OutputTokens
  )
}

export const LLM_SETTINGS: Record<LlmQueryType, ILlmSettings> = {
  [LlmQueryType.MEMBER_ENRICHMENT]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 65536,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.MEMBER_ENRICHMENT_FIND_RELATED_LINKEDIN_PROFILES]: {
    modelId: LlmModelType.CLAUDE_HAIKU_4_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      temperature: 0,
    },
  },
  [LlmQueryType.MEMBER_ENRICHMENT_SQUASH_MULTIPLE_VALUE_ATTRIBUTES]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 8000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.MEMBER_ENRICHMENT_SQUASH_WORK_EXPERIENCES_FROM_MULTIPLE_SOURCES]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 10000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.MATCH_MAIN_GITHUB_ORGANIZATION_AND_DESCRIPTION]: {
    modelId: LlmModelType.CLAUDE_HAIKU_4_5,
    arguments: {
      max_tokens: 5000,
      anthropic_version: 'bedrock-2023-05-31',
      temperature: 0,
    },
  },
  [LlmQueryType.REPO_CATEGORIES]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.REPO_COLLECTIONS]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.MEMBER_BOT_VALIDATION]: {
    modelId: LlmModelType.CLAUDE_HAIKU_4_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      temperature: 0,
    },
  },
  [LlmQueryType.SELECT_MOST_RELEVANT_DOMAIN]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.FAKE_ORGANIZATION_ANALYSIS]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.ORGANIZATION_PROJECT_MATCH_ANALYSIS]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.PROJECT_EVALUATION]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.ONBOARDING_REQUEST_PARSING]: {
    modelId: LlmModelType.CLAUDE_HAIKU_4_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      temperature: 0,
    },
  },
  [LlmQueryType.LOCATION_COUNTRY]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 8000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
  [LlmQueryType.ORGANIZATION_CLASSIFICATION]: {
    modelId: LlmModelType.CLAUDE_SONNET_5_5,
    arguments: {
      max_tokens: 2000,
      anthropic_version: 'bedrock-2023-05-31',
      thinking: { type: 'between_tools' },
    },
  },
}

export interface LlmIdentity {
  t: string // type
  v: string // value
  p: string // platform
  ve: boolean // verification status
}

export interface LlmOrganizationConnection {
  orgId: string
  t: string // title
  ds: string // dateStart
  de: string // dateEnd
  s: string // source
}

export interface LlmNewOrganization {
  n: string // name
  i: LlmIdentity[] // identities
  conn: {
    t: string // title
    ds: string // dateStart
    de: string // dateEnd
    s: string // source
  }
}

export interface LlmAttributeValue {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  default?: any
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [source: string]: any
}

export interface LlmMemberEnrichmentResult {
  confidence: number
  changes: {
    displayName: string
    identities: {
      update: LlmIdentity[]
      new: LlmIdentity[]
    }
    attributes: {
      update: {
        [attributeName: string]: LlmAttributeValue
      }
      new: {
        [attributeName: string]: LlmAttributeValue
      }
    }
    organizations: {
      newConns: LlmOrganizationConnection[]
      newOrgs: LlmNewOrganization[]
    }
  }
}
