import { beforeEach, describe, expect, it, vi } from 'vitest'

import { ILLMConsumableMember } from '@crowd/types'

import { getLLMMergeDecision } from './common'

const mocks = vi.hoisted(() => ({
  send: vi.fn(),
  warn: vi.fn(),
}))

vi.mock('@aws-sdk/client-bedrock-runtime', () => ({
  BedrockRuntimeClient: vi.fn(function () {
    return { send: mocks.send }
  }),
  InvokeModelCommand: vi.fn(),
}))

vi.mock('@crowd/common', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/common')>()),
  IS_LLM_ENABLED: true,
}))

vi.mock('@crowd/common_services', () => ({ CommonMemberService: vi.fn() }))

vi.mock('@crowd/data-access-layer', () => ({
  insertLlmSuggestionVerdict: vi.fn(),
  pgpQx: vi.fn(),
}))

vi.mock('@crowd/data-access-layer/src/old/apps/merge_suggestions_worker/tenant.repo', () => ({
  default: vi.fn(),
}))

vi.mock('../main', () => ({ svc: { log: { warn: mocks.warn } } }))

const respondWith = (body: Record<string, unknown>) => {
  mocks.send.mockResolvedValue({
    body: { transformToString: () => JSON.stringify(body) },
  })
}

const members = [{ displayName: 'Ana' }, { displayName: 'Ana B' }] as ILLMConsumableMember[]

const callDecision = () => getLLMMergeDecision(members, 'model', 'prompt', 'us-east-1', {})

const usage = { input_tokens: 10, output_tokens: 5 }

describe('getLLMMergeDecision', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('returns null when the model refuses, so the pair is skipped instead of retried', async () => {
    respondWith({
      stop_reason: 'refusal',
      content: [{ type: 'tool_use', id: 't1', name: 'submit_merge_decision', input: {} }],
      usage,
    })

    await expect(callDecision()).resolves.toBeNull()
  })

  it('still throws a retryable error when the decision is invalid for another reason', async () => {
    respondWith({ stop_reason: 'end_turn', content: [{ type: 'text', text: 'same' }], usage })

    await expect(callDecision()).rejects.toMatchObject({
      type: 'InvalidLLMMergeDecision',
      nonRetryable: false,
    })
  })

  it('returns the decision from the tool call', async () => {
    respondWith({
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: 't1',
          name: 'submit_merge_decision',
          input: { reason: 'Same GitHub login.', decision: true },
        },
      ],
      usage,
    })

    await expect(callDecision()).resolves.toMatchObject({
      response: { reason: 'Same GitHub login.', decision: true },
      inputTokenCount: 10,
      outputTokenCount: 5,
    })
  })
})
