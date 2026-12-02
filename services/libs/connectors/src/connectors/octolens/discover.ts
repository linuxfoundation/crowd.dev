import { DEFAULT_OCTOLENS_WORKSPACE } from '@crowd/data-access-layer/src/octolens'

import { assertCredentialKind } from '../../types'
import type { Channel, Credential } from '../../types'

// One global channel (the LF workspace), owned with the single mentionPoll unit by the segment-less
// anchor, since the 500 req/hr budget is shared org-wide; subproject integrations own none.
export const OCTOLENS_GLOBAL_CHANNEL_ID = DEFAULT_OCTOLENS_WORKSPACE

export async function discoverOctolens(credential: Credential): Promise<Channel[]> {
  assertCredentialKind(credential, 'octolens-token')

  return [{ channelId: OCTOLENS_GLOBAL_CHANNEL_ID, channelName: OCTOLENS_GLOBAL_CHANNEL_ID }]
}
