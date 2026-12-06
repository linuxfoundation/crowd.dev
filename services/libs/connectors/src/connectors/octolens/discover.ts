import { DEFAULT_OCTOLENS_WORKSPACE } from '@crowd/data-access-layer/src/octolens'

import { listOctolensWorkspaces } from '../../credentials'
import { assertCredentialKind } from '../../types'
import type { Channel, Credential } from '../../types'

// The Linux Foundation workspace's channel, which predates multiple workspaces: the LF key is
// configured under it, so its sync unit keeps its watermark. Also the mappings' default workspace.
export const OCTOLENS_GLOBAL_CHANNEL_ID = DEFAULT_OCTOLENS_WORKSPACE

// One channel per configured Octolens workspace (an API key reads one workspace), each owning
// one mentionPoll unit on the single segment-less anchor; subproject integrations own none.
export async function discoverOctolens(credential: Credential): Promise<Channel[]> {
  assertCredentialKind(credential, 'octolens-token')

  return listOctolensWorkspaces().map((workspace) => ({
    channelId: workspace,
    channelName: workspace,
  }))
}
