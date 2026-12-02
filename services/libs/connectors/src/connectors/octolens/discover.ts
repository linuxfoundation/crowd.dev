import { listOctolensWorkspaces } from '../../credentials'
import { assertCredentialKind } from '../../types'
import type { Channel, Credential } from '../../types'

// The Linux Foundation workspace's channel. It predates multiple workspaces, so its name stays
// as is: the LF key is configured under it and its sync unit keeps its watermark.
export const OCTOLENS_GLOBAL_CHANNEL_ID = 'octolens-global'

// One channel per configured Octolens workspace (an API key reads one workspace), each owning
// one mentionPoll unit on the single segment-less anchor; subproject integrations own none.
export async function discoverOctolens(credential: Credential): Promise<Channel[]> {
  assertCredentialKind(credential, 'octolens-token')

  return listOctolensWorkspaces().map((workspace) => ({
    channelId: workspace,
    channelName: workspace,
  }))
}
