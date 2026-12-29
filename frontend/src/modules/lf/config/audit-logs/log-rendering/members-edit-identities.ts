import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import { lfIdentities } from '@/config/identities';
import escapeHtml from 'lodash/escape';

// shortcut: backend now stores identity row arrays, not this map. revisit: when this renderer is fixed.
type MemberIdentitiesState = Record<string, string[]>;

const membersEditIdentities: LogRenderingConfig<MemberIdentitiesState> = {
  label: 'Profile identities updated',
  changes: (log) => {
    const removals: string[] = [];
    const additions: string[] = [];
    const changes: string[] = [];

    Object.keys(log.oldState).forEach((platform) => {
      log.oldState[platform].forEach((identity) => {
        if (
          !log.newState[platform] ||
          log.newState[platform].length === 0 ||
          !log.newState[platform].includes(identity)
        ) {
          removals.push(
            `${escapeHtml(lfIdentities[platform]?.name || platform)} username: ${escapeHtml(identity)}`,
          );
        }
      });
    });

    // Check for additions in newState
    Object.keys(log.newState).forEach((platform) => {
      log.newState[platform].forEach((identity) => {
        if (!log.oldState[platform] || !log.oldState[platform].includes(identity)) {
          additions.push(
            `${escapeHtml(lfIdentities[platform]?.name || platform)} username: ${escapeHtml(identity)}`,
          );
        }
      });
    });

    return { removals, additions, changes };
  },
  description: (log) => `ID: ${escapeHtml(log.entityId)}`,
  properties: (log) => [
    {
      label: 'Profile',
      value: `<span>ID: ${escapeHtml(log.entityId)}</span>`,
    },
  ],
};

export default membersEditIdentities;
