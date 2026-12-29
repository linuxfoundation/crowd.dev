import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import { lfIdentities } from '@/config/identities';
import escapeHtml from 'lodash/escape';

type OrganizationIdentitiesState = Record<
  string,
  { value: string; type: string; verified: boolean }[]
>;
type IdentityChange = { platform: string; name: OrganizationIdentitiesState[string][number] };

const organizationsEditIdentities: LogRenderingConfig<OrganizationIdentitiesState> = {
  label: 'Company identities updated',
  changes: ({ oldState, newState }) => {
    const additions: IdentityChange[] = [];
    const removals: IdentityChange[] = [];

    // Helper function to process states
    const keys = new Set([...Object.keys(oldState), ...Object.keys(newState)]);
    keys.forEach((key) => {
      const oldValues = new Set(oldState[key] || []);
      const newValues = new Set(newState[key] || []);

      newValues.forEach((value) => {
        if (!oldValues.has(value)) {
          additions.push({ platform: key, name: value });
        }
      });

      oldValues.forEach((value) => {
        if (!newValues.has(value)) {
          removals.push({ platform: key, name: value });
        }
      });
    });

    return {
      additions: (additions || []).map(
        (p) =>
          `${escapeHtml(lfIdentities[p.platform]?.name || p.platform)}: ${escapeHtml(`${p.name}`)}`,
      ),
      removals: (removals || []).map(
        (p) =>
          `${escapeHtml(lfIdentities[p.platform]?.name || p.platform)}: ${escapeHtml(`${p.name}`)}`,
      ),
      changes: [],
    };
  },
  description: (log) => `ID: ${escapeHtml(log.entityId)}`,
  properties: (log) => [
    {
      label: 'Company',
      value: `ID: ${escapeHtml(log.entityId)}</span>`,
    },
  ],
};

export default organizationsEditIdentities;
