import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import escapeHtml from 'lodash/escape';

const organizationsCreate: LogRenderingConfig<unknown, { displayName?: string }> = {
  label: 'Company created',
  changes: () => null,
  description: (log) => {
    const organization = escapeHtml(log.newState?.displayName);
    if (organization) {
      return `${organization}<br>ID: ${escapeHtml(log.entityId)}`;
    }
    return '';
  },
  properties: (log) => {
    const organization = escapeHtml(log.newState?.displayName);
    if (organization) {
      return [
        {
          label: 'Company',
          value: `${organization}<br><span>ID: ${escapeHtml(log.entityId)}</span>`,
        },
      ];
    }
    return [];
  },
};

export default organizationsCreate;
