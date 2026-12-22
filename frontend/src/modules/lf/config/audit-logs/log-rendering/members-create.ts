import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import escapeHtml from 'lodash/escape';

const membersCreate: LogRenderingConfig<unknown, { displayName?: string }> = {
  label: 'Profile created',
  changes: () => null,
  description: (log) => {
    const member = escapeHtml(log.newState?.displayName);

    if (member) {
      return `${member}<br>ID: ${escapeHtml(log.entityId)}`;
    }

    return '';
  },
  properties: (log) => {
    const member = escapeHtml(log.newState?.displayName);

    if (member) {
      return [
        {
          label: 'Profile',
          value: `${member}<br><span>ID: ${escapeHtml(log.entityId)}</span>`,
        },
      ];
    }

    return [];
  },
};

export default membersCreate;
