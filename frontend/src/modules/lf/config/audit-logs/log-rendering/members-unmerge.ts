import type {
  LogRenderingConfig,
  MergeLogState,
} from '@/modules/lf/config/audit-logs/log-rendering/index';
import escapeHtml from 'lodash/escape';

const membersMerge: LogRenderingConfig<MergeLogState> = {
  label: 'Profiles unmerged',
  changes: (log) => {
    const primary = log.oldState?.primary;
    const secondary = log.newState?.secondary;
    const merged = log.newState?.primary;
    return {
      removals: merged
        ? [
          `${escapeHtml(primary?.displayName)}<span> ・ ID: ${escapeHtml(primary?.id)}</span>`,
          `${escapeHtml(secondary?.displayName)}<span> ・ ID: ${escapeHtml(secondary?.id)}</span>`,
        ]
        : [],
      additions: merged
        ? [
          `${escapeHtml(merged?.displayName || primary?.displayName)}<span> ・ ID: ${escapeHtml(merged?.id || primary?.id)}</span>`,
        ]
        : [],
      changes: [],
    };
  },
  description: (log) => {
    const member = escapeHtml(
      log.newState?.primary?.displayName || log.oldState?.primary?.displayName,
    );

    if (member) {
      return `${member}<br>ID: ${escapeHtml(log.entityId)}`;
    }

    return '';
  },
  properties: (log) => {
    const member = escapeHtml(
      log.newState?.primary?.displayName || log.oldState?.primary?.displayName,
    );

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

export default membersMerge;
