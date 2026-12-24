import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import escapeHtml from 'lodash/escape';

function camelCaseToName(camelCase: string) {
  return camelCase.replace(/([A-Z])/g, ' $1').replace(/^./, (str) => str.toUpperCase());
}

const organizationsEditProfile: LogRenderingConfig<Record<string, unknown>> = {
  label: 'Company profile updated',
  changes: ({ oldState, newState, diff }) => {
    const additions: string[] = [];
    const removals: string[] = [];
    const changes: string[] = [];

    // diff is the deep-object-diff of the two states, always an object.
    Object.keys(diff as Record<string, unknown>).forEach((key) => {
      const keyName = escapeHtml(camelCaseToName(key));
      if (!!oldState[key] && !newState[key] && newState[key] !== undefined) {
        const display = escapeHtml(
          typeof oldState[key] === 'object' ? JSON.stringify(oldState[key]) : `${oldState[key]}`,
        );
        removals.push(`<span>${keyName}: </span> ${display}`);
      } else if (!oldState[key] && !!newState[key]) {
        const display = escapeHtml(
          typeof newState[key] === 'object' ? JSON.stringify(newState[key]) : `${newState[key]}`,
        );
        additions.push(`<span>${keyName}: </span>${display}`);
      } else if (oldState[key] !== newState[key] && newState[key] !== undefined) {
        const displayOld = escapeHtml(
          typeof oldState[key] === 'object' ? JSON.stringify(oldState[key]) : `${oldState[key]}`,
        );
        const displayNew = escapeHtml(
          typeof newState[key] === 'object' ? JSON.stringify(newState[key]) : `${newState[key]}`,
        );
        changes.push(`<span>${keyName}: </span><s>${displayOld}</s> ${displayNew}`);
      }
    });

    return {
      additions,
      removals,
      changes,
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

export default organizationsEditProfile;
