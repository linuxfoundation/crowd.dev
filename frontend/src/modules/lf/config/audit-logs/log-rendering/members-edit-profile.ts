import type { LogRenderingConfig } from '@/modules/lf/config/audit-logs/log-rendering/index';
import escapeHtml from 'lodash/escape';

function camelCaseToName(camelCase: string) {
  return camelCase.replace(/([A-Z])/g, ' $1').replace(/^./, (str) => str.toUpperCase());
}

function flattenObject(
  obj: Record<string, Record<string, unknown>> | undefined,
): Record<string, unknown> {
  if (!obj) {
    return {};
  }
  const flattenedObj: Record<string, unknown> = {};
  Object.keys(obj).forEach((key) => {
    Object.keys(obj[key]).forEach((nestedKey) => {
      const capitalizedNestedKey = nestedKey.charAt(0).toUpperCase() + nestedKey.slice(1);
      flattenedObj[`${key}${capitalizedNestedKey}`] = obj[key][nestedKey];
    });
  });
  return flattenedObj;
}

interface MemberProfileState {
  attributes?: Record<string, Record<string, unknown>>;
  [key: string]: unknown;
}

const membersEditProfile: LogRenderingConfig<MemberProfileState> = {
  label: 'Profile updated',
  changes: (log) => {
    const additions: string[] = [];
    const removals: string[] = [];
    const changes: string[] = [];

    const oldState: Record<string, unknown> = {
      ...log.oldState,
      ...flattenObject(log.oldState.attributes),
    };
    const newState: Record<string, unknown> = {
      ...log.newState,
      ...flattenObject(log.newState.attributes),
    };
    const diff = {
      // diff is the deep-object-diff of the two states, always an object.
      ...(log.diff as Record<string, unknown>),
      ...{ ...flattenObject(log.oldState.attributes), ...flattenObject(log.newState.attributes) },
    };
    delete oldState.attributes;
    delete newState.attributes;

    Object.keys(diff).forEach((key) => {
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
      label: 'Profile',
      value: `<span>ID: ${escapeHtml(log.entityId)}</span>`,
    },
  ],
};

export default membersEditProfile;
