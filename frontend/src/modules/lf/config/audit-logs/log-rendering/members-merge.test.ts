import { describe, expect, it } from 'vitest';
import type { AuditLog } from '@/modules/lf/segments/types/AuditLog';
import type { MergeLogState } from './index';
import membersMerge from './members-merge';

const log = {
  entityId: 'member-1',
  oldState: {
    primary: { id: 'member-1', displayName: 'Ada <i>One</i>' },
    secondary: { id: 'member-2', displayName: 'Ada <i>Two</i>' },
  },
  newState: { primary: { id: 'member-1', displayName: 'Ada <i>One</i>' } },
} as AuditLog<MergeLogState>;

describe('membersMerge', () => {
  it('shows display names as literal text and keeps its own markup', () => {
    expect(membersMerge.description(log)).toBe('Ada &lt;i&gt;One&lt;/i&gt;<br>ID: member-1');
    expect(membersMerge.properties?.(log)).toEqual([
      { label: 'Profile', value: 'Ada &lt;i&gt;One&lt;/i&gt;<br><span>ID: member-1</span>' },
    ]);
    expect(membersMerge.changes?.(log)).toEqual({
      removals: [
        'Ada &lt;i&gt;One&lt;/i&gt;<span> ・ ID: member-1</span>',
        'Ada &lt;i&gt;Two&lt;/i&gt;<span> ・ ID: member-2</span>',
      ],
      additions: ['Ada &lt;i&gt;One&lt;/i&gt;<span> ・ ID: member-1</span>'],
      changes: [],
    });
  });
});
