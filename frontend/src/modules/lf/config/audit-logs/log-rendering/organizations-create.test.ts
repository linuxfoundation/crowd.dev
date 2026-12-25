import { describe, expect, it } from 'vitest';
import type { AuditLog } from '@/modules/lf/segments/types/AuditLog';
import organizationsCreate from './organizations-create';

const log = {
  entityId: 'org-1',
  newState: { displayName: 'Acme <i>Labs</i>' },
} as AuditLog<unknown, { displayName?: string }>;

describe('organizationsCreate', () => {
  it('shows the display name as literal text and keeps its own markup', () => {
    expect(organizationsCreate.description(log)).toBe('Acme &lt;i&gt;Labs&lt;/i&gt;<br>ID: org-1');
    expect(organizationsCreate.properties?.(log)).toEqual([
      { label: 'Company', value: 'Acme &lt;i&gt;Labs&lt;/i&gt;<br><span>ID: org-1</span>' },
    ]);
  });
});
