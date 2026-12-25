import { describe, expect, it } from 'vitest';
import membersEditProfile from './members-edit-profile';

const log = {
  entityId: 'member-1',
  oldState: {
    displayName: 'Ada <i>One</i>',
    headline: 'Lead <b>dev</b>',
    attributes: {},
  },
  newState: {
    displayName: 'Ada <i>Two</i>',
    headline: null,
    attributes: { 'team<u>': { custom: { label: '<b>core</b>' } } },
  },
  diff: { displayName: 'Ada <i>Two</i>', headline: null },
} as unknown as Parameters<typeof membersEditProfile.description>[0];

describe('membersEditProfile', () => {
  it('shows attribute names and values as literal text and keeps its own markup', () => {
    expect(membersEditProfile.changes?.(log)).toEqual({
      removals: ['<span>Headline: </span> Lead &lt;b&gt;dev&lt;/b&gt;'],
      additions: [
        '<span>Team&lt;u&gt; Custom: </span>{&quot;label&quot;:&quot;&lt;b&gt;core&lt;/b&gt;&quot;}',
      ],
      changes: [
        '<span>Display Name: </span><s>Ada &lt;i&gt;One&lt;/i&gt;</s> Ada &lt;i&gt;Two&lt;/i&gt;',
      ],
    });
  });
});
