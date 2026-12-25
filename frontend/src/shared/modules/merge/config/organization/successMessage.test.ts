// Copyright (c) 2026 The Linux Foundation and each contributor.
// SPDX-License-Identifier: MIT

import type { VNode } from 'vue';
import type { Member } from '@/modules/member/types/Member';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import memberSuccessMessage from '../member/successMessage';
import organizationSuccessMessage from './successMessage';

const mocks = vi.hoisted(() => ({ success: vi.fn(), closeAll: vi.fn() }));

vi.mock('@/shared/message/notification', () => ({ ToastStore: mocks }));

const primary = { id: 'primary-id', displayName: 'Acme <b>Labs</b>' };
const secondary = { id: 'secondary-id', displayName: '<i>Acme</i> Inc' };

describe('merge success toasts', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it.each([
    {
      entity: 'organization',
      showToast: () =>
        organizationSuccessMessage({
          primaryOrganization: primary,
          secondaryOrganization: secondary,
        }),
    },
    {
      entity: 'member',
      showToast: () =>
        memberSuccessMessage({
          primaryMember: primary as Member,
          secondaryMember: secondary as Member,
          selectedProjectGroupId: 1,
        }),
    },
  ])('renders $entity names as literal text', ({ showToast }) => {
    showToast();

    expect(mocks.success).toHaveBeenCalledOnce();
    const toast = mocks.success.mock.calls[0][0] as VNode;
    const [description, button] = toast.children as VNode[];

    expect(description.children).toBe('<i>Acme</i> Inc merged with Acme <b>Labs</b>.');
    [toast, description, button].forEach((node) => {
      expect(node.props ?? {}).not.toHaveProperty('innerHTML');
    });
  });
});
