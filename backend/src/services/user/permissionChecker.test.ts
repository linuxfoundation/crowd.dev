import { describe, expect, it } from 'vitest'

import { Error403 } from '@crowd/common'

import Permissions from '../../security/permissions'
import Roles from '../../security/roles'
import PermissionChecker from './permissionChecker'

const TENANT = { id: 'tenant-1' }
const { admin, projectAdmin } = Roles.values

const validateMemberEdit = (role: string, segmentIds: string[]) => () =>
  new PermissionChecker({
    currentTenant: TENANT,
    language: 'en',
    currentUser: {
      emailVerified: true,
      tenants: [
        {
          tenantId: TENANT.id,
          tenant: TENANT,
          status: 'active',
          roles: [role],
          adminSegments: role === projectAdmin ? ['own', 'own-child'] : [],
        },
      ],
    },
    currentSegments: segmentIds.map((id) => ({ id })),
  }).validateHas(Permissions.values.memberEdit)

describe('PermissionChecker request segments', () => {
  it.each([
    { role: projectAdmin, segmentIds: ['own', 'own-child'] },
    { role: admin, segmentIds: ['foreign'] },
  ])('allows $role with segments $segmentIds', ({ role, segmentIds }) => {
    expect(validateMemberEdit(role, segmentIds)).not.toThrow()
  })

  it.each([
    { role: projectAdmin, segmentIds: ['own', 'foreign'] },
    { role: projectAdmin, segmentIds: [] },
  ])('refuses $role with segments $segmentIds', ({ role, segmentIds }) => {
    expect(validateMemberEdit(role, segmentIds)).toThrow(Error403)
  })
})
