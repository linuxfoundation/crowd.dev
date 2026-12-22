import { describe, expect, it } from 'vitest'

import Permissions from './permissions'
import Roles from './roles'

describe('Permissions', () => {
  it('allows only admins and project admins to read audit logs', () => {
    const { admin, projectAdmin } = Roles.values

    expect(Permissions.values.auditLogRead.allowedRoles).toEqual([admin, projectAdmin])
  })
})
