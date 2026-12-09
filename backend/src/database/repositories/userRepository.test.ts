import { DataTypes, ModelStatic, Sequelize, WhereOptions } from 'sequelize'
import { describe, expect, it, vi } from 'vitest'

import defineUserModel from '../models/user'
import { userWithEmail, userWithProviderId } from './userRepository'

vi.mock('@/conf', () => ({}))

const sequelize = new Sequelize('postgres://user:password@localhost:5432/unused', {
  logging: false,
})
const User = defineUserModel(sequelize, DataTypes)

interface ISelectQueryGenerator {
  selectQuery(
    tableName: string,
    options: { attributes: string[]; where: WhereOptions },
    model: ModelStatic<never>,
  ): string
}

function selectSql(where: WhereOptions): string {
  const queryGenerator = sequelize.getQueryInterface().queryGenerator as ISelectQueryGenerator

  return queryGenerator.selectQuery(User.getTableName(), { attributes: ['id'], where }, User)
}

describe('userWithEmail', () => {
  it('compares the lowercased email by equality', () => {
    expect(selectSql(userWithEmail('Jane_Doe%@Example.org'))).toBe(
      `SELECT "id" FROM "users" AS "user" WHERE "user"."email" = 'jane_doe%@example.org';`,
    )
  })
})

describe('userWithProviderId', () => {
  it('compares the provider id by equality without changing its case', () => {
    expect(selectSql(userWithProviderId('auth0|Ab_c%1'))).toBe(
      `SELECT "id" FROM "users" AS "user" WHERE "user"."providerId" = 'auth0|Ab_c%1';`,
    )
  })
})
