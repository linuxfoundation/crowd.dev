import { describe, expect, it, vi } from 'vitest'

import { optionsPrimaryQx } from './sequelizeQueryExecutor'

const sequelizeWithRows = () => ({ query: vi.fn().mockResolvedValue([{ id: 1 }]) })

describe('optionsPrimaryQx', () => {
  it('sends reads to the primary when no transaction is bound', async () => {
    const sequelize = sequelizeWithRows()

    await optionsPrimaryQx({ database: { sequelize } }).selectOneOrNone('SELECT 1')

    expect(sequelize.query).toHaveBeenCalledWith(
      'SELECT 1',
      expect.objectContaining({ useMaster: true }),
    )
  })

  it('reads inside the bound transaction', async () => {
    const sequelize = sequelizeWithRows()
    const transaction = {}

    await optionsPrimaryQx({ database: { sequelize }, transaction }).selectOneOrNone('SELECT 1')

    expect(sequelize.query).toHaveBeenCalledWith(
      'SELECT 1',
      expect.objectContaining({ transaction }),
    )
  })
})
