import { Sequelize, Transaction } from 'sequelize'
import { describe, expect, it, vi } from 'vitest'

import { optionsPrimaryQx } from './sequelizeQueryExecutor'

const sequelizeWithRows = () => {
  const query = vi.fn().mockResolvedValue([{ id: 1 }])
  return { query, sequelize: { query } as unknown as Sequelize }
}

describe('optionsPrimaryQx', () => {
  it('sends reads to the primary when no transaction is bound', async () => {
    const { query, sequelize } = sequelizeWithRows()

    await optionsPrimaryQx({ database: { sequelize } }).selectOneOrNone('SELECT 1')

    expect(query).toHaveBeenCalledWith('SELECT 1', expect.objectContaining({ useMaster: true }))
  })

  it('reads inside the bound transaction', async () => {
    const { query, sequelize } = sequelizeWithRows()
    const transaction = {} as Transaction

    await optionsPrimaryQx({ database: { sequelize }, transaction }).selectOneOrNone('SELECT 1')

    expect(query).toHaveBeenCalledWith('SELECT 1', expect.objectContaining({ transaction }))
  })
})
