import { PlatformType } from '@crowd/types'

export default (sequelize, DataTypes) => {
  const settings = sequelize.define(
    'settings',
    {
      id: {
        type: DataTypes.STRING,
        defaultValue: 'default',
        primaryKey: true,
      },
      website: {
        type: DataTypes.STRING(255),
      },
      backgroundImageUrl: {
        type: DataTypes.STRING(1024),
      },
      logoUrl: {
        type: DataTypes.STRING(1024),
      },
      slackWebHook: {
        type: DataTypes.STRING(1024),
      },
      organizationsViewed: {
        type: DataTypes.BOOLEAN(),
      },
      contactsViewed: {
        type: DataTypes.BOOLEAN(),
      },
      attributeSettings: {
        type: DataTypes.JSONB,
        allowNull: false,
        defaultValue: {
          priorities: [
            'custom',
            PlatformType.TWITTER,
            PlatformType.GITHUB,
            PlatformType.LINKEDIN,
            PlatformType.REDDIT,
            PlatformType.DEVTO,
            PlatformType.HACKERNEWS,
            PlatformType.SLACK,
            PlatformType.DISCORD,
            PlatformType.ENRICHMENT,
            PlatformType.CROWD,
          ],
        },
      },
    },
    {
      timestamps: true,
      paranoid: true,
    },
  )

  settings.associate = (models) => {
    models.settings.belongsTo(models.tenant, {
      as: 'tenant',
      foreignKey: {
        allowNull: false,
      },
    })

    models.settings.belongsTo(models.user, {
      as: 'createdBy',
    })

    models.settings.belongsTo(models.user, {
      as: 'updatedBy',
    })
  }

  return settings
}
