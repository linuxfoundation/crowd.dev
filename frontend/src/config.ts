interface AppConfig {
  frontendUrl: {
    host?: string;
    protocol?: string;
  };
  backendUrl?: string;
  websocketsUrl?: string;
  discordInstallationUrl?: string;
  env?: string;
  hotjarKey?: string;
  nangoUrl?: string;
  auth0: {
    domain?: string;
    clientId?: string;
    database?: string;
  };
  lf: {
    tenantId?: string;
  };
  datadog: {
    rum: {
      applicationId?: string;
      clientToken?: string;
    };
  };
  permissions: {
    teamUserIds?: string;
  };
  intercom: {
    appId?: string;
    apiBase: string;
    auth0IntercomClaim: string;
    auth0UsernameClaim: string;
  };
  segmentKey?: string;
}

const defaultConfig: AppConfig = {
  frontendUrl: {
    host: import.meta.env.VUE_APP_FRONTEND_HOST,
    protocol: import.meta.env.VUE_APP_FRONTEND_PROTOCOL,
  },
  backendUrl: import.meta.env.VUE_APP_BACKEND_URL,
  websocketsUrl: import.meta.env.VUE_APP_WEBSOCKETS_URL,
  discordInstallationUrl: import.meta.env.VUE_APP_DISCORD_INSTALLATION_URL,
  env: import.meta.env.VUE_APP_ENV,
  hotjarKey: import.meta.env.VUE_APP_HOTJAR_KEY,
  nangoUrl: import.meta.env.VUE_APP_NANGO_URL,
  auth0: {
    domain: import.meta.env.VUE_APP_AUTH0_DOMAIN,
    clientId: import.meta.env.VUE_APP_AUTH0_CLIENT_ID,
    database: import.meta.env.VUE_APP_AUTH0_DATABASE,
  },
  lf: {
    tenantId: import.meta.env.VUE_APP_LF_TENANT_ID,
  },
  datadog: {
    rum: {
      applicationId: import.meta.env.VUE_APP_DATADOG_RUM_APPLICATION_ID,
      clientToken: import.meta.env.VUE_APP_DATADOG_RUM_CLIENT_TOKEN,
    },
  },
  permissions: {
    teamUserIds: import.meta.env.VUE_APP_TEAM_USER_IDS,
  },
  intercom: {
    appId: import.meta.env.VUE_APP_INTERCOM_APP_ID,
    apiBase: 'https://api-iam.intercom.io',
    auth0IntercomClaim: 'http://lfx.dev/claims/intercom',
    auth0UsernameClaim: 'https://sso.linuxfoundation.org/claims/username',
  },
  segmentKey: import.meta.env.VUE_APP_SEGMENT_KEY,
};

const composedConfig: AppConfig = {
  frontendUrl: {
    host: 'CROWD_VUE_APP_FRONTEND_HOST',
    protocol: 'CROWD_VUE_APP_FRONTEND_PROTOCOL',
  },
  backendUrl: 'CROWD_VUE_APP_BACKEND_URL',
  websocketsUrl: 'CROWD_VUE_APP_WEBSOCKETS_URL',
  discordInstallationUrl: 'CROWD_VUE_APP_DISCORD_INSTALLATION_URL',
  env: 'CROWD_VUE_APP_ENV',
  hotjarKey: 'CROWD_VUE_APP_HOTJAR_KEY',
  nangoUrl: 'CROWD_VUE_APP_NANGO_URL',
  auth0: {
    domain: 'CROWD_VUE_APP_AUTH0_DOMAIN',
    clientId: 'CROWD_VUE_APP_AUTH0_CLIENT_ID',
    database: 'CROWD_VUE_APP_AUTH0_DATABASE',
  },
  lf: {
    tenantId: 'CROWD_VUE_APP_LF_TENANT_ID',
  },
  datadog: {
    rum: {
      applicationId: 'CROWD_VUE_APP_DATADOG_RUM_APPLICATION_ID',
      clientToken: 'CROWD_VUE_APP_DATADOG_RUM_CLIENT_TOKEN',
    },
  },
  permissions: {
    teamUserIds: 'CROWD_VUE_APP_TEAM_USER_IDS',
  },
  intercom: {
    appId: 'CROWD_VUE_APP_INTERCOM_APP_ID',
    apiBase: 'https://api-iam.intercom.io',
    auth0IntercomClaim: 'http://lfx.dev/claims/intercom',
    auth0UsernameClaim: 'https://sso.linuxfoundation.org/claims/username',
  },
  segmentKey: 'CROWD_VUE_APP_SEGMENT_KEY',
};

const config = defaultConfig.backendUrl ? defaultConfig : composedConfig;

export default config;
