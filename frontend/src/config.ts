interface AppConfig {
  frontendUrl: {
    host?: string;
    protocol?: string;
  };
  backendUrl?: string;
  websocketsUrl?: string;
  discordInstallationUrl?: string;
  env?: string;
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
  // trim() stops the bundler folding env checks against the unreplaced placeholder
  env: 'CROWD_VUE_APP_ENV'.trim(),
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

export const isProduction = config.env === 'production';
export const isStaging = config.env === 'staging';
export const isLocal = config.env === 'local';

const requiredKeys: Record<string, string | undefined> = {
  VUE_APP_FRONTEND_HOST: config.frontendUrl.host,
  VUE_APP_FRONTEND_PROTOCOL: config.frontendUrl.protocol,
  VUE_APP_BACKEND_URL: config.backendUrl,
  VUE_APP_WEBSOCKETS_URL: config.websocketsUrl,
  VUE_APP_ENV: config.env,
  VUE_APP_AUTH0_DOMAIN: config.auth0.domain,
  VUE_APP_AUTH0_CLIENT_ID: config.auth0.clientId,
  VUE_APP_AUTH0_DATABASE: config.auth0.database,
  VUE_APP_LF_TENANT_ID: config.lf.tenantId,
};

// Warns, never throws, about missing keys or placeholders the entrypoint didn't replace.
export const validateConfig = (): void => {
  if (isProduction) {
    return;
  }
  const missing = Object.entries(requiredKeys)
    .filter(([, value]) => !value || value.startsWith('CROWD_'))
    .map(([key]) => key);
  if (missing.length) {
    console.warn(`[config] missing or unsubstituted: ${missing.join(', ')}`);
  }
};

export default config;
