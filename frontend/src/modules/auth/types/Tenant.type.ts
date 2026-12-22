import type { TenantSettings } from '@/modules/auth/types/TenantSettings.type';

export interface Tenant {
  communitySize: number | null;
  createdAt: string;
  createdById: string;
  csvExportCount: number;
  deletedAt: string | null;
  hasSampleData: boolean;
  id: string;
  integrationsRequired: string[] | null;
  memberEnrichmentCount: number;
  name: string;
  onboardedAt: string | null;
  reasonForUsingCrowd: string | null;
  settings: TenantSettings[];
  updatedAt: string;
  updatedById: string | null;
  url: string;
}
