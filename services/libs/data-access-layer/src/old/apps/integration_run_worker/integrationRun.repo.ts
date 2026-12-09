import { DEFAULT_TENANT_ID } from '@crowd/common'
import { DbStore, RepositoryBase } from '@crowd/database'
import { Logger } from '@crowd/logging'
import { IntegrationRunState, IntegrationStreamState } from '@crowd/types'

import {
  IGenerateStreamsData,
  IPendingDelayedRun,
  IStartIntegrationRunData,
} from './integrationRun.data'

export default class IntegrationRunRepository extends RepositoryBase<IntegrationRunRepository> {
  constructor(dbStore: DbStore, parentLog: Logger) {
    super(dbStore, parentLog)
  }

  public async getPendingDelayedRuns(page: number, perPage: number): Promise<IPendingDelayedRun[]> {
    const results = await this.db().any(
      `
      select r.id,
             r."tenantId",
             i.platform as "integrationType",
             r.onboarding
      from integration.runs r
      inner join integrations i on r."integrationId" = i.id
      where r.state = $(delayedState) and r."delayedUntil" < now()
       order by r."delayedUntil" asc
       limit ${perPage} offset ${(page - 1) * perPage}
      `,
      {
        delayedState: IntegrationRunState.DELAYED,
      },
    )

    return results
  }

  public async resetDelayedRun(runId: string, onlyIfDelayed = false): Promise<boolean> {
    const result = await this.db().result(
      `
      update integration.runs
      set state = $(state),
          "delayedUntil" = null,
          "updatedAt" = now()
      where id = $(runId)
      ${onlyIfDelayed ? 'and state = $(delayedState)' : ''}
      `,
      {
        runId,
        state: IntegrationRunState.PROCESSING,
        delayedState: IntegrationRunState.DELAYED,
      },
    )

    if (!onlyIfDelayed) {
      this.checkUpdateRowCount(result.rowCount, 1)
    }

    return result.rowCount === 1
  }

  public async createRun(integrationId: string, onboarding: boolean): Promise<string> {
    const result = await this.db().one(
      `
      insert into integration.runs("tenantId", "integrationId", onboarding, state)
      values($(tenantId), $(integrationId), $(onboarding), $(state)) returning id;
      `,
      {
        tenantId: DEFAULT_TENANT_ID,
        integrationId,
        onboarding,
        state: IntegrationRunState.PENDING,
      },
    )

    return result.id
  }

  public async getIntegrationData(integrationId: string): Promise<IStartIntegrationRunData | null> {
    const results = await this.db().oneOrNone(
      `
      select id,
             platform as type,
             status as state,
             "integrationIdentifier" as identifier,
             "updatedAt"
      from integrations where id = $(integrationId) and "deletedAt" is null
    `,
      {
        integrationId,
      },
    )

    if (!results) {
      return null
    }

    return results
  }

  public async getGenerateStreamData(runId: string): Promise<IGenerateStreamsData | null> {
    const results = await this.db().oneOrNone(
      `
    with stream_count as (select "runId", count(id) as stream_count
                          from integration.streams
                         where "runId" = $(runId)
                         group by "runId")
    select r."integrationId",
          i."integrationIdentifier",
          r.onboarding,
          i.platform                  as "integrationType", 
          i.status                    as "integrationState",
          r.state                     as "runState",
          r.id                        as "runId",
          i.settings                  as "integrationSettings",
          i.token                     as "integrationToken",
          i."refreshToken"            as "integrationRefreshToken",
          coalesce(c.stream_count, 0) as "streamCount"
      from integration.runs r
              inner join integrations i on (r."integrationId" = i.id and i."deletedAt" is null)
              left join stream_count c on c."runId" = r.id
    where r.id = $(runId);
  `,
      {
        runId,
      },
    )

    return results
  }

  public async markRunError(runId: string, error: unknown): Promise<void> {
    const result = await this.db().result(
      `update integration.runs
         set state = $(state),
             "processedAt" = now(),
             error = $(error),
             "updatedAt" = now()
       where id = $(runId)`,
      {
        runId,
        state: IntegrationRunState.ERROR,
        error: JSON.stringify(error),
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async markRunInProgress(runId: string): Promise<void> {
    const result = await this.db().result(
      `
      update integration.runs
         set state = $(state),
            "updatedAt" = now()
       where id = $(runId)
    `,
      {
        runId,
        state: IntegrationRunState.PROCESSING,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async markRunProcessed(runId: string): Promise<void> {
    const result = await this.db().result(
      `
      update integration.runs
         set state = $(state),
             "processedAt" = now(),
             "updatedAt" = now()
       where id = $(runId)
    `,
      {
        runId,
        state: IntegrationRunState.PROCESSED,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async isIntegrationBeingProcessed(integrationId: string): Promise<boolean> {
    const result = await this.db().oneOrNone(
      `
      select id from integration.runs
      where "integrationId" = $(integrationId) and state in ($(states:csv))
      order by "createdAt" desc
      limit 1
      `,
      {
        integrationId,
        states: [
          IntegrationRunState.DELAYED,
          IntegrationRunState.PROCESSING,
          IntegrationRunState.PENDING,
        ],
      },
    )

    return result !== null
  }

  public async getLastRuns(runId: string, limit: number): Promise<IntegrationRunState[]> {
    const results = await this.db().any(
      `
        select state from integration.runs
         where "integrationId" = (select "integrationId" from integration.runs where id = $(runId) limit 1)
           and id != $(runId)
         order by "createdAt" desc
         limit $(limit)
      `,
      {
        runId,
        limit,
      },
    )

    return results.map((r) => r.state)
  }

  public async markIntegration(runId: string, state: string): Promise<void> {
    const result = await this.db().result(
      `update integrations set status = $(state), "updatedAt" = now() where id = (select "integrationId" from integration.runs where id = $(runId) limit 1)`,
      {
        runId,
        state,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async touchRun(runId: string): Promise<void> {
    const result = await this.db().result(
      `
      update integration.runs
         set "updatedAt" = now()
       where id = $(runId)
    `,
      {
        runId,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async updateIntegrationSettings(runId: string, settings: unknown): Promise<void> {
    const result = await this.db().result(
      `
      update "integrations"
         set settings = settings || $(settings)::jsonb,
            "updatedAt" = now()
       where id = (select "integrationId" from integration.runs where id = $(runId) limit 1)
    `,
      {
        runId,
        settings: JSON.stringify(settings),
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async updateIntegrationToken(runId: string, token: string): Promise<void> {
    const result = await this.db().result(
      `
      update "integrations"
      set token = $(token),
          "updatedAt" = now()
      where id = (select "integrationId" from integration.runs where id = $(runId) limit 1)
    `,
      {
        runId,
        token,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async updateIntegrationRefreshToken(runId: string, refreshToken: string): Promise<void> {
    const result = await this.db().result(
      `
      update "integrations"
      set "refreshToken" = $(refreshToken),
          "updatedAt" = now()
      where id = (select "integrationId" from integration.runs where id = $(runId) limit 1)
    `,
      {
        runId,
        refreshToken,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async publishStream(runId: string, identifier: string, data?: unknown): Promise<string> {
    const result = await this.db().one(
      `
    insert into integration.streams("runId", state, identifier, data, "tenantId", "integrationId")
    select $(runId)::uuid,
           $(state),
           $(identifier),
           $(data)::json,
           "tenantId",
           "integrationId"
    from integration.runs where id = $(runId)
    returning id;
    `,
      {
        runId,
        state: IntegrationStreamState.PENDING,
        identifier: identifier,
        data: data ? JSON.stringify(data) : null,
      },
    )

    return result.id
  }

  public async getStreamCountsByState(runId: string): Promise<Map<IntegrationStreamState, number>> {
    const results = await this.db().any(
      `
      select state, count(id) as count from integration.streams
                                      where "runId" = $(runId)
      group by state;
      `,
      {
        runId,
      },
    )

    const map = new Map<IntegrationStreamState, number>()
    if (results.length === 0) {
      return map
    }

    for (const result of results) {
      map.set(result.state, parseInt(result.count, 10))
    }

    return map
  }

  public async getErrorStreamsPendingRetry(runId: string, maxRetries: number): Promise<number> {
    const result = await this.db().one(
      `
      select count(id) as count
      from integration.streams
      where "runId" = $(runId)
        and state = $(errorState)
        and retries < $(maxRetries)
      `,
      {
        runId,
        errorState: IntegrationStreamState.ERROR,
        maxRetries,
      },
    )

    return Number(result.count)
  }

  public async getIntegrationSettings(integrationId: string): Promise<unknown> {
    const result = await this.db().one(
      `
      select settings
      from integrations
      where id = $(integrationId)
    `,
      {
        integrationId,
      },
    )

    return result.settings
  }

  public async findIntegrationRunById(runId: string): Promise<{
    id: string
    state: IntegrationRunState
    integrationId: string
    platform: string
    onboarding: boolean
  } | null> {
    const result = await this.db().oneOrNone(
      `
      select r.id, r.state, r."integrationId", i.platform, r.onboarding
      from integration.runs r
      inner join integrations i on r."integrationId" = i.id
      where r.id = $(runId)
    `,
      {
        runId,
      },
    )

    return result
  }

  public async restart(runId: string): Promise<void> {
    const result = await this.db().result(
      `
      update integration.runs
         set state = $(state),
             "processedAt" = null,
              error = null,
              "delayedUntil" = null,
             "updatedAt" = now()
       where id = $(runId)
    `,
      {
        runId,
        state: IntegrationRunState.PENDING,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }
}
