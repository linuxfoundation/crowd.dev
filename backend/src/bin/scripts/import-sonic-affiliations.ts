import { parse } from 'csv-parse/sync'

import { DB_CONFIG, REDIS_CONFIG, TEMPORAL_CONFIG } from '@/conf'
import { generateUUIDv4 } from '@crowd/common'
import {
  findMembersByGithubHandles,
  insertMemberOrganizations,
  insertMemberSegmentAffiliations,
  pgpQx,
} from '@crowd/data-access-layer'
import { getDbConnection } from '@crowd/data-access-layer/src/database'
import { getServiceLogger } from '@crowd/logging'
import { getRedisClient } from '@crowd/redis'
import { getTemporalClient } from '@crowd/temporal'
import { OrganizationSource } from '@crowd/types'

const log = getServiceLogger()

const SONIC_SEGMENT_ID = 'f94583b5-77a0-4dd0-85cd-fbcac3f7dd87'
const AFFILIATION_FILE_URL =
  'https://raw.githubusercontent.com/sonic-net/sonic-tsc/master/sii_author.csv'
const RECALCULATION_QUEUE = 'recalculate-member-affiliations'

const ORGANIZATION_IDS_BY_COMPANY: Record<string, string> = {
  '@bisdn': '2466a3e6-f6fc-48aa-a750-9b2d72cd7c63',
  '@pensando': '75c2a4b9-36a1-478c-8415-62532b1b0f41',
  '@redpill-linpro': 'e2dbd124-22ed-4d48-84fb-ff8c42628877',
  '@vinted': '28a33583-f054-49f9-823e-7ecbdba24b10',
  accton: '0bda9ba0-606a-11ee-95ba-edbdd6e99aa0',
  airbnb: 'b477c4e0-4004-4515-98eb-ac7261e22240',
  alibaba: 'a386a051-94e7-4498-888b-07969b3ff187',
  arista: 'aed607aa-7ece-470a-b87a-856d9bd108b0',
  arm: '0c562f29-ab29-4383-b4ca-85457367ee39',
  asterfusion: '3285bdc5-1ed6-40c6-b288-1cda78f2d90b',
  'aviz networks': '34b82618-b2e6-49c5-b4aa-8ad2d27dd0ef',
  bayer: '57d67590-26fd-11f1-8808-f3ee313c9b42',
  broadcom: '28986a30-6c43-11ee-b71c-4fc814ede87b',
  buaa: 'a1bb9c23-ad9c-46c6-94ad-24bda3ab6556',
  celestica: 'b501331b-29ea-4464-b4a8-41d17a40ffe6',
  centec: 'c8929920-6068-11ee-981b-c7514eef7563',
  cisco: '8a96bca0-3642-11ee-9261-0dbe04a00eff',
  dell: '3866e970-025d-4c5c-ae24-cb3f013747f8',
  'dell technologies': '3866e970-025d-4c5c-ae24-cb3f013747f8',
  ebay: '73aac9be-fc32-4bef-9993-07a71e2a5b3e',
  edgecore: 'a792849e-46b4-4b84-9e6f-47179e6d72aa',
  'fungible inc': '85f80414-3ab6-431d-a40d-aa67421e98cc',
  genesiscloud: 'a06a1963-4626-4d6d-97f3-0496b6308a82',
  google: '5988fba3-0dd3-4302-995f-6448fd307af2',
  h3c: 'e13aca79-6d85-4389-818d-30097dce1119',
  hpe: 'e784399f-ee66-446e-96de-2326551525b4',
  ibm: 'd55d6a90-6739-11ee-b995-d56289625d87',
  inspur: '81547442-09c7-4357-b6b8-c6c7237f84e8',
  intel: '64ac334b-50b9-4b40-bf54-301489f432e6',
  'internet initiative japan': '26fae299-884c-46dc-9683-78d4ba09936f',
  jabil: 'b23434b3-256d-4af4-81bb-62b7ce5abb6e',
  jd: 'a784e852-41ab-462a-b395-ef70f646260c',
  keysight: '5b5634fe-3cc8-43c0-aeee-609cd4d56984',
  linkedin: '6677dfea-52d4-4b0c-abd6-8d820635d593',
  marvell: '4c27b200-3bea-11ee-a751-b199d41a2a4a',
  micas: 'b5a96eb5-3c12-4353-b4f4-b9fb0407de27',
  microsoft: '964170f2-f012-424e-a94a-cd9a4d799e6a',
  netberg: 'd7bc6b20-6cc9-11ee-8871-4b8f0f5d0a89',
  nexthop: '67dd9bc0-d36c-11ef-aa13-1dd21e4ff2d0',
  nokia: '311828f4-fdfc-4f16-ab88-a4e38d3dafdd',
  nvidia: 'a59b930f-8180-403d-a861-c8bc73816813',
  orange: '48afd27f-cf14-4837-925e-a5e476ae0a5d',
  pensnado: '75c2a4b9-36a1-478c-8415-62532b1b0f41',
  plvision: 'c43fc820-ed17-490d-ae78-12cc07452840',
  ragile: 'c0a6186c-76bb-49f9-bfcc-8b95caa390ef',
  ruijie: '195c37ba-74af-44f0-b408-9e6ba7240097',
  sap: 'cbef1182-d25b-4df0-83a9-155cc503ea82',
  tencent: '126801d8-c981-41ee-8e9f-ee7b4f61267d',
  uber: '68e4ebb0-406d-11ee-abb9-b1960cd6b7b0',
  ufispace: '42deff80-6068-11ee-ace5-731b4db9009e',
  'university of edinburgh': '82a9f570-3d18-11ee-9b48-89634f0da722',
  'upscale ai': 'a1f18010-d082-11f0-aede-613b4393895b',
  usnistgov: '3c42a475-d080-41ef-9511-32fd0b1520ac',
  vertiv: '9201b3ce-9a09-4802-a0be-e436c9c72cbc',
  'x-cellent technologies gmbh': 'e8e5293f-e2ba-4af1-b43d-a8efb81877d6',
  'xflow research': '5d728980-65a9-4ef9-8bf6-33cebefd0a9d',
}

interface IAffiliationFileRow {
  Author: string
  Organization: string
}

interface IExistingStint {
  memberId: string
  organizationId: string
  source?: string
  dateEnd: string | null
  deletedAt: string | null
}

setImmediate(async () => {
  const db = await getDbConnection({
    host: DB_CONFIG.writeHost,
    port: DB_CONFIG.port,
    database: DB_CONFIG.database,
    user: DB_CONFIG.username,
    password: DB_CONFIG.password,
  })
  const qx = pgpQx(db)

  const response = await fetch(AFFILIATION_FILE_URL)
  if (!response.ok) {
    throw new Error(`Failed to fetch affiliation file: ${response.status}`)
  }

  const fileRows: IAffiliationFileRow[] = parse(await response.text(), {
    columns: true,
    skip_empty_lines: true,
    trim: true,
  })

  const organizationIdByHandle = new Map<string, string>()
  for (const { Author, Organization } of fileRows) {
    const organizationId = ORGANIZATION_IDS_BY_COMPANY[Organization.toLowerCase()]
    if (organizationId) {
      organizationIdByHandle.set(Author.toLowerCase(), organizationId)
    }
  }

  const members = await findMembersByGithubHandles(qx, [...organizationIdByHandle.keys()])
  const affiliations = members.map(({ githubHandle, memberId }) => ({
    memberId,
    organizationId: organizationIdByHandle.get(githubHandle.toLowerCase()),
  }))
  const memberIds = [...new Set(affiliations.map(({ memberId }) => memberId))]

  log.info(
    {
      fileRows: fileRows.length,
      mappedHandles: organizationIdByHandle.size,
      members: memberIds.length,
    },
    'Matched members!',
  )

  const memberOrganizations: IExistingStint[] = await qx.select(
    `
      select "memberId", "organizationId", source, "dateEnd", "deletedAt"
      from "memberOrganizations"
      where "memberId" in ($(memberIds:csv))
    `,
    { memberIds },
  )
  const segmentAffiliations: IExistingStint[] = await qx.select(
    `
      select "memberId", "organizationId", "dateEnd", "deletedAt"
      from "memberSegmentAffiliations"
      where "memberId" in ($(memberIds:csv))
        and "segmentId" = $(segmentId)
        and "organizationId" is not null
    `,
    { memberIds, segmentId: SONIC_SEGMENT_ID },
  )

  const stintKey = ({ memberId, organizationId }: { memberId: string; organizationId: string }) =>
    `${memberId}:${organizationId}`

  // Matches git_integration: an existing stint for the same organization covers an undated one,
  // and an undated or open-ended stint someone deleted is not re-created.
  const coveredMemberOrganizations = new Set(
    memberOrganizations
      .filter(
        (stint) =>
          !stint.deletedAt ||
          (stint.source === OrganizationSource.PROJECT_REGISTRY && !stint.dateEnd),
      )
      .map(stintKey),
  )
  const coveredSegmentAffiliations = new Set(
    segmentAffiliations.filter((stint) => !stint.deletedAt || !stint.dateEnd).map(stintKey),
  )

  const memberOrganizationInserts = affiliations
    .filter((affiliation) => !coveredMemberOrganizations.has(stintKey(affiliation)))
    .map(({ memberId, organizationId }) => ({
      memberId,
      organizationId,
      dateStart: null,
      dateEnd: null,
      title: null,
      source: OrganizationSource.PROJECT_REGISTRY,
    }))
  const segmentAffiliationInserts = affiliations
    .filter((affiliation) => !coveredSegmentAffiliations.has(stintKey(affiliation)))
    .map(({ memberId, organizationId }) => ({
      memberId,
      segmentId: SONIC_SEGMENT_ID,
      organizationId,
      dateStart: null,
      dateEnd: null,
    }))

  await qx.tx(async (tx) => {
    await insertMemberOrganizations(tx, memberOrganizationInserts)
    await insertMemberSegmentAffiliations(tx, segmentAffiliationInserts)
  })

  log.info(
    {
      memberOrganizations: memberOrganizationInserts.length,
      segmentAffiliations: segmentAffiliationInserts.length,
    },
    'Inserted affiliations!',
  )

  const redis = await getRedisClient(REDIS_CONFIG, true)
  await redis.sAdd(RECALCULATION_QUEUE, memberIds)

  const temporal = await getTemporalClient(TEMPORAL_CONFIG)
  const workflowId = `recalculateMemberAffiliations/${generateUUIDv4()}`
  await temporal.workflow.start('recalculateMemberAffiliations', {
    taskQueue: 'script-executor',
    workflowId,
    args: [{ batchSize: 500 }],
  })

  log.info({ queued: memberIds.length, workflowId }, 'Queued members and started recalculation!')
  process.exit(0)
})
