import commandLineArgs from 'command-line-args'

import { DB_CONFIG, TEMPORAL_CONFIG } from '@/conf'
import { DEFAULT_TENANT_ID, generateOrganizationNameVariants } from '@crowd/common'
import { OrganizationField, findOrgById, pgpQx } from '@crowd/data-access-layer'
import { getDbConnection } from '@crowd/data-access-layer/src/database'
import type { OrganizationProjectMatchRecommendationInput } from '@crowd/data-access-layer/src/organizations'
import { findManyLfSegmentsByNames } from '@crowd/data-access-layer/src/segments'
import { getServiceLogger } from '@crowd/logging'
import { getTemporalClient } from '@crowd/temporal'
import { SegmentData, SegmentType, TemporalWorkflowId } from '@crowd/types'

const log = getServiceLogger()

const TOPMOST_FIRST: SegmentType[] = [
  SegmentType.PROJECT_GROUP,
  SegmentType.PROJECT,
  SegmentType.SUB_PROJECT,
]

const WORKFLOW_EXECUTION_TIMEOUT = '5 minutes'

const CSV_HEADER = [
  'organizationId',
  'organization',
  'lfProject',
  'level',
  'recommendation',
  'reason',
]

const options = [
  {
    name: 'organizationIds',
    alias: 'o',
    type: String,
    description: 'Comma-separated ids of the organizations to analyze. Nothing is written.',
  },
  {
    name: 'help',
    alias: 'h',
    type: Boolean,
    description: 'Print this usage guide.',
  },
]

const parameters = commandLineArgs(options, {
  argv: process.argv.slice(2).filter((argument) => argument !== '--'),
})

function topmostSegment(segments: SegmentData[]): SegmentData | undefined {
  return [...segments].sort(
    (first, second) => TOPMOST_FIRST.indexOf(first.type) - TOPMOST_FIRST.indexOf(second.type),
  )[0]
}

function toCsvCell(value: string): string {
  const text = value.replace(/\s+/g, ' ').trim()
  const safeInASpreadsheet = /^[=+\-@]/.test(text) ? `'${text}` : text
  return `"${safeInASpreadsheet.replace(/"/g, '""')}"`
}

function toCsvLine(values: string[]): string {
  return values.map(toCsvCell).join(',')
}

setImmediate(async () => {
  const organizationIds = [
    ...new Set(
      String(parameters.organizationIds ?? '')
        .split(',')
        .map((id) => id.trim())
        .filter(Boolean),
    ),
  ]

  if (parameters.help || organizationIds.length === 0) {
    log.info(
      'Usage: --organizationIds <id,id,...>. Prints what the analysis would recommend for each organization that has the name of an LF project. Nothing is written.',
    )
    process.exit(parameters.help ? 0 : 1)
  }

  const db = await getDbConnection({
    host: DB_CONFIG.readHost,
    port: DB_CONFIG.port,
    database: DB_CONFIG.database,
    user: DB_CONFIG.username,
    password: DB_CONFIG.password,
  })
  const qx = pgpQx(db)
  const temporal = await getTemporalClient(TEMPORAL_CONFIG)
  const runId = new Date().toISOString()

  const lines = [toCsvLine(CSV_HEADER)]

  for (const organizationId of organizationIds) {
    let organizationName = ''
    let segment: SegmentData | undefined

    try {
      const organization = await findOrgById(qx, organizationId, [
        OrganizationField.ID,
        OrganizationField.DISPLAY_NAME,
      ])

      if (!organization) {
        lines.push(toCsvLine([organizationId, '', '', '', 'skipped', 'Organization not found.']))
        continue
      }

      organizationName = organization.displayName

      segment = topmostSegment(
        await findManyLfSegmentsByNames(qx, generateOrganizationNameVariants(organizationName)),
      )

      if (!segment?.id) {
        lines.push(
          toCsvLine([
            organizationId,
            organizationName,
            '',
            '',
            'skipped',
            'No LF project has this name.',
          ]),
        )
        continue
      }

      const recommendation: OrganizationProjectMatchRecommendationInput | null =
        await temporal.workflow.execute('previewOrganizationProjectMatchAnalysis', {
          taskQueue: 'profiles',
          workflowId: `${TemporalWorkflowId.ORGANIZATION_PROJECT_MATCH_ANALYSIS_WITH_LLM}/preview/${runId}/${organizationId}`,
          retry: { maximumAttempts: 1 },
          workflowExecutionTimeout: WORKFLOW_EXECUTION_TIMEOUT,
          args: [
            {
              organizationId,
              segmentId: segment.id,
              matchedSegmentName: segment.name,
            },
          ],
          searchAttributes: { TenantId: [DEFAULT_TENANT_ID] },
        })

      lines.push(
        toCsvLine([
          organizationId,
          organizationName,
          segment.name,
          segment.type,
          recommendation?.recommendation ?? 'skipped',
          recommendation?.reason ?? 'The model is not available, or the organization is gone.',
        ]),
      )
      log.info(
        {
          organization: organizationName,
          recommendation: recommendation?.recommendation,
        },
        'Analyzed.',
      )
    } catch (err) {
      log.error({ err, organizationId }, 'The analysis failed for this organization.')
      lines.push(
        toCsvLine([
          organizationId,
          organizationName,
          segment?.name ?? '',
          segment?.type ?? '',
          'failed',
          'The analysis failed, see the log.',
        ]),
      )
    }
  }

  process.stdout.write(`\n----- CSV START -----\n${lines.join('\n')}\n----- CSV END -----\n`)
  process.exit(0)
})
