import { TransformerBase } from '../core/transformerBase'

export type BuildSourceQuery = (sinceTimestamp?: string) => string

// Each data source maps to a distinct Snowflake table (or joined set of tables) that is exported and transformed independently.
export enum DataSourceName {
  CVENT_EVENT_REGISTRATIONS = 'event-registrations',
  TNC_ENROLLMENTS = 'enrollments',
  TNC_CERTIFICATES = 'certificates',
  TNC_COURSES = 'courses',
  MEETINGS_MEETING_ATTENDANCE = 'meeting-attendance',
  COMMITTEES_COMMITTEES = 'committees',
  KEY_CONTACTS_KEY_CONTACTS = 'key-contacts',
  LUMA_EVENT_REGISTRATIONS = 'luma-event-registrations',
}

export interface DataSource {
  name: DataSourceName
  buildSourceQuery: BuildSourceQuery
  transformer: TransformerBase
}

export interface PlatformDefinition {
  sources: DataSource[]
}
