import { PLACEHOLDER_IDENTITY_VALUES } from '../../../core/transformerBase'

const SHARED_MAILBOX_LOCAL_PARTS = [
  'accounting',
  'accounts',
  'accounts-payable',
  'accounts.payable',
  'accounts_payable',
  'accountspayable',
  'admin',
  'ap',
  'apinvoices',
  'ar',
  'billing',
  'bills',
  'connect',
  'contact',
  'contracts',
  'dummy',
  'fake',
  'finance',
  'hello',
  'hi',
  'hr',
  'info',
  'invoice',
  'invoices',
  'invoicing',
  'legal',
  'mail',
  'marketing',
  'noemail',
  'office',
  'operations',
  'ops',
  'payables',
  'payments',
  'pr',
  'press',
  'sales',
  'support',
  'tbd',
  'team',
  'test',
  'xxx',
]

const FUNCTION_NAME_WORDS = [
  'account',
  'accounting',
  'accounts',
  'admin',
  'ap',
  'ar',
  'billing',
  'bills',
  'contact',
  'contracts',
  'department',
  'dept',
  'finance',
  'info',
  'invoice',
  'invoices',
  'invoicing',
  'legal',
  'marketing',
  'membership',
  'n/a',
  'na',
  'none',
  'null',
  'office',
  'operations',
  'payable',
  'payables',
  'payments',
  'pr',
  'press',
  'procurement',
  'purchasing',
  'receivable',
  'sales',
  'support',
  'tbd',
  'team',
  'test',
  'undefined',
  'unknown',
]

const NAME_WORDS = FUNCTION_NAME_WORDS.join('|')
const FUNCTION_NAME_PATTERN = `[][ ,.&()_-]*(${NAME_WORDS})([][ ,.&()_-]+(${NAME_WORDS}))*[][ ,.&()_-]*`
const FUNCTION_NAME_RE = new RegExp(
  `^[\\] ,.&()_[-]*(?:${NAME_WORDS})(?:[\\] ,.&()_[-]+(?:${NAME_WORDS}))*[\\] ,.&()_[-]*$`,
)
const PLACEHOLDER_NAMES = ['', ...PLACEHOLDER_IDENTITY_VALUES]

const SHARED_LOCAL_PARTS = new Set(SHARED_MAILBOX_LOCAL_PARTS)

const trimSpaces = (value: string): string => value.replace(/^ +| +$/g, '')

// A key contact such as "Accounts Payable" with ap@company is a mailbox that several people share,
// or a test record. As a member it would merge the people behind it, so it never reaches CDP.
export function personContactCondition(emailColumn: string, nameColumn: string): string {
  const localParts = SHARED_MAILBOX_LOCAL_PARTS.map((part) => `'${part}'`).join(', ')
  const name = `LOWER(REGEXP_REPLACE(TRIM(REGEXP_REPLACE(${nameColumn}, '[[:space:]]+', ' ')), ' +@.*$', ''))`
  return `SPLIT_PART(LOWER(TRIM(${emailColumn})), '@', 1) NOT IN (${localParts})
    AND ${name} NOT IN (${PLACEHOLDER_NAMES.map((value) => `'${value}'`).join(', ')})
    AND NOT REGEXP_LIKE(${name}, '${FUNCTION_NAME_PATTERN}')`
}

// Mirrors personContactCondition step by step: a row that the query lets through must not be
// skipped here, because a skipped row keeps its export file from being cleaned.
export function isSharedContact(rawEmail: string, rawName: string): boolean {
  const localPart = trimSpaces(rawEmail).toLowerCase().split('@')[0]
  const name = trimSpaces(rawName.replace(/[ \t\n\v\f\r]+/g, ' '))
    .replace(/ +@.*$/, '')
    .toLowerCase()
  return SHARED_LOCAL_PARTS.has(localPart) || FUNCTION_NAME_RE.test(name)
}
