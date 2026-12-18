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

const UNICODE_SPACE_CODES = [
  0x00a0, 0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009,
  0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff,
]

// Same whitespace as `\s` and `trim()` in the transformer, which Snowflake TRIM and [[:space:]] lack
const normalizedSql = (column: string): string => {
  const unicodeSpaces = UNICODE_SPACE_CODES.map((code) => `CHR(${code})`).join(' || ')
  const asSpaces = `TRANSLATE(${column}, ${unicodeSpaces}, REPEAT(' ', ${UNICODE_SPACE_CODES.length}))`
  return `LOWER(TRIM(REGEXP_REPLACE(${asSpaces}, '[[:space:]]+', ' ')))`
}

const normalized = (value: string): string => value.replace(/\s+/g, ' ').trim().toLowerCase()

// A key contact such as "Accounts Payable" with ap@company is a mailbox that several people share,
// or a test record. As a member it would merge the people behind it, so it never reaches CDP.
export function personContactCondition(emailColumn: string, nameColumn: string): string {
  const localParts = SHARED_MAILBOX_LOCAL_PARTS.map((part) => `'${part}'`).join(', ')
  const name = `REGEXP_REPLACE(${normalizedSql(nameColumn)}, ' +@.*$', '')`
  return `SPLIT_PART(${normalizedSql(emailColumn)}, '@', 1) NOT IN (${localParts})
    AND ${name} NOT IN (${PLACEHOLDER_NAMES.map((value) => `'${value}'`).join(', ')})
    AND NOT REGEXP_LIKE(${name}, '${FUNCTION_NAME_PATTERN}')`
}

// Mirrors personContactCondition step by step: a row that the query lets through must not be
// skipped here, because a skipped row keeps its export file from being cleaned.
export function isSharedContact(rawEmail: string, rawName: string): boolean {
  const localPart = normalized(rawEmail).split('@')[0]
  const name = normalized(rawName).replace(/ +@.*$/, '')
  return SHARED_LOCAL_PARTS.has(localPart) || FUNCTION_NAME_RE.test(name)
}
