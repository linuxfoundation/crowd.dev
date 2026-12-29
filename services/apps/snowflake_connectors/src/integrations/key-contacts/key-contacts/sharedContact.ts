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

const MAILBOX_NAME_WORDS = [
  'accounting',
  'billing',
  'invoice',
  'invoices',
  'invoicing',
  'payable',
  'payables',
  'procurement',
  'purchasing',
  'receivable',
  'receivables',
]

const TEST_EMAIL_DOMAINS = ['company.com', 'domain.com', 'email.com', 'test.org', 'teststage.com']
const TEST_EMAIL_DOMAIN_SUFFIX = '.invalid'
const TAGGED_TEST_EMAIL_DOMAIN = 'linuxfoundation.org'

const NAME_WORDS = FUNCTION_NAME_WORDS.join('|')
const MAILBOX_WORDS = MAILBOX_NAME_WORDS.join('|')
const MAILBOX_NAME_PATTERN = `(.*[^a-z])?((${MAILBOX_WORDS})([^a-z].*)?|(team|office)[^a-z]*)`
const MAILBOX_NAME_RE = new RegExp(
  `(?:^|[^a-z])(?:(?:${MAILBOX_WORDS})(?:[^a-z]|$)|(?:team|office)[^a-z]*$)`,
)
const FUNCTION_NAME_PATTERN = `[][ ,.&()_-]*(${NAME_WORDS})([][ ,.&()_-]+(${NAME_WORDS}))*[][ ,.&()_-]*`
const FUNCTION_NAME_RE = new RegExp(
  `^[\\] ,.&()_[-]*(?:${NAME_WORDS})(?:[\\] ,.&()_[-]+(?:${NAME_WORDS}))*[\\] ,.&()_[-]*$`,
)
const PLACEHOLDER_NAMES = ['', ...PLACEHOLDER_IDENTITY_VALUES]

const SHARED_LOCAL_PARTS = new Set(SHARED_MAILBOX_LOCAL_PARTS)
const TEST_DOMAINS = new Set(TEST_EMAIL_DOMAINS)

const UNICODE_SPACE_CODES = [
  0x00a0, 0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009,
  0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff,
]

// Same whitespace as `\s` and `trim()` in the transformer, which Snowflake TRIM and [[:space:]] lack
export const normalizedSql = (column: string): string => {
  const unicodeSpaces = UNICODE_SPACE_CODES.map((code) => `CHR(${code})`).join(' || ')
  const asSpaces = `TRANSLATE(${column}, ${unicodeSpaces}, REPEAT(' ', ${UNICODE_SPACE_CODES.length}))`
  return `LOWER(TRIM(REGEXP_REPLACE(${asSpaces}, '[[:space:]]+', ' ')))`
}

const normalized = (value: string): string => value.replace(/\s+/g, ' ').trim().toLowerCase()

// A key contact such as "Accounts Payable" with ap@company is a mailbox that several people share,
// or a test record. As a member it would merge the people behind it, so it never reaches CDP.
export function personContactCondition(emailColumn: string, nameColumn: string): string {
  const localParts = SHARED_MAILBOX_LOCAL_PARTS.map((part) => `'${part}'`).join(', ')
  const testDomains = TEST_EMAIL_DOMAINS.map((domain) => `'${domain}'`).join(', ')
  const email = normalizedSql(emailColumn)
  const localPart = `SPLIT_PART(${email}, '@', 1)`
  const domain = `SPLIT_PART(${email}, '@', 2)`
  const name = `REGEXP_REPLACE(${normalizedSql(nameColumn)}, ' +@.*$', '')`
  return `${localPart} NOT IN (${localParts})
    AND ${domain} NOT IN (${testDomains})
    AND NOT ENDSWITH(${domain}, '${TEST_EMAIL_DOMAIN_SUFFIX}')
    AND NOT (${domain} = '${TAGGED_TEST_EMAIL_DOMAIN}' AND CONTAINS(${localPart}, '+'))
    AND ${name} NOT IN (${PLACEHOLDER_NAMES.map((value) => `'${value}'`).join(', ')})
    AND NOT REGEXP_LIKE(${name}, '${FUNCTION_NAME_PATTERN}')
    AND NOT REGEXP_LIKE(${name}, '${MAILBOX_NAME_PATTERN}')`
}

// Mirrors personContactCondition step by step: a row that the query lets through must not be
// skipped here, because a skipped row keeps its export file from being cleaned.
export function isSharedContact(rawEmail: string, rawName: string): boolean {
  const [localPart, domain = ''] = normalized(rawEmail).split('@')
  const name = normalized(rawName).replace(/ +@.*$/, '')
  return (
    SHARED_LOCAL_PARTS.has(localPart) ||
    TEST_DOMAINS.has(domain) ||
    domain.endsWith(TEST_EMAIL_DOMAIN_SUFFIX) ||
    (domain === TAGGED_TEST_EMAIL_DOMAIN && localPart.includes('+')) ||
    FUNCTION_NAME_RE.test(name) ||
    MAILBOX_NAME_RE.test(name)
  )
}
