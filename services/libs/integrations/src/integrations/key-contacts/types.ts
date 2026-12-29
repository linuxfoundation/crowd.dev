import { IActivityScoringGrid } from '@crowd/types'

export enum KeyContactsActivityType {
  ADDED_TO_KEY_CONTACT_ROLE = 'added-to-key-contact-role',
  REMOVED_FROM_KEY_CONTACT_ROLE = 'removed-from-key-contact-role',
}

export const KEY_CONTACTS_GRID: Record<KeyContactsActivityType, IActivityScoringGrid> = {
  [KeyContactsActivityType.ADDED_TO_KEY_CONTACT_ROLE]: { score: 1 },
  [KeyContactsActivityType.REMOVED_FROM_KEY_CONTACT_ROLE]: { score: 1 },
}
