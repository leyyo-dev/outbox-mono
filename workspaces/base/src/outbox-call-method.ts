// leyyo-define:literal
const ITEMS = ['POST', 'PUT', 'PATCH', 'DELETE'] as const;
/**
 * The methods of an HTTP call written into an outbox (`in(tx).call(...)`): the ones that change
 * something; uppercase, as HTTP writes them (RFC 9110).
 * @see RFC 9110 9.3
 */
export type OutboxCallMethod = (typeof ITEMS)[number];
/** The methods of an HTTP call written into an outbox. */
export const OutboxCallMethodItems: readonly [OutboxCallMethod, ...OutboxCallMethod[]] = ITEMS;
