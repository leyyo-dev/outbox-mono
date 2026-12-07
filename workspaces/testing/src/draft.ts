import { randomUUID } from 'node:crypto';
import type { OutboxDraft } from '@leyyo/outbox';

/**
 * A message to write into a store in a test: a new id, the target `fake`, the destination `a` and
 * the payload `1` unless given.
 */
export function outboxDraft(fields: Partial<OutboxDraft> = {}): OutboxDraft {
  return {
    id: randomUUID(),
    target: 'fake',
    connection: 'main',
    destination: 'a',
    payload: '1',
    orderKey: undefined,
    correlationId: undefined,
    ...fields,
  };
}
