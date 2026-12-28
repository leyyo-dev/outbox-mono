import { Field, Settings } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * The defaults of the outbox relays; changeable while the application runs:
 * `{ "leyyo.outbox.OutboxSettings": { "batchSize": 200 } }`. The options of an outbox's setup win.
 */
@Settings(FQN)
export class OutboxSettings {
  /** Messages per round. */
  @Field('leyyo.core.Integer')
  batchSize = 100;
  /** The wait after a round that found less than a batch, in milliseconds. */
  @Field('leyyo.core.Integer')
  intervalMs = 1000;
  /** The failures of a message before it is parked. */
  @Field('leyyo.core.Integer')
  maxAttempts = 10;
  /** The first wait before a failed message is tried again, in milliseconds; doubled per failure up to 5 minutes. */
  @Field('leyyo.core.Integer')
  retryMs = 1000;
  /** How long a relay holds a message it sends, in milliseconds. */
  @Field('leyyo.core.Integer')
  leaseMs = 60_000;
}
