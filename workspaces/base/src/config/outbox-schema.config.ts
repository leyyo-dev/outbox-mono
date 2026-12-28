import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/** Whether the tables of the outboxes are made when the application starts (`OUTBOX_SCHEMA_*`). */
@Config(FQN, { prefix: 'OUTBOX_SCHEMA', onDemand: true })
export class OutboxSchemaConfig {
  /**
   * `OUTBOX_SCHEMA_ON_START`: makes the table of every outbox store at the start, for the outbox
   * alone; without it `SCHEMA_ON_START` of `@leyyo/core` decides for every package
   * (`schemaSteps.isOnStart`): on by default in `development` and `test`, off in `staging` and
   * `production`, where the deploy step `leyyo run core.schema` makes it (its step `outbox`).
   */
  @Field('boolean | undefined')
  onStart?: boolean;
}
