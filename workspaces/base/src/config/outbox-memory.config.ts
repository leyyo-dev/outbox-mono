import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/** The exception that lets a memory outbox run outside `development` and `test` (`OUTBOX_MEMORY_*`). */
@Config(FQN, { prefix: 'OUTBOX_MEMORY', onDemand: true })
export class OutboxMemoryConfig {
  /**
   * `OUTBOX_MEMORY_REASON`: why a memory outbox is fine in this environment (a demo, a preview
   * deploy, messages that may be lost on an edge host). A memory outbox loses what it holds when
   * the pod dies and, under `isolateBackgroundWorkHost`, when the isolate ends before a tick;
   * without a reason it refuses to start outside `development` and `test`.
   */
  @Field('string | undefined')
  reason?: string;
}
