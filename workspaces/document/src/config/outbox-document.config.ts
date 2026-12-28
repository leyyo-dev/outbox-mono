import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/**
 * Where the document outboxes of the application keep their messages (`OUTBOX_DOCUMENT_*`), read
 * on the first use of a store, never when it is attached. The options of
 * `OutboxDocument.configure` win.
 */
@Config(FQN, { prefix: 'OUTBOX_DOCUMENT', onDemand: true })
export class OutboxDocumentConfig {
  /**
   * `OUTBOX_DOCUMENT_COLLECTION`: the collection of every document outbox whose setup names none;
   * `leyyo_outbox` when missing. Lowercase snake_case, at most 48 characters. A deploy that gives
   * each application a collection of its own sets it here, without a change of the code.
   */
  @Field('string | undefined')
  collection?: string;
  /**
   * `OUTBOX_DOCUMENT_SERVICE`: the application's name in the documents; `systemInfo.serviceName`
   * of `@leyyo/core` (the package name without its scope) when missing. A relay claims only the
   * documents of its own name, so set it to the old name when the package is renamed while
   * messages wait.
   */
  @Field('string | undefined')
  service?: string;
}
