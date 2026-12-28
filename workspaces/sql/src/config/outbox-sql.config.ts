import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/**
 * Where the SQL outboxes of the application keep their rows (`OUTBOX_SQL_*`), read on the first
 * use of a store, never when it is attached. The options of `OutboxSql.configure` win.
 */
@Config(FQN, { prefix: 'OUTBOX_SQL', onDemand: true })
export class OutboxSqlConfig {
  /**
   * `OUTBOX_SQL_TABLE`: the table of every SQL outbox whose setup names none; `leyyo_outbox` when
   * missing. Lowercase snake_case, at most 48 characters. A deploy that gives each application a
   * table of its own sets it here, without a change of the code (queue-291).
   */
  @Field('string | undefined')
  table?: string;
  /**
   * `OUTBOX_SQL_SERVICE`: the application's name in the rows; `systemInfo.serviceName` of
   * `@leyyo/core` (the package name without its scope) when missing. A relay claims only the
   * rows of its own name, so set it to the old name when the package is renamed while rows wait.
   */
  @Field('string | undefined')
  service?: string;
}
