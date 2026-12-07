import { DeveloperError } from '@leyyo/core';
import { outboxes, type Outbox, type OutboxAttachOptions } from '@leyyo/outbox';
import { OUTBOX_SQL_TABLE, OutboxSqlStore } from './sql-store.ts';

/** Where an outbox keeps its messages on `@leyyo/sql`, and the tuning of its relay. */
export interface OutboxSqlOptions extends Omit<OutboxAttachOptions, 'memory'> {
  /** The SQL connection of `@leyyo/sql` whose transactions carry the messages (`sqls.get(sql)`). */
  readonly sql: string;
  /** The table; `leyyo_outbox` when missing. Lowercase snake_case; several outboxes may share it. */
  readonly table?: string;
}

/**
 * The setup of an outbox on `@leyyo/sql`:
 * `OutboxSql.create('orders').configure({ sql: 'main' }).attach()`; then
 * `outboxes.get('orders').in(tx).publish(...)` writes in a transaction of that connection.
 */
export class OutboxSql {
  private _options: OutboxSqlOptions | undefined;

  private constructor(private readonly _name: string) {}

  /** Starts the setup of the outbox of a name (`main` by default). */
  static create(name = 'main'): OutboxSql {
    return new OutboxSql(name);
  }

  /**
   * Names the SQL connection, the table and the tuning of the relay.
   * @throws {DeveloperError} `leyyo.outbox.sql.configured` when called twice.
   */
  configure(options: OutboxSqlOptions): this {
    if (this._options !== undefined) {
      throw new DeveloperError(
        'leyyo.outbox.sql.configured',
        `The outbox ${this._name} is configured`,
        {
          outbox: this._name,
          fix: 'Call configure once per setup.',
        },
      );
    }
    this._options = options;
    return this;
  }

  /**
   * Adds the outbox to `outboxes`; its store opens with the application.
   * @throws {DeveloperError} `leyyo.outbox.sql.not-configured` without `configure`, and the errors
   * of `outboxes.attach`.
   */
  attach(): Outbox {
    const options = this._options;
    if (options === undefined) {
      throw new DeveloperError(
        'leyyo.outbox.sql.not-configured',
        `The outbox ${this._name} names no SQL connection`,
        {
          outbox: this._name,
          fix: `OutboxSql.create('${this._name}').configure({ sql: 'main' }).attach()`,
        },
      );
    }
    const { sql, table = OUTBOX_SQL_TABLE, ...relay } = options;
    const store = new OutboxSqlStore(this._name, sql, table, async () => {
      // `@leyyo/sql` is a peer: loaded when the store first runs, as the queue's outbox does.
      const { sqls } = await import('@leyyo/sql');
      return sqls.get(sql);
    });
    return outboxes.attach(this._name, store, relay);
  }
}
