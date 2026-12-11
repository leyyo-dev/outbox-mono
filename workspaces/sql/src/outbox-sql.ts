import { config, DeveloperError, systemInfo } from '@leyyo/core';
import { outboxes, type Outbox, type OutboxAttachOptions } from '@leyyo/outbox';
import { OutboxSqlConfig } from './config/outbox-sql.config.ts';
import { OUTBOX_SQL_TABLE, OutboxSqlStore } from './sql-store.ts';

/** Where an outbox keeps its messages on `@leyyo/sql`, and the tuning of its relay. */
export interface OutboxSqlOptions extends Omit<OutboxAttachOptions, 'memory'> {
  /** The SQL connection of `@leyyo/sql` whose transactions carry the messages (`sqls.get(sql)`). */
  readonly sql: string;
  /**
   * The table; `OUTBOX_SQL_TABLE`, else `leyyo_outbox`. Lowercase snake_case; several outboxes and
   * several applications may share it (each relay claims only its own application's rows).
   */
  readonly table?: string;
  /**
   * The application's name in the rows; `OUTBOX_SQL_SERVICE`, else `systemInfo.serviceName` of
   * `@leyyo/core`. A relay claims only the rows of this name (queue-291).
   */
  readonly service?: string;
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
    const { sql, table, service, ...relay } = options;
    let resolvedService: string | undefined;
    const store = new OutboxSqlStore(
      this._name,
      sql,
      // Checked at once when the code names it; the config is read at the store's first use,
      // since it is not loaded yet when the outbox is attached.
      table ?? (() => config.get(OutboxSqlConfig).table ?? OUTBOX_SQL_TABLE),
      async () => {
        // `@leyyo/sql` is a peer: loaded when the store first runs, as the queue's outbox does.
        const { sqls } = await import('@leyyo/sql');
        return sqls.get(sql);
      },
      // Read once, on the first write or claim.
      () =>
        (resolvedService ??=
          service ?? config.get(OutboxSqlConfig).service ?? systemInfo.serviceName ?? ''),
    );
    return outboxes.attach(this._name, store, relay);
  }
}
