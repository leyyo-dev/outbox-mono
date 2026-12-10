import { BaseError, DeveloperError, logger } from '@leyyo/core';
import type {
  OutboxDraft,
  OutboxRow,
  OutboxStats,
  OutboxStore,
  OutboxTransaction,
} from '@leyyo/outbox';
import type { SqlBase, SqlExecutor, SqlResult } from '@leyyo/sql';

const log = logger.named('leyyo.outbox.SqlStore');

/** The table of an outbox when its options name none. */
export const OUTBOX_SQL_TABLE = 'leyyo_outbox';

/** How a database writes what differs between them. */
interface SqlDialect {
  /** The placeholder of the parameter at `index` (from 1). */
  param(index: number): string;
  /** The time of the database in milliseconds since the epoch, so leases follow one clock. */
  readonly now: string;
  /** The statements that make the table and its indexes when they are missing. */
  create(table: string): readonly string[];
  /** A query on the catalog with a row when the table exists (`table` is a checked name). */
  exists(table: string): string;
}

/** The columns after the sequence, the same on every database but the payload's type. */
const COLUMNS = (payload: string): string =>
  [
    'id VARCHAR(36) NOT NULL UNIQUE',
    'outbox VARCHAR(63) NOT NULL',
    'target VARCHAR(63) NOT NULL',
    'connection VARCHAR(255) NOT NULL',
    'destination VARCHAR(255) NOT NULL',
    `payload ${payload} NOT NULL`,
    'order_key VARCHAR(255)',
    'correlation_id VARCHAR(255)',
    'created_at BIGINT NOT NULL',
    'attempts INTEGER NOT NULL DEFAULT 0',
    'retry_at BIGINT',
    'parked_at BIGINT',
    'failure VARCHAR(255)',
    'claimed_by VARCHAR(36)',
    'claimed_until BIGINT',
  ].join(', ');

/** The indexes of a round: due messages of an outbox in order, and the older ones of a key. */
const INDEXES = (table: string): readonly string[] => [
  `CREATE INDEX IF NOT EXISTS ix_${table}_outbox_seq ON ${table} (outbox, seq)`,
  `CREATE INDEX IF NOT EXISTS ix_${table}_outbox_order_key ON ${table} (outbox, order_key, seq)`,
];

/** The databases the outbox runs on, by the `tech` of their `@leyyo/sql` driver. */
const DIALECTS: Readonly<Record<string, SqlDialect>> = {
  postgres: {
    param: (index) => `$${String(index)}`,
    now: '(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT',
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, ${COLUMNS('TEXT')})`,
      ...INDEXES(table),
    ],
    exists: (table) => `SELECT 1 AS found WHERE to_regclass('${table}') IS NOT NULL`,
  },
  sqlite: {
    param: () => '?',
    now: "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq INTEGER PRIMARY KEY AUTOINCREMENT, ${COLUMNS('TEXT')})`,
      ...INDEXES(table),
    ],
    exists: (table) =>
      `SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = '${table}'`,
  },
  mysql: {
    param: () => '?',
    now: 'CAST(ROUND(UNIX_TIMESTAMP(NOW(3)) * 1000) AS SIGNED)',
    // MySQL has no `CREATE INDEX IF NOT EXISTS`: the indexes are part of the table.
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, ${COLUMNS('LONGTEXT')}, INDEX ix_${table}_outbox_seq (outbox, seq), INDEX ix_${table}_outbox_order_key (outbox, order_key, seq))`,
    ],
    exists: (table) =>
      `SELECT 1 AS found FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${table}'`,
  },
};

const TABLE = /^[a-z_][a-z0-9_]{0,47}$/;

/** What the store needs of a connection of `@leyyo/sql`, found by its name. */
type SqlSource = () => Promise<SqlBase>;

/**
 * The store of an outbox on a connection of `@leyyo/sql` (design section 6): a message is written
 * in the caller's transaction, so it is committed or rolled back with the caller's data. Several
 * outboxes may share one table; each row carries its outbox. Leases, retry times and the time a
 * message was written are the database's clock. A message of an order key is claimable only while
 * no older message of its key is in the table.
 * @internal
 */
export class OutboxSqlStore implements OutboxStore {
  private _dialect: SqlDialect | undefined;

  constructor(
    private readonly _outbox: string,
    private readonly _sqlName: string,
    private readonly _table: string,
    private readonly _source: SqlSource,
  ) {
    if (!TABLE.test(_table)) {
      throw new DeveloperError(
        'leyyo.outbox.sql.invalid-table',
        `The outbox table ${_table} is not lowercase snake_case`,
        {
          outbox: _outbox,
          table: _table,
          hint: 'The table name goes into the statements of the outbox as it is, so only lowercase letters, digits and _ are taken (at most 48).',
          fix: `Name a plain table: .configure({ sql: '${_sqlName}', table: '${OUTBOX_SQL_TABLE}' }).`,
        },
      );
    }
  }

  /**
   *
   */
  get name(): string {
    return `sql:${this._sqlName}`;
  }

  /**
   *
   */
  async open(): Promise<void> {
    await this._resolve();
  }

  /**
   *
   */
  async planSchema(): Promise<readonly string[]> {
    const { dialect } = await this._resolve();
    return dialect.create(this._table);
  }

  /** Whether the table exists, asked on the database's catalog (outbox-63). */
  async hasSchema(): Promise<boolean> {
    const { db, dialect } = await this._resolve();
    const answer: SqlResult = await db.execute(dialect.exists(this._table));
    return answer.rows.length > 0;
  }

  /**
   *
   */
  async applySchema(): Promise<void> {
    const { db, dialect } = await this._resolve();
    for (const statement of dialect.create(this._table)) {
      await db.execute(statement);
    }
  }

  /**
   *
   */
  async write(tx: OutboxTransaction | undefined, drafts: readonly OutboxDraft[]): Promise<void> {
    const { db, dialect } = await this._resolve();
    const executor = tx === undefined ? db : this._executorOf(db, tx);
    const p = (index: number): string => dialect.param(index);
    const params: unknown[] = [];
    const rows = drafts.map((draft) => {
      const start = params.length;
      params.push(
        draft.id,
        this._outbox,
        draft.target,
        draft.connection,
        draft.destination,
        draft.payload,
        draft.orderKey ?? null,
        draft.correlationId ?? null,
      );
      return `(${[1, 2, 3, 4, 5, 6, 7, 8].map((i) => p(start + i)).join(', ')}, ${dialect.now})`;
    });
    await executor.execute(
      `INSERT INTO ${this._table} (id, outbox, target, connection, destination, payload, order_key, correlation_id, created_at) VALUES ${rows.join(', ')}`,
      params,
    );
  }

  /**
   *
   */
  async claim(owner: string, limit: number, leaseMs: number): Promise<readonly OutboxRow[]> {
    const { db, dialect } = await this._resolve();
    const p = (index: number): string => dialect.param(index);
    const t = this._table;
    const now = dialect.now;
    const found = await db.execute(
      `SELECT o.id, o.target, o.connection, o.destination, o.payload, o.order_key, o.correlation_id, o.attempts FROM ${t} o WHERE o.outbox = ${p(1)} AND o.parked_at IS NULL AND (o.retry_at IS NULL OR o.retry_at <= ${now}) AND (o.claimed_until IS NULL OR o.claimed_until <= ${now}) AND (o.order_key IS NULL OR NOT EXISTS (SELECT 1 FROM ${t} b WHERE b.outbox = o.outbox AND b.order_key = o.order_key AND b.seq < o.seq)) ORDER BY o.seq LIMIT ${String(Math.max(1, Math.floor(limit)))}`,
      [this._outbox],
    );
    const claimed: OutboxRow[] = [];
    for (const raw of found.rows) {
      const id = String(raw['id']);
      const attempts = Number(raw['attempts'] ?? 0);
      const taken = await db
        .execute(
          `UPDATE ${t} SET claimed_by = ${p(1)}, claimed_until = ${now} + ${p(2)} WHERE id = ${p(3)} AND attempts = ${p(4)} AND parked_at IS NULL AND (retry_at IS NULL OR retry_at <= ${now}) AND (claimed_until IS NULL OR claimed_until <= ${now})`,
          [owner, Math.max(1, Math.floor(leaseMs)), id, attempts],
        )
        .catch(async (error: unknown) => {
          // The current update may have committed even if the driver lost its response.
          await this._releasePartialClaim(db, dialect, owner, [
            ...claimed.map((row) => row.id),
            id,
          ]);
          throw error;
        });
      if (taken.affected !== 1) {
        // Another relay changed the row after selection, or it is no longer due.
        continue;
      }
      claimed.push({
        id,
        target: String(raw['target']),
        connection: String(raw['connection']),
        destination: String(raw['destination']),
        payload: String(raw['payload']),
        orderKey: this._textOf(raw['order_key']),
        correlationId: this._textOf(raw['correlation_id']),
        attempts,
      });
    }
    return claimed;
  }

  private async _releasePartialClaim(
    db: SqlBase,
    dialect: SqlDialect,
    owner: string,
    ids: readonly string[],
  ): Promise<void> {
    const placeholders = ids.map((_id, index) => dialect.param(index + 2)).join(', ');
    try {
      await db.execute(
        `UPDATE ${this._table} SET claimed_by = NULL, claimed_until = NULL WHERE claimed_by = ${dialect.param(1)} AND id IN (${placeholders})`,
        [owner, ...ids],
      );
    } catch (e) {
      // If the database is still unavailable, these claims can be recovered after expiry.
      log.warn('a partial SQL outbox claim could not be released', BaseError.cast(e), {
        outbox: this._outbox,
        claims: ids.length,
      });
    }
  }

  /**
   *
   */
  async delete(id: string, owner: string): Promise<boolean> {
    const { db, dialect } = await this._resolve();
    const answer = await db.execute(
      `DELETE FROM ${this._table} WHERE id = ${dialect.param(1)} AND claimed_by = ${dialect.param(2)}`,
      [id, owner],
    );
    return answer.affected === 1;
  }

  /**
   *
   */
  async release(id: string, owner: string): Promise<void> {
    const { db, dialect } = await this._resolve();
    await db.execute(
      `UPDATE ${this._table} SET claimed_by = NULL, claimed_until = NULL WHERE id = ${dialect.param(1)} AND claimed_by = ${dialect.param(2)}`,
      [id, owner],
    );
  }

  /**
   *
   */
  async fail(
    id: string,
    owner: string,
    failure: { readonly attempts: number; readonly name: string; readonly retryAfterMs?: number },
  ): Promise<void> {
    const { db, dialect } = await this._resolve();
    const p = (index: number): string => dialect.param(index);
    const isParked = failure.retryAfterMs === undefined;
    const retryAt = isParked ? 'NULL' : `${dialect.now} + ${p(3)}`;
    const parkedAt = isParked ? dialect.now : 'NULL';
    const params: unknown[] = [failure.attempts, failure.name.slice(0, 255)];
    if (!isParked) {
      params.push(Math.max(0, Math.floor(failure.retryAfterMs ?? 0)));
    }
    const at = params.length;
    params.push(id, owner);
    await db.execute(
      `UPDATE ${this._table} SET attempts = ${p(1)}, failure = ${p(2)}, retry_at = ${retryAt}, parked_at = ${parkedAt}, claimed_by = NULL, claimed_until = NULL WHERE id = ${p(at + 1)} AND claimed_by = ${p(at + 2)}`,
      params,
    );
  }

  /**
   *
   */
  async stats(): Promise<OutboxStats> {
    const { db, dialect } = await this._resolve();
    const answer: SqlResult = await db.execute(
      `SELECT COUNT(*) AS total, SUM(CASE WHEN parked_at IS NULL THEN 0 ELSE 1 END) AS parked FROM ${this._table} WHERE outbox = ${dialect.param(1)}`,
      [this._outbox],
    );
    const row = answer.rows[0] ?? {};
    const total = Number(row['total'] ?? 0);
    const parked = Number(row['parked'] ?? 0);
    return { backlog: total - parked, parked };
  }

  /** The connection and its dialect, checked once. */
  private async _resolve(): Promise<{ db: SqlBase; dialect: SqlDialect }> {
    const db = await this._source();
    this._dialect ??= this._dialectOf(db.tech);
    return { db, dialect: this._dialect };
  }

  /**
   * The live transaction of the configured connection that `tx` names: a transaction of it, or the
   * connection itself inside its current transaction. Never opens one or borrows a connection.
   */
  private _executorOf(db: SqlBase, tx: OutboxTransaction): SqlExecutor {
    const active = db.activeTransaction(tx);
    if (active !== undefined) {
      return active;
    }
    throw new DeveloperError(
      'leyyo.outbox.sql.invalid-transaction',
      `The outbox ${this._outbox} needs the active transaction of SQL connection ${this._sqlName}`,
      {
        outbox: this._outbox,
        sql: this._sqlName,
        fix: `Pass the tx of sqls.get('${this._sqlName}').transaction(async (tx) => ...), or pass that connection inside its @Transactional method.`,
      },
    );
  }

  private _dialectOf(tech: string): SqlDialect {
    const dialect = DIALECTS[tech];
    if (dialect === undefined) {
      throw new DeveloperError(
        'leyyo.outbox.sql.unsupported',
        `The SQL outbox does not run on ${tech} yet`,
        {
          outbox: this._outbox,
          sql: this._sqlName,
          tech,
          hint: `The outbox writes its own statements; it knows ${Object.keys(DIALECTS).join(', ')}.`,
          fix: 'Name a SQL connection of PostgreSQL, MySQL or SQLite.',
        },
      );
    }
    return dialect;
  }

  private _textOf(value: unknown): string | undefined {
    if (typeof value === 'string') {
      return value;
    }
    return typeof value === 'number' || typeof value === 'bigint' ? String(value) : undefined;
  }
}
