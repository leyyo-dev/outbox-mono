import { backgroundWork, BaseError, DeveloperError, logger, systemInfo } from '@leyyo/core';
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
  /** A query on the catalog with a row when the table has the column `service` (queue-291). */
  hasService(table: string): string;
  /**
   * Whether a write notifies the relays of the other pods in its transaction (`NOTIFY` on the
   * channel of the table, delivered at the commit) and the relays listen (outbox-64); the others
   * poll at `OutboxSettings.intervalMs`.
   */
  readonly canNotify: boolean;
  /** The clause that keeps the first `count` rows of an ordered query. */
  limit(count: number): string;
  /** The statement that adds the column `service` to a table made before it (queue-291). */
  addService(table: string): string;
  /**
   * The stored form of the application's name; Oracle keeps an empty string as `NULL`, so an empty
   * name is a single space there.
   */
  serviceOf?(service: string): string;
  /** Whether one `INSERT` takes several rows; Oracle before 23ai takes one, so they go as a batch. */
  readonly hasMultiRowInsert: boolean;
}

/**
 * The listening of a connection that pushes: `listen` of `SqlPostgres` (`@leyyo/sql-postgres`),
 * found on the connection rather than imported, since the driver is the application's choice.
 */
interface SqlListening {
  listen(
    channel: string,
    onMessage: (payload: string) => void,
    options?: { readonly onLost?: (error: BaseError) => void },
  ): Promise<{ stop(): Promise<void> }>;
}

/** The first wait before a lost or refused `LISTEN` is tried again; it doubles up to the most. */
const LISTEN_RETRY_MS = 1_000;
const LISTEN_RETRY_MAX_MS = 30_000;

/**
 * The column of the application that wrote a row (queue-291), added to a table made before it.
 * Rows that were in the table then get an empty name.
 */
const ADD_SERVICE = (table: string): string =>
  `ALTER TABLE ${table} ADD COLUMN service VARCHAR(255) DEFAULT '' NOT NULL`;

/** The types of the columns that differ between databases. */
interface ColumnTypes {
  /** The type of the payload, a text of any length. */
  readonly payload: string;
  /** The type of the times and the sequence, a 64-bit integer. */
  readonly bigint: string;
  /** The default of `service`: an empty string, a space on Oracle. */
  readonly noService: string;
}

const STANDARD_TYPES = { bigint: 'BIGINT', noService: "''" };

/**
 * The columns after the sequence, the same on every database but their types. `DEFAULT` comes
 * before `NOT NULL`, the order Oracle needs.
 */
const COLUMNS = (types: ColumnTypes): string =>
  [
    'id VARCHAR(36) NOT NULL UNIQUE',
    'outbox VARCHAR(63) NOT NULL',
    `service VARCHAR(255) DEFAULT ${types.noService} NOT NULL`,
    'target VARCHAR(63) NOT NULL',
    'connection VARCHAR(255) NOT NULL',
    'destination VARCHAR(255) NOT NULL',
    `payload ${types.payload} NOT NULL`,
    'order_key VARCHAR(255)',
    'correlation_id VARCHAR(255)',
    `created_at ${types.bigint} NOT NULL`,
    'attempts INTEGER DEFAULT 0 NOT NULL',
    `retry_at ${types.bigint}`,
    `parked_at ${types.bigint}`,
    'failure VARCHAR(255)',
    'claimed_by VARCHAR(36)',
    `claimed_until ${types.bigint}`,
  ].join(', ');

/** The milliseconds of an interval of Oracle (`SYS_EXTRACT_UTC(SYSTIMESTAMP)` since the epoch). */
const ORACLE_SINCE_EPOCH = "(SYS_EXTRACT_UTC(SYSTIMESTAMP) - TIMESTAMP '1970-01-01 00:00:00')";

/**
 * Runs a statement of Oracle unless what it makes exists already (ORA-00955: the name is taken;
 * ORA-01408: the columns have an index); Oracle before 23ai has no `IF NOT EXISTS`.
 */
const ORACLE_UNLESS_EXISTS = (statement: string): string =>
  `BEGIN EXECUTE IMMEDIATE '${statement.replace(/'/g, "''")}'; EXCEPTION WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -1408) THEN RAISE; END IF; END;`;

/** A statement of SQL Server run only when `missing` (a condition on its catalog) holds. */
const MSSQL_IF = (missing: string, statement: string): string => `IF ${missing} ${statement}`;

/**
 * The indexes of a round: due messages of an outbox of an application in order, and the older ones
 * of a key.
 */
const INDEXES = (table: string): readonly string[] => [
  `CREATE INDEX IF NOT EXISTS ${INDEX_DEFS(table)[0]}`,
  `CREATE INDEX IF NOT EXISTS ${INDEX_DEFS(table)[1]}`,
];

/** The two indexes as `name ON table (columns)`. */
const INDEX_DEFS = (table: string): readonly [string, string] => [
  `ix_${table}_outbox_seq ON ${table} (outbox, service, seq)`,
  `ix_${table}_outbox_order_key ON ${table} (outbox, service, order_key, seq)`,
];

/** The databases the outbox runs on, by the `tech` of their `@leyyo/sql` driver. */
const DIALECTS: Readonly<Record<string, SqlDialect>> = {
  postgres: {
    param: (index) => `$${String(index)}`,
    now: '(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT',
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, ${COLUMNS({ ...STANDARD_TYPES, payload: 'TEXT' })})`,
      ...INDEXES(table),
    ],
    exists: (table) => `SELECT 1 AS found WHERE to_regclass('${table}') IS NOT NULL`,
    hasService: (table) =>
      `SELECT 1 AS found FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = '${table}' AND column_name = 'service'`,
    canNotify: true,
    limit: (count) => `LIMIT ${String(count)}`,
    addService: ADD_SERVICE,
    hasMultiRowInsert: true,
  },
  sqlite: {
    param: () => '?',
    now: "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq INTEGER PRIMARY KEY AUTOINCREMENT, ${COLUMNS({ ...STANDARD_TYPES, payload: 'TEXT' })})`,
      ...INDEXES(table),
    ],
    exists: (table) =>
      `SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = '${table}'`,
    hasService: (table) =>
      `SELECT 1 AS found FROM pragma_table_info('${table}') WHERE name = 'service'`,
    canNotify: false,
    limit: (count) => `LIMIT ${String(count)}`,
    addService: ADD_SERVICE,
    hasMultiRowInsert: true,
  },
  mysql: {
    param: () => '?',
    now: 'CAST(ROUND(UNIX_TIMESTAMP(NOW(3)) * 1000) AS SIGNED)',
    // MySQL has no `CREATE INDEX IF NOT EXISTS`: the indexes are part of the table.
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (seq BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, ${COLUMNS({ ...STANDARD_TYPES, payload: 'LONGTEXT' })}, INDEX ix_${table}_outbox_seq (outbox, service, seq), INDEX ix_${table}_outbox_order_key (outbox, service, order_key, seq))`,
    ],
    exists: (table) =>
      `SELECT 1 AS found FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${table}'`,
    hasService: (table) =>
      `SELECT 1 AS found FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${table}' AND COLUMN_NAME = 'service'`,
    canNotify: false,
    limit: (count) => `LIMIT ${String(count)}`,
    addService: ADD_SERVICE,
    hasMultiRowInsert: true,
  },
  mssql: {
    // An array of parameters binds `@p0`, `@p1`, ... (`@leyyo/sql-mssql`).
    param: (index) => `@p${String(index - 1)}`,
    now: "DATEDIFF_BIG(MILLISECOND, '1970-01-01', SYSUTCDATETIME())",
    create: (table) => [
      MSSQL_IF(
        `OBJECT_ID(N'${table}', N'U') IS NULL`,
        `CREATE TABLE ${table} (seq BIGINT IDENTITY(1,1) PRIMARY KEY, ${COLUMNS({ ...STANDARD_TYPES, payload: 'NVARCHAR(MAX)' })})`,
      ),
      ...INDEX_DEFS(table).map((def) =>
        MSSQL_IF(
          `NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'${table}') AND name = N'${def.split(' ')[0] ?? ''}')`,
          `CREATE INDEX ${def}`,
        ),
      ),
    ],
    exists: (table) => `SELECT 1 AS found WHERE OBJECT_ID(N'${table}', N'U') IS NOT NULL`,
    hasService: (table) =>
      `SELECT 1 AS found FROM sys.columns WHERE object_id = OBJECT_ID(N'${table}') AND name = 'service'`,
    canNotify: false,
    // SQL Server keeps the first rows with OFFSET and FETCH after the ORDER BY.
    limit: (count) => `OFFSET 0 ROWS FETCH NEXT ${String(count)} ROWS ONLY`,
    addService: (table) => `ALTER TABLE ${table} ADD service VARCHAR(255) DEFAULT '' NOT NULL`,
    hasMultiRowInsert: true,
  },
  oracle: {
    param: (index) => `:${String(index)}`,
    now: `(EXTRACT(DAY FROM ${ORACLE_SINCE_EPOCH}) * 86400000 + EXTRACT(HOUR FROM ${ORACLE_SINCE_EPOCH}) * 3600000 + EXTRACT(MINUTE FROM ${ORACLE_SINCE_EPOCH}) * 60000 + FLOOR(EXTRACT(SECOND FROM ${ORACLE_SINCE_EPOCH}) * 1000))`,
    create: (table) => [
      ORACLE_UNLESS_EXISTS(
        `CREATE TABLE ${table} (seq NUMBER(19) GENERATED ALWAYS AS IDENTITY PRIMARY KEY, ${COLUMNS({ payload: 'CLOB', bigint: 'NUMBER(19)', noService: "' '" })})`,
      ),
      ...INDEX_DEFS(table).map((def) => ORACLE_UNLESS_EXISTS(`CREATE INDEX ${def}`)),
    ],
    exists: (table) => `SELECT 1 AS found FROM user_tables WHERE table_name = UPPER('${table}')`,
    hasService: (table) =>
      `SELECT 1 AS found FROM user_tab_columns WHERE table_name = UPPER('${table}') AND column_name = 'SERVICE'`,
    canNotify: false,
    limit: (count) => `FETCH FIRST ${String(count)} ROWS ONLY`,
    addService: (table) => `ALTER TABLE ${table} ADD (service VARCHAR2(255) DEFAULT ' ' NOT NULL)`,
    serviceOf: (service) => (service === '' ? ' ' : service),
    hasMultiRowInsert: false,
  },
};

const TABLE = /^[a-z_][a-z0-9_]{0,47}$/;

/** What the store needs of a connection of `@leyyo/sql`, found by its name. */
type SqlSource = () => Promise<SqlBase>;

/** The application's name in the rows: `systemInfo.serviceName` of `@leyyo/core` by default. */
type ServiceSource = () => string;

const SERVICE_OF_PROCESS: ServiceSource = () => systemInfo.serviceName ?? '';

/**
 * The store of an outbox on a connection of `@leyyo/sql` (design section 6): a message is written
 * in the caller's transaction, so it is committed or rolled back with the caller's data. Several
 * outboxes may share one table; each row carries its outbox and the application that wrote it
 * (`service`, queue-291), and a relay claims only the rows of its own application, so two
 * applications on one database never send each other's messages. Leases, retry times and the time
 * a message was written are the database's clock. A message of an order key is claimable only
 * while every older message of its key and application is due and taken by the same claim
 * (outbox-89), so one claim takes the due messages of a key in order.
 * @internal
 */
export class OutboxSqlStore implements OutboxStore {
  private _dialect: SqlDialect | undefined;
  private _tableName: string | undefined;
  private readonly _tableSource: () => string;

  /**
   * @param _outbox The name of the outbox.
   * @param _sqlName The name of the connection in `sqls`.
   * @param table The table, or a function that gives it on first use (read from the config,
   * which is not loaded yet when the outbox is attached).
   * @param _source Gives the connection.
   * @param _service The name of the application in the rows, asked at every write and claim.
   * @throws {DeveloperError} `leyyo.outbox.sql.invalid-table` for a table name given as a string
   * that is not lowercase snake_case; a table of a function is checked at its first use.
   */
  constructor(
    private readonly _outbox: string,
    private readonly _sqlName: string,
    table: string | (() => string),
    private readonly _source: SqlSource,
    private readonly _service: ServiceSource = SERVICE_OF_PROCESS,
  ) {
    if (typeof table === 'string') {
      this._tableName = this._checked(table);
      this._tableSource = () => table;
    } else {
      this._tableSource = table;
    }
  }

  /** The table, checked once on its first use. */
  private get _table(): string {
    this._tableName ??= this._checked(this._tableSource());
    return this._tableName;
  }

  private _checked(table: string): string {
    if (!TABLE.test(table)) {
      throw new DeveloperError(
        'leyyo.outbox.sql.invalid-table',
        `The outbox table ${table} is not lowercase snake_case`,
        {
          outbox: this._outbox,
          table,
          hint: 'The table name goes into the statements of the outbox as it is, so only lowercase letters, digits and _ are taken (at most 48).',
          fix: `Name a plain table: .configure({ sql: '${this._sqlName}', table: '${OUTBOX_SQL_TABLE}' }) or OUTBOX_SQL_TABLE=${OUTBOX_SQL_TABLE}.`,
        },
      );
    }
    return table;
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
    // Only what is missing: a dry run on a database with the table says it is up to date.
    if (!(await this._hasTable())) {
      return dialect.create(this._table);
    }
    return (await this._hasService()) ? [] : [dialect.addService(this._table)];
  }

  /**
   * Whether the table exists with the column `service`, asked on the database's catalog
   * (outbox-63); a table made before the column counts as missing, so the start names the schema
   * step that adds it.
   */
  async hasSchema(): Promise<boolean> {
    return (await this._hasTable()) && (await this._hasService());
  }

  /**
   * Makes the table, or adds the column `service` to a table made before it. The column goes in
   * first: the indexes of `create` name it. An index of an older table keeps its old columns
   * (`CREATE INDEX IF NOT EXISTS` leaves it), which only slows a claim.
   */
  async applySchema(): Promise<void> {
    const { db, dialect } = await this._resolve();
    if ((await this._hasTable()) && !(await this._hasService())) {
      try {
        await db.execute(dialect.addService(this._table));
      } catch (e) {
        // Another pod added it at the same moment: the column is there, which is all that counts.
        if (!(await this._hasService())) {
          throw e;
        }
      }
    }
    for (const statement of dialect.create(this._table)) {
      await db.execute(statement);
    }
  }

  private async _hasTable(): Promise<boolean> {
    const { db, dialect } = await this._resolve();
    const answer: SqlResult = await db.execute(dialect.exists(this._table));
    return answer.rows.length > 0;
  }

  private async _hasService(): Promise<boolean> {
    const { db, dialect } = await this._resolve();
    const answer: SqlResult = await db.execute(dialect.hasService(this._table));
    return answer.rows.length > 0;
  }

  /**
   *
   */
  async write(tx: OutboxTransaction | undefined, drafts: readonly OutboxDraft[]): Promise<void> {
    const { db, dialect } = await this._resolve();
    const executor = tx === undefined ? db : this._executorOf(db, tx);
    const p = (index: number): string => dialect.param(index);
    const params: unknown[] = [];
    const service = this._serviceIn(dialect);
    const columns =
      'id, outbox, service, target, connection, destination, payload, order_key, correlation_id, created_at';
    if (!dialect.hasMultiRowInsert) {
      const one = `INSERT INTO ${this._table} (${columns}) VALUES (${[1, 2, 3, 4, 5, 6, 7, 8, 9].map(p).join(', ')}, ${dialect.now})`;
      await executor.batch(
        one,
        drafts.map((draft) => [
          draft.id,
          this._outbox,
          service,
          draft.target,
          draft.connection,
          draft.destination,
          draft.payload,
          draft.orderKey ?? null,
          draft.correlationId ?? null,
        ]),
      );
      return;
    }
    const rows = drafts.map((draft) => {
      const start = params.length;
      params.push(
        draft.id,
        this._outbox,
        service,
        draft.target,
        draft.connection,
        draft.destination,
        draft.payload,
        draft.orderKey ?? null,
        draft.correlationId ?? null,
      );
      return `(${[1, 2, 3, 4, 5, 6, 7, 8, 9].map((i) => p(start + i)).join(', ')}, ${dialect.now})`;
    });
    const insert = `INSERT INTO ${this._table} (${columns}) VALUES ${rows.join(', ')}`;
    if (!dialect.canNotify) {
      await executor.execute(insert, params);
      return;
    }
    // One statement: the NOTIFY is part of the caller's transaction, so the relays of the other
    // pods hear of it at the commit and never of a rollback (outbox-64). PostgreSQL folds the same
    // notification of one transaction into one.
    const at = params.length;
    params.push(this._table, this._signalOf(service));
    await executor.execute(
      `WITH written AS (${insert}) SELECT pg_notify(${p(at + 1)}, ${p(at + 2)})`,
      params,
    );
  }

  /**
   * Wakes the relay when a message of this outbox and application is committed on any pod
   * (outbox-64): on PostgreSQL a `LISTEN` on the channel of the table, on a client of the pool held
   * for it; on the other databases nothing, and the relay polls. A lost or refused `LISTEN` is
   * tried again through `backgroundWork`, waiting 1 s and doubling up to 30 s, and wakes the relay
   * once it listens again, for what was committed meanwhile. The answer stops it and gives the
   * client back.
   */
  listen(wake: () => void): () => Promise<void> {
    let isStopped = false;
    let listener: { stop(): Promise<void> } | undefined;
    let stopRetry: (() => void) | undefined;
    let pending: Promise<void> | undefined;
    let retryMs = LISTEN_RETRY_MS;
    let isAgain = false;
    const retry = (): void => {
      if (isStopped) {
        return;
      }
      const waitMs = retryMs;
      retryMs = Math.min(retryMs * 2, LISTEN_RETRY_MAX_MS);
      stopRetry = backgroundWork.retryLater('leyyo.outbox.OutboxSqlStore.listen', waitMs, () =>
        attempt(),
      );
    };
    const attempt = (): Promise<void> => {
      stopRetry = undefined;
      const work = this._listenOnce(wake, () => {
        listener = undefined;
        if (!isStopped) {
          log.warn('the SQL outbox lost its LISTEN; the relay polls until it listens again', {
            outbox: this._outbox,
          });
          isAgain = true;
          retry();
        }
      })
        .then(async (found) => {
          if (found === undefined) {
            return;
          }
          if (isStopped) {
            await found.stop();
            return;
          }
          listener = found;
          retryMs = LISTEN_RETRY_MS;
          if (isAgain) {
            wake();
          }
        })
        .catch((e: unknown) => {
          if (!isStopped) {
            log.warn('the SQL outbox could not LISTEN; the relay polls', BaseError.cast(e), {
              outbox: this._outbox,
            });
            isAgain = true;
            retry();
          }
        });
      pending = work;
      return work;
    };
    backgroundWork.defer(attempt());
    return async () => {
      isStopped = true;
      stopRetry?.();
      stopRetry = undefined;
      await pending;
      const current = listener;
      listener = undefined;
      await current?.stop();
    };
  }

  /**
   * One `LISTEN` on the connection, or `undefined` where the database or its driver has none.
   * Wakes on a signal of this outbox and application; a signal it cannot read wakes too.
   */
  private async _listenOnce(
    wake: () => void,
    onLost: () => void,
  ): Promise<{ stop(): Promise<void> } | undefined> {
    const { db, dialect } = await this._resolve();
    if (!dialect.canNotify) {
      return undefined;
    }
    const listening = db as unknown as Partial<SqlListening>;
    if (typeof listening.listen !== 'function') {
      log.info('the SQL driver cannot LISTEN; the relay polls', {
        outbox: this._outbox,
        sql: this._sqlName,
      });
      return undefined;
    }
    const own = this._signalOf(this._service());
    return listening.listen.call(
      db,
      this._table,
      (payload) => {
        if (payload === own || !this._isSignal(payload)) {
          wake();
        }
      },
      { onLost },
    );
  }

  /** The payload of the `NOTIFY` of a write: the outbox and the application, as JSON. */
  private _signalOf(service: string): string {
    return JSON.stringify([this._outbox, service]);
  }

  /** Whether a payload is a signal of this store's form (of another outbox or application). */
  private _isSignal(payload: string): boolean {
    try {
      const value: unknown = JSON.parse(payload);
      return Array.isArray(value) && value.length === 2;
    } catch {
      return false;
    }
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
      `SELECT o.id, o.target, o.connection, o.destination, o.payload, o.order_key, o.correlation_id, o.attempts FROM ${t} o WHERE o.outbox = ${p(1)} AND o.service = ${p(2)} AND o.parked_at IS NULL AND (o.retry_at IS NULL OR o.retry_at <= ${now}) AND (o.claimed_until IS NULL OR o.claimed_until <= ${now}) AND (o.order_key IS NULL OR NOT EXISTS (SELECT 1 FROM ${t} b WHERE b.outbox = o.outbox AND b.service = o.service AND b.order_key = o.order_key AND b.seq < o.seq AND (b.parked_at IS NOT NULL OR b.retry_at > ${now} OR b.claimed_until > ${now}))) ORDER BY o.seq ${dialect.limit(Math.max(1, Math.floor(limit)))}`,
      [this._outbox, this._serviceIn(dialect)],
    );
    const claimed: OutboxRow[] = [];
    // Keys with a selected message this claim did not take: their later ones wait behind it.
    const blocked = new Set<string>();
    for (const raw of found.rows.map((r) => this._rowOf(r))) {
      const id = String(raw['id']);
      const attempts = Number(raw['attempts'] ?? 0);
      const orderKey = this._textOf(raw['order_key']);
      if (orderKey !== undefined && blocked.has(orderKey)) {
        continue;
      }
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
        if (orderKey !== undefined) {
          blocked.add(orderKey);
        }
        continue;
      }
      claimed.push({
        id,
        target: String(raw['target']),
        connection: String(raw['connection']),
        destination: String(raw['destination']),
        payload: await this._textIn(raw['payload']),
        orderKey,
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
      `SELECT COUNT(*) AS total, SUM(CASE WHEN parked_at IS NULL THEN 0 ELSE 1 END) AS parked FROM ${this._table} WHERE outbox = ${dialect.param(1)} AND service = ${dialect.param(2)}`,
      [this._outbox, this._serviceIn(dialect)],
    );
    const row = this._rowOf(answer.rows[0] ?? {});
    const total = Number(row['total'] ?? 0);
    const parked = Number(row['parked'] ?? 0);
    return { backlog: total - parked, parked };
  }

  /**
   * A row with its column names in lower case: Oracle answers unquoted names in capitals (`ID`).
   */
  private _rowOf(row: Record<string, unknown>): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(row).map(([key, value]) => [key.toLowerCase(), value]),
    );
  }

  /** The application's name as the dialect stores it. */
  private _serviceIn(dialect: SqlDialect): string {
    const service = this._service();
    return dialect.serviceOf?.(service) ?? service;
  }

  /**
   * A text column's value: a string, or a large object of the driver (a `CLOB` of oracledb, which
   * reads it with `getData()`).
   */
  private async _textIn(value: unknown): Promise<string> {
    if (typeof value === 'object' && value !== null && 'getData' in value) {
      const reader = value as { getData(): Promise<unknown> };
      return String(await reader.getData());
    }
    return String(value);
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
