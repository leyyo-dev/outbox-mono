import { backgroundWork, BaseError, DeveloperError, logger, systemInfo } from '@leyyo/core';
import type {
  OutboxDraft,
  OutboxRoute,
  OutboxRow,
  OutboxStats,
  OutboxStore,
  OutboxTransaction,
  OutboxUnparkFilter,
} from '@leyyo/outbox';
import type { SqlBase, SqlExecutor, SqlParams, SqlResult } from '@leyyo/sql';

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
  /**
   * How a claim takes its batch with `FOR UPDATE SKIP LOCKED` (outbox-3), so relays pass each
   * other's rows instead of racing for them: `statement` in one `UPDATE ... RETURNING`
   * (PostgreSQL), `transaction` as a locking select and one update in a short `READ COMMITTED`
   * transaction (MySQL 8, no `RETURNING`). Without it, one conditional update per message.
   */
  readonly skipLocked?: 'statement' | 'transaction';
  /** The parameters as the driver takes them: an array by default, named ones on Spanner. */
  bind?(params: readonly unknown[]): SqlParams;
  /** A placeholder that binds a whole number; Spanner infers FLOAT64 for a number, so it casts. */
  int?(placeholder: string): string;
  /**
   * The order of the messages of the alias `a`: `seq` where it grows with each insert, the commit
   * timestamp and `seq` on Spanner, whose identity columns are bit-reversed (queue-289).
   */
  order?(a: string): string;
  /** The condition that the row `b` was written before the row `o`, in the order of `order`. */
  older?(b: string, o: string): string;
  /** Columns and values an insert adds, of a row at `seq`, the place in the writes of the pod. */
  readonly inserted?: { readonly columns: string; values(seq: number): string };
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
    skipLocked: 'statement',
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
    skipLocked: 'transaction',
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
  // GoogleSQL: named parameters, `@p1` bound from `p1`; the table and its indexes made through
  // `updateSchema` (the driver runs every `CREATE` so).
  spanner: {
    param: (index) => `@p${String(index)}`,
    bind: (params) =>
      Object.fromEntries(params.map((value, index) => [`p${String(index + 1)}`, value])),
    int: (placeholder) => `CAST(${placeholder} AS INT64)`,
    now: 'UNIX_MILLIS(CURRENT_TIMESTAMP())',
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (${SPANNER_COLUMNS}) PRIMARY KEY (id)`,
      `CREATE INDEX IF NOT EXISTS ix_${table}_outbox_seq ON ${table} (outbox, service, committed_at, seq)`,
      `CREATE INDEX IF NOT EXISTS ix_${table}_outbox_order_key ON ${table} (outbox, service, order_key, committed_at, seq)`,
    ],
    exists: (table) =>
      `SELECT 1 AS found FROM information_schema.tables WHERE table_schema = '' AND table_name = '${table}'`,
    hasService: (table) =>
      `SELECT 1 AS found FROM information_schema.columns WHERE table_schema = '' AND table_name = '${table}' AND column_name = 'service'`,
    canNotify: false,
    limit: (count) => `LIMIT ${String(count)}`,
    addService: (table) =>
      `ALTER TABLE ${table} ADD COLUMN service STRING(255) NOT NULL DEFAULT ('')`,
    hasMultiRowInsert: true,
    order: (a) => `${a}.committed_at, ${a}.seq`,
    older: (b, o) =>
      `(${b}.committed_at < ${o}.committed_at OR (${b}.committed_at = ${o}.committed_at AND ${b}.seq < ${o}.seq))`,
    inserted: {
      columns: ', committed_at, seq',
      values: (seq) => `, PENDING_COMMIT_TIMESTAMP(), ${String(seq)}`,
    },
  },
};

/** One claim: the connection, its dialect, the round's owner, the limit, the lease, what it leaves out. */
interface ClaimCall {
  readonly db: SqlBase;
  readonly dialect: SqlDialect;
  readonly owner: string;
  readonly count: number;
  readonly lease: number;
  readonly closed: readonly OutboxRoute[];
}

/** The columns of a claimed row, of the alias `o`. */
const CLAIMED_COLUMNS =
  'o.seq, o.id, o.target, o.connection, o.destination, o.payload, o.order_key, o.correlation_id, o.attempts';

/**
 * The columns of Spanner (queue-289), by hand: its types differ, `DEFAULT` takes an expression in
 * parentheses after `NOT NULL`, and the key is `id`. The order is the commit timestamp, then `seq`,
 * the place of the row in the writes of its pod, for the rows of one transaction.
 */
const SPANNER_COLUMNS = [
  'id STRING(36) NOT NULL',
  'outbox STRING(63) NOT NULL',
  "service STRING(255) NOT NULL DEFAULT ('')",
  'target STRING(63) NOT NULL',
  'connection STRING(255) NOT NULL',
  'destination STRING(255) NOT NULL',
  'payload STRING(MAX) NOT NULL',
  'order_key STRING(255)',
  'correlation_id STRING(255)',
  'created_at INT64 NOT NULL',
  'attempts INT64 NOT NULL DEFAULT (0)',
  'retry_at INT64',
  'parked_at INT64',
  'failure STRING(255)',
  'claimed_by STRING(36)',
  'claimed_until INT64',
  'committed_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)',
  'seq INT64 NOT NULL',
].join(', ');

/** The ids of one statement of `unpark`: every database takes this many in a list. */
const UNPARK_IDS = 500;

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
    const columns = `id, outbox, service, target, connection, destination, payload, order_key, correlation_id, created_at${dialect.inserted?.columns ?? ''}`;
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
      const extra = dialect.inserted?.values(OutboxSqlStore._nextSeq()) ?? '';
      return `(${[1, 2, 3, 4, 5, 6, 7, 8, 9].map((i) => p(start + i)).join(', ')}, ${dialect.now}${extra})`;
    });
    const insert = `INSERT INTO ${this._table} (${columns}) VALUES ${rows.join(', ')}`;
    if (!dialect.canNotify) {
      await executor.execute(insert, this._paramsOf(dialect, params));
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
   * Claims the due messages, oldest first: with `FOR UPDATE SKIP LOCKED` in one statement or one
   * short transaction where the dialect has it (outbox-3), otherwise with one conditional update
   * per message.
   */
  async claim(
    owner: string,
    limit: number,
    leaseMs: number,
    closed: readonly OutboxRoute[] = [],
  ): Promise<readonly OutboxRow[]> {
    const { db, dialect } = await this._resolve();
    const call: ClaimCall = {
      db,
      dialect,
      owner,
      count: Math.max(1, Math.floor(limit)),
      lease: Math.max(1, Math.floor(leaseMs)),
      closed,
    };
    if (dialect.skipLocked === 'statement') {
      return this._claimInStatement(call);
    }
    if (dialect.skipLocked === 'transaction') {
      return this._claimInTransaction(call);
    }
    return this._claimEach(call);
  }

  /**
   * The condition of a claimable row `o`: of this outbox and application (parameters 1 and 2),
   * due, not parked, not claimed, of no closed target, and every older message of its key so too.
   * The closed targets are the parameters from `first` on (`_closedParams`), each one bound where
   * it stands: a `?` names no parameter twice.
   */
  private _claimable({ dialect, closed }: ClaimCall, first: number): string {
    const p = (index: number): string => dialect.param(index);
    const now = dialect.now;
    let next = first;
    const isClosed = (a: string): string[] =>
      closed.map(() => `(${a}.target = ${p(next++)} AND ${a}.connection = ${p(next++)})`);
    const open = isClosed('o').map((c) => ` AND NOT ${c}`);
    const held = isClosed('b').map((c) => ` OR ${c}`);
    return `o.outbox = ${p(1)} AND o.service = ${p(2)}${open.join('')} AND o.parked_at IS NULL AND (o.retry_at IS NULL OR o.retry_at <= ${now}) AND (o.claimed_until IS NULL OR o.claimed_until <= ${now}) AND (o.order_key IS NULL OR NOT EXISTS (SELECT 1 FROM ${this._table} b WHERE b.outbox = o.outbox AND b.service = o.service AND b.order_key = o.order_key AND ${this._older(dialect, 'b', 'o')} AND (b.parked_at IS NOT NULL OR b.retry_at > ${now} OR b.claimed_until > ${now}${held.join('')})))`;
  }

  /** The parameters of the closed targets in `_claimable`: of the row, then of the older ones. */
  private _closedParams(closed: readonly OutboxRoute[]): string[] {
    const params = closed.flatMap((c) => [c.target, c.connection]);
    return [...params, ...params];
  }

  /**
   * PostgreSQL: one `UPDATE ... RETURNING` over the rows its `FOR UPDATE SKIP LOCKED` select
   * locked. A keyed row is taken only when every older row of its key that still exists was
   * locked by the same select: an older one that another relay holds (skipped as locked, or
   * claimed meanwhile) holds the later ones back, so the order of a key holds also when relays
   * claim at once.
   */
  private async _claimInStatement(call: ClaimCall): Promise<readonly OutboxRow[]> {
    const { db, dialect, owner, count, lease } = call;
    const p = (index: number): string => dialect.param(index);
    const t = this._table;
    const statement = `WITH picked AS (SELECT o.seq, o.order_key FROM ${t} o WHERE ${this._claimable(call, 5)} ORDER BY o.seq ${dialect.limit(count)} FOR UPDATE SKIP LOCKED), taken AS (SELECT k.seq FROM picked k WHERE k.order_key IS NULL OR NOT EXISTS (SELECT 1 FROM ${t} b WHERE b.outbox = ${p(1)} AND b.service = ${p(2)} AND b.order_key = k.order_key AND b.seq < k.seq AND b.seq NOT IN (SELECT seq FROM picked))) UPDATE ${t} o SET claimed_by = ${p(3)}, claimed_until = ${dialect.now} + ${p(4)} FROM taken WHERE o.seq = taken.seq RETURNING ${CLAIMED_COLUMNS}`;
    try {
      const answer = await db.execute(statement, [
        this._outbox,
        this._serviceIn(dialect),
        owner,
        lease,
        ...this._closedParams(call.closed),
      ]);
      return await this._claimedOf(answer.rows);
    } catch (e) {
      // The statement may have committed even if the driver lost its response.
      await this._releaseOwner(db, dialect, owner);
      throw e;
    }
  }

  /**
   * MySQL 8: a `FOR UPDATE SKIP LOCKED` select, the keys whose older rows it did not lock, and one
   * update of the rows it takes, in a `READ COMMITTED` transaction (no gap locks that would hold up
   * the writers' inserts). The order of a key holds as in `_claimInStatement`.
   */
  private async _claimInTransaction(call: ClaimCall): Promise<readonly OutboxRow[]> {
    const { db, dialect, owner, count, lease } = call;
    const p = (index: number): string => dialect.param(index);
    const t = this._table;
    const service = this._serviceIn(dialect);
    try {
      const rows = await db.transaction(
        async (tx) => {
          const picked = (
            await tx.execute(
              `SELECT ${CLAIMED_COLUMNS} FROM ${t} o WHERE ${this._claimable(call, 3)} ORDER BY o.seq ${dialect.limit(count)} FOR UPDATE SKIP LOCKED`,
              [this._outbox, service, ...this._closedParams(call.closed)],
            )
          ).rows.map((r) => this._rowOf(r));
          if (picked.length === 0) {
            return [];
          }
          const seqs = picked.map((r) => Number(r['seq']));
          const keys = [...new Set(picked.flatMap((r) => this._textOf(r['order_key']) ?? []))];
          // The oldest row of each picked key that the select did not lock: the later ones wait.
          // Read through the index of the order (outbox, service, seq): on the primary key, which
          // MySQL picks for the ranges of `NOT IN`, the scan walks every deleted row not purged
          // yet, from the first, and took 20 ms of a claim of 100 behind a busy relay.
          const firstMissing = new Map<string, number>();
          if (keys.length > 0) {
            const keyParams = keys.map((_k, index) => p(index + 3)).join(', ');
            const seqParams = seqs.map((_s, index) => p(index + 3 + keys.length)).join(', ');
            const missing = await tx.execute(
              `SELECT order_key, MIN(seq) AS first FROM ${t} FORCE INDEX (ix_${t}_outbox_seq) WHERE outbox = ${p(1)} AND service = ${p(2)} AND order_key IN (${keyParams}) AND seq NOT IN (${seqParams}) AND seq < ${p(3 + keys.length + seqs.length)} GROUP BY order_key`,
              [this._outbox, service, ...keys, ...seqs, Math.max(...seqs)],
            );
            for (const raw of missing.rows.map((r) => this._rowOf(r))) {
              firstMissing.set(String(raw['order_key']), Number(raw['first']));
            }
          }
          const taken = picked.filter((r) => {
            const key = this._textOf(r['order_key']);
            const first = key === undefined ? undefined : firstMissing.get(key);
            return first === undefined || Number(r['seq']) < first;
          });
          if (taken.length > 0) {
            await tx.execute(
              `UPDATE ${t} SET claimed_by = ${p(1)}, claimed_until = ${dialect.now} + ${p(2)} WHERE seq IN (${taken.map((_r, index) => p(index + 3)).join(', ')})`,
              [owner, lease, ...taken.map((r) => Number(r['seq']))],
            );
          }
          return taken;
        },
        { isolation: 'read-committed' },
      );
      return await this._claimedOf(rows);
    } catch (e) {
      // The commit may have happened even if the driver lost its response.
      await this._releaseOwner(db, dialect, owner);
      throw e;
    }
  }

  /** The claimed rows as `OutboxRow`, oldest first. */
  private async _claimedOf(rows: readonly Record<string, unknown>[]): Promise<OutboxRow[]> {
    const sorted = rows
      .map((r) => this._rowOf(r))
      .sort((a, b) => Number(a['seq']) - Number(b['seq']));
    const claimed: OutboxRow[] = [];
    for (const raw of sorted) {
      claimed.push(await this._claimedRowOf(raw, Number(raw['attempts'] ?? 0)));
    }
    return claimed;
  }

  /** A claimed row (columns in lower case) as `OutboxRow`. */
  private async _claimedRowOf(raw: Record<string, unknown>, attempts: number): Promise<OutboxRow> {
    return {
      id: String(raw['id']),
      target: String(raw['target']),
      connection: String(raw['connection']),
      destination: String(raw['destination']),
      payload: await this._textIn(raw['payload']),
      orderKey: this._textOf(raw['order_key']),
      correlationId: this._textOf(raw['correlation_id']),
      attempts,
    };
  }

  /**
   * Gives back every row of a claim that failed in one statement or transaction; its owner is new
   * for each round, so it names only that claim's rows. A failure is logged: the rows come free at
   * the end of the lease.
   */
  private async _releaseOwner(db: SqlBase, dialect: SqlDialect, owner: string): Promise<void> {
    const p = (index: number): string => dialect.param(index);
    try {
      await db.execute(
        `UPDATE ${this._table} SET claimed_by = NULL, claimed_until = NULL WHERE outbox = ${p(1)} AND service = ${p(2)} AND claimed_by = ${p(3)}`,
        [this._outbox, this._serviceIn(dialect), owner],
      );
    } catch (e) {
      log.warn('a failed SQL outbox claim could not be released', BaseError.cast(e), {
        outbox: this._outbox,
      });
    }
  }

  /**
   * One conditional update per selected message (SQLite, SQL Server, Oracle): a message another
   * relay took after the select is passed, and so are the later ones of its key.
   */
  private async _claimEach(call: ClaimCall): Promise<readonly OutboxRow[]> {
    const { db, dialect, owner, count, lease } = call;
    const p = (index: number): string => dialect.param(index);
    const n = (index: number): string => this._int(dialect, index);
    const t = this._table;
    const now = dialect.now;
    const found = await db.execute(
      `SELECT ${CLAIMED_COLUMNS} FROM ${t} o WHERE ${this._claimable(call, 3)} ORDER BY ${dialect.order?.('o') ?? 'o.seq'} ${dialect.limit(count)}`,
      this._paramsOf(dialect, [
        this._outbox,
        this._serviceIn(dialect),
        ...this._closedParams(call.closed),
      ]),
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
          `UPDATE ${t} SET claimed_by = ${p(1)}, claimed_until = ${now} + ${n(2)} WHERE id = ${p(3)} AND attempts = ${n(4)} AND parked_at IS NULL AND (retry_at IS NULL OR retry_at <= ${now}) AND (claimed_until IS NULL OR claimed_until <= ${now})`,
          this._paramsOf(dialect, [owner, lease, id, attempts]),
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
      claimed.push(await this._claimedRowOf(raw, attempts));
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
        this._paramsOf(dialect, [owner, ...ids]),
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
      this._paramsOf(dialect, [id, owner]),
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
      this._paramsOf(dialect, [id, owner]),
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
    const retryAt = isParked ? 'NULL' : `${dialect.now} + ${this._int(dialect, 3)}`;
    const parkedAt = isParked ? dialect.now : 'NULL';
    const params: unknown[] = [failure.attempts, failure.name.slice(0, 255)];
    if (!isParked) {
      params.push(Math.max(0, Math.floor(failure.retryAfterMs ?? 0)));
    }
    const at = params.length;
    params.push(id, owner);
    await db.execute(
      `UPDATE ${this._table} SET attempts = ${this._int(dialect, 1)}, failure = ${p(2)}, retry_at = ${retryAt}, parked_at = ${parkedAt}, claimed_by = NULL, claimed_until = NULL WHERE id = ${p(at + 1)} AND claimed_by = ${p(at + 2)}`,
      this._paramsOf(dialect, params),
    );
  }

  /**
   *
   */
  async unpark(filter: OutboxUnparkFilter): Promise<number> {
    const { db, dialect } = await this._resolve();
    const p = (index: number): string => dialect.param(index);
    const own: unknown[] = [this._outbox, this._serviceIn(dialect)];
    let where = `outbox = ${p(1)} AND service = ${p(2)} AND parked_at IS NOT NULL`;
    if (filter.target !== undefined) {
      own.push(filter.target);
      where += ` AND target = ${p(3)}`;
    }
    const update = `UPDATE ${this._table} SET parked_at = NULL, retry_at = NULL, attempts = 0, failure = NULL WHERE ${where}`;
    if (filter.ids === undefined) {
      return (await db.execute(update, this._paramsOf(dialect, own))).affected;
    }
    const ids = [...new Set(filter.ids)];
    let count = 0;
    for (let start = 0; start < ids.length; start += UNPARK_IDS) {
      const part = ids.slice(start, start + UNPARK_IDS);
      const list = part.map((_id, index) => p(own.length + index + 1)).join(', ');
      const params = this._paramsOf(dialect, [...own, ...part]);
      count += (await db.execute(`${update} AND id IN (${list})`, params)).affected;
    }
    return count;
  }

  /**
   *
   */
  async stats(): Promise<OutboxStats> {
    const { db, dialect } = await this._resolve();
    const answer: SqlResult = await db.execute(
      `SELECT COUNT(*) AS total, SUM(CASE WHEN parked_at IS NULL THEN 0 ELSE 1 END) AS parked FROM ${this._table} WHERE outbox = ${dialect.param(1)} AND service = ${dialect.param(2)}`,
      this._paramsOf(dialect, [this._outbox, this._serviceIn(dialect)]),
    );
    const row = this._rowOf(answer.rows[0] ?? {});
    const total = Number(row['total'] ?? 0);
    const parked = Number(row['parked'] ?? 0);
    return { backlog: total - parked, parked };
  }

  /** The parameters as the dialect's driver takes them (`bind`). */
  private _paramsOf(dialect: SqlDialect, params: readonly unknown[]): SqlParams {
    return dialect.bind?.(params) ?? [...params];
  }

  /** The placeholder of the parameter at `index` that binds a whole number (`int`). */
  private _int(dialect: SqlDialect, index: number): string {
    const placeholder = dialect.param(index);
    return dialect.int?.(placeholder) ?? placeholder;
  }

  /** The condition that the row `b` was written before the row `o` (`older`). */
  private _older(dialect: SqlDialect, b: string, o: string): string {
    return dialect.older?.(b, o) ?? `${b}.seq < ${o}.seq`;
  }

  /** The writes of this process, counted: the place of a row in the order of Spanner. */
  private static _written = 0;

  /** The next place of a row written by this process (`inserted` of Spanner). */
  private static _nextSeq(): number {
    OutboxSqlStore._written += 1;
    return OutboxSqlStore._written;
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
          fix: 'Name a SQL connection of PostgreSQL, MySQL, SQLite, SQL Server, Oracle or Spanner.',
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
