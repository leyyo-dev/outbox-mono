import { afterAll, afterEach, beforeAll, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  backgroundWork,
  config,
  connections,
  isolateBackgroundWorkHost,
  nodeBackgroundWorkHost,
  systemInfo,
  testResets,
} from '@leyyo/core';
import {
  outboxes,
  outboxTargets,
  type OutboxDraft,
  type OutboxMessage,
  type OutboxStats,
} from '@leyyo/outbox';
import { OutboxSql } from '@leyyo/outbox-sql';
import { outboxStoreSuite, type OutboxSuiteSubject } from '@leyyo/outbox-testing/suite';
import { sqls, type SqlBase } from '@leyyo/sql';
import { SqlMssql, SqlMssqlConfig } from '@leyyo/sql-mssql';
import { SqlMysql, SqlMysqlConfig } from '@leyyo/sql-mysql';
import { SqlOracle, SqlOracleConfig } from '@leyyo/sql-oracle';
import { SqlPostgres, SqlPostgresConfig } from '@leyyo/sql-postgres';
import { NewsqlSpanner } from '@leyyo/newsql-spanner';
import { spanner } from '@leyyo/newsql-spanner/sdk';
import { OutboxSqlStore } from '../src/sql-store.ts';

// Runs against real servers when SQL_POSTGRES_HOST, SQL_MYSQL_HOST, SQL_MSSQL_HOST,
// SQL_ORACLE_HOST or SPANNER_EMULATOR_HOST is set, with the other keys of their configs
// (ly-postgres, ly-mysql, ly-mssql, ly-oracle, ly-spanner-emulator); skipped otherwise. Each run
// has a table of its own and drops it at the end (on Spanner a database of its own in the instance
// `outbox`), so a shared server is fine.
const POSTGRES = testTool.envOf('SQL_POSTGRES')['host'] !== undefined;
const MYSQL = testTool.envOf('SQL_MYSQL')['host'] !== undefined;
const MSSQL = testTool.envOf('SQL_MSSQL')['host'] !== undefined;
const ORACLE = testTool.envOf('SQL_ORACLE')['host'] !== undefined;
const SPANNER = testTool.envOf('SPANNER_EMULATOR')['host'] !== undefined;
const SPANNER_PROJECT = 'leyyo';
const SPANNER_INSTANCE = 'outbox';
const SPANNER_DATABASE = `outbox-${String(process.pid)}`;
if (SPANNER) {
  vi.stubEnv('METADATA_SERVER_DETECTION', 'none');
  vi.setConfig({ testTimeout: 120_000, hookTimeout: 120_000 });
}
const TABLE = `outbox_t${String(process.pid)}`;
// The keys as the process got them, before a config load clears the passwords.
const KEYS = {
  ...prefixed('SQL_POSTGRES', testTool.envOf('SQL_POSTGRES')),
  ...prefixed('SQL_MYSQL', testTool.envOf('SQL_MYSQL')),
  ...prefixed('SQL_MSSQL', testTool.envOf('SQL_MSSQL')),
  ...prefixed('SQL_ORACLE', testTool.envOf('SQL_ORACLE')),
};

/** The keys of `envOf` (without their prefix) as config keys again. */
function prefixed(prefix: string, keys: Readonly<Record<string, string>>): Record<string, string> {
  return Object.fromEntries(
    Object.entries(keys).map(([key, value]) => [
      `${prefix}_${key.replace(/[A-Z]/g, (c) => `_${c}`).toUpperCase()}`,
      value,
    ]),
  );
}

beforeEach(() => {
  if (POSTGRES || MYSQL || MSSQL || ORACLE || SPANNER) {
    config.load({ sources: [testTool.source({ ...KEYS })] });
  }
});

beforeAll(async () => {
  if (SPANNER) {
    await onSpanner(async (instance, client) => {
      const [hasInstance] = await instance.exists();
      if (!hasInstance) {
        const [, operation] = await client.createInstance(SPANNER_INSTANCE, {
          config: 'emulator-config',
          nodes: 1,
          displayName: SPANNER_INSTANCE,
        });
        await operation.promise();
      }
      const [, operation] = await instance.createDatabase(SPANNER_DATABASE);
      await operation.promise();
    });
  }
});

afterAll(async () => {
  if (SPANNER) {
    await onSpanner(async (instance) => {
      await instance.database(SPANNER_DATABASE).delete();
    });
  }
});

/** Runs `work` on the instance of the Spanner tests, with a client of its own. */
async function onSpanner(
  work: (instance: spanner.Instance, client: spanner.Spanner) => Promise<void>,
): Promise<void> {
  const client = new spanner.Spanner({ projectId: SPANNER_PROJECT });
  try {
    await work(client.instance(SPANNER_INSTANCE), client);
  } finally {
    await client.close();
  }
}

/** The connection to the database of this run on the Spanner emulator. */
function spannerOf(): SqlBase {
  return NewsqlSpanner.create('main')
    .configure({
      projectId: SPANNER_PROJECT,
      instance: SPANNER_INSTANCE,
      database: SPANNER_DATABASE,
    })
    .attach();
}

afterEach(async () => {
  for (const db of sqls.list()) {
    // Spanner drops no table that has indexes; its rows go, and the database at the end.
    const drop =
      db.tech === 'spanner' ? `DELETE FROM ${TABLE} WHERE TRUE` : `DROP TABLE IF EXISTS ${TABLE}`;
    await db.execute(drop).catch(() => undefined);
    await db.close();
  }
  connections.$testReset();
  sqls.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/**
 * Writes in a committed and a rolled-back transaction, parks a keyed message, sends the rest;
 * answers the destinations sent and the outbox's stats.
 */
async function runOn(db: SqlBase): Promise<{ sent: string[]; stats: OutboxStats }> {
  await db.connect();
  const sent: OutboxMessage[] = [];
  const failing: { error?: Error | undefined } = {};
  outboxTargets.define('fake', {
    send: (message) => {
      if (failing.error !== undefined) {
        return Promise.reject(failing.error);
      }
      sent.push(message);
      return Promise.resolve();
    },
  });
  OutboxSql.create('orders').configure({ sql: 'main', table: TABLE, maxAttempts: 1 }).attach();
  const never = new OutboxSqlStore('orders', 'main', 'leyyo_outbox_never_made', () =>
    Promise.resolve(db),
  );
  assert.equal(await never.hasSchema(), false);
  // A dry run plans the table only while it is missing (outbox-63).
  assert.ok((await never.planSchema()).length > 0);
  await outboxes.applySchema();
  await outboxes.applySchema();
  const made = new OutboxSqlStore('orders', 'main', TABLE, () => Promise.resolve(db));
  assert.equal(await made.hasSchema(), true);
  assert.deepEqual(await made.planSchema(), []);
  const outbox = outboxes.get('orders');
  await db.transaction(async (tx) => {
    await outbox.in(tx).send('fake', 'first', 1, { orderKey: 'order-1' });
    await outbox.in(tx).send('fake', 'second', 2, { orderKey: 'order-1' });
  });
  await assert.rejects(
    db.transaction(async (tx) => {
      await outbox.in(tx).send('fake', 'lost', 0);
      throw new TypeError('the work fails');
    }),
    TypeError,
  );
  failing.error = new TypeError('refused');
  assert.equal(await outbox.runOnce(), 0);
  failing.error = undefined;
  await outbox.in().send('fake', 'other', 3, { orderKey: 'order-2' });
  assert.equal(await outbox.runOnce(), 1);
  return { sent: sent.map((m) => m.destination), stats: await outbox.stats() };
}

/** The SQL Server connection; ly-mssql answers with a self-signed certificate. */
function mssqlOf(): SqlBase {
  return SqlMssql.create('main')
    .configure(config.get(SqlMssqlConfig))
    .native({ options: { trustServerCertificate: true } })
    .attach();
}

/** What `runOn` answers on every database. */
const EXPECTED = { sent: ['other'], stats: { backlog: 1, parked: 1 } };

describe('outbox on real servers', () => {
  test.skipIf(!POSTGRES)('[outbox-t25] the outbox runs on PostgreSQL', async () => {
    const db = SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach();
    testMatch.same(await runOn(db), EXPECTED);
  });

  test.skipIf(!MYSQL)('[outbox-t26] the outbox runs on MySQL', async () => {
    const db = SqlMysql.create('main').configure(config.get(SqlMysqlConfig)).attach();
    testMatch.same(await runOn(db), EXPECTED);
  });

  test.skipIf(!MSSQL)('[outbox-t94] the outbox runs on SQL Server', async () => {
    const db = mssqlOf();
    testMatch.same(await runOn(db), EXPECTED);
  });

  test.skipIf(!SPANNER)(
    '[outbox-t101] the outbox runs on Spanner, its table made through updateSchema',
    async () => {
      testMatch.same(await runOn(spannerOf()), EXPECTED);
    },
  );

  test.skipIf(!SPANNER)(
    '[outbox-t102] on Spanner messages go in the order of their commits, not of their seq',
    async () => {
      const db = spannerOf();
      const store = (await subjectOn(db)).store;
      // A row of another pod whose counter is far ahead, committed first.
      await db.execute(
        `INSERT INTO ${TABLE} (id, outbox, service, target, connection, destination, payload, order_key, created_at, committed_at, seq) VALUES ('first', 'main', @service, 'fake', 'main', 'first', '{}', 'k', 0, PENDING_COMMIT_TIMESTAMP(), 999999999)`,
        { service: systemInfo.serviceName ?? '' },
      );
      await store.write(undefined, [draft('second', 'k'), draft('third', 'k')]);
      const claimed = await store.claim('relay', 10, 60_000);
      testMatch.same(
        claimed.map((row) => row.id),
        ['first', 'second', 'third'],
      );
    },
  );

  test.skipIf(!ORACLE)(
    '[outbox-t95] the outbox runs on Oracle, an empty service name and a CLOB payload included',
    async () => {
      const db = SqlOracle.create('main').configure(config.get(SqlOracleConfig)).attach();
      testMatch.same(await runOn(db), EXPECTED);
      // Oracle keeps '' as NULL: an application without a name is stored as one space.
      const nameless = new OutboxSqlStore(
        'nameless',
        'main',
        TABLE,
        () => Promise.resolve(db),
        () => '',
      );
      await nameless.write(undefined, [
        {
          id: 'nameless-1',
          target: 'fake',
          connection: 'main',
          destination: 'd',
          payload: 'x'.repeat(5000),
          orderKey: undefined,
          correlationId: undefined,
        },
      ]);
      const [claimed] = await nameless.claim('relay', 10, 60_000);
      testMatch.like(claimed, { id: 'nameless-1', payload: 'x'.repeat(5000) });
    },
  );
});

describe('a relay on an isolate, on real servers', () => {
  test.skipIf(!POSTGRES && !MYSQL)(
    '[outbox-t122] nothing is sent between the ticks; a tick sends what is committed, in the order of its key, once although two run',
    async () => {
      const db = POSTGRES
        ? SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach()
        : SqlMysql.create('main').configure(config.get(SqlMysqlConfig)).attach();
      await db.connect();
      const sent: string[] = [];
      outboxTargets.define('fake', {
        send: (message) => {
          sent.push(message.destination);
          return Promise.resolve();
        },
      });
      const settings = { sql: 'main', table: TABLE, batchSize: 3, intervalMs: 1 };
      OutboxSql.create('orders').configure(settings).attach();
      await outboxes.applySchema();
      const outbox = outboxes.get('orders');
      backgroundWork.use(isolateBackgroundWorkHost);
      try {
        await outboxes.start();
        await db.transaction(async (tx) => {
          for (let index = 0; index < 8; index++) {
            await outbox.in(tx).send('fake', `m${String(index)}`, index, { orderKey: 'order-1' });
          }
        });
        // An hour later on the clock of the background work: a loop would have sent by now.
        await backgroundWork.runDue(new Date(Date.now() + 3_600_000));
        await backgroundWork.settle();
        assert.deepEqual(sent, []);
        assert.equal((await outbox.stats()).backlog, 8);
        const deadline = new Date(Date.now() + 30_000);
        const ticks = await Promise.all([outbox.tick(deadline), outbox.tick(deadline)]);
        assert.deepEqual(
          ticks.sort((a, b) => a - b),
          [0, 8],
        );
        assert.deepEqual(
          sent,
          Array.from({ length: 8 }, (_, index) => `m${String(index)}`),
        );
        assert.equal((await outbox.stats()).backlog, 0);
      } finally {
        await outboxes.stop(0);
        backgroundWork.use(nodeBackgroundWorkHost);
      }
    },
  );
});

/** The store on `db`, with an empty table of its own for one test of the suite. */
async function subjectOn(db: SqlBase): Promise<OutboxSuiteSubject> {
  await db.connect();
  const store = new OutboxSqlStore('main', 'main', TABLE, () => Promise.resolve(db));
  await store.applySchema();
  return { store, inTransaction: (work) => db.transaction((tx) => work(tx)) };
}

if (POSTGRES) {
  outboxStoreSuite('sql (postgres)', () =>
    subjectOn(SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach()),
  );
}

if (MYSQL) {
  outboxStoreSuite('sql (mysql)', () =>
    subjectOn(SqlMysql.create('main').configure(config.get(SqlMysqlConfig)).attach()),
  );
}

if (MSSQL) {
  outboxStoreSuite('sql (mssql)', () => subjectOn(mssqlOf()));
}

if (SPANNER) {
  outboxStoreSuite('sql (spanner)', () => subjectOn(spannerOf()));
}

if (ORACLE) {
  outboxStoreSuite('sql (oracle)', () =>
    subjectOn(SqlOracle.create('main').configure(config.get(SqlOracleConfig)).attach()),
  );
}

/** A message to write, of the order key `orderKey` when given. */
function draft(id: string, orderKey?: string): OutboxDraft {
  return {
    id,
    target: 'fake',
    connection: 'main',
    destination: id,
    payload: '{}',
    orderKey,
    correlationId: undefined,
  };
}

/**
 * Lets a claim commit and then fail as if the driver lost its answer: the claim gives its rows back
 * (by its owner), so the next claim takes them at once. `method` is what the claim runs on: one
 * statement (`execute`, PostgreSQL) or a transaction (MySQL).
 */
async function lostClaim(db: SqlBase, method: 'execute' | 'transaction'): Promise<string[]> {
  const store = (await subjectOn(db)).store;
  await store.write(undefined, [draft('a'), draft('b')]);
  const failure = new TypeError('the answer of the claim was lost');
  const real = db[method].bind(db) as (...args: unknown[]) => Promise<unknown>;
  const spy = vi.spyOn(db, method).mockImplementationOnce(async (...args: unknown[]) => {
    await real(...args);
    throw failure;
  });
  try {
    await assert.rejects(store.claim('lost', 10, 60_000), (e: unknown) => e === failure);
  } finally {
    spy.mockRestore();
  }
  return (await store.claim('next', 10, 60_000)).map((row) => row.id);
}

/**
 * Holds the oldest message of a key in a transaction of its own while another relay claims: the
 * claim passes it (`SKIP LOCKED`, outbox-3) and holds back the later one of its key.
 */
async function claimPastALock(db: SqlBase): Promise<{ during: string[]; after: string[] }> {
  const store = (await subjectOn(db)).store;
  await store.write(undefined, [draft('k-1', 'k'), draft('k-2', 'k'), draft('free')]);
  let release = (): void => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let locked = (): void => undefined;
  const isLocked = new Promise<void>((resolve) => {
    locked = resolve;
  });
  const holder = db.transaction(async (tx) => {
    await tx.execute(`SELECT seq FROM ${TABLE} WHERE id = 'k-1' FOR UPDATE`);
    locked();
    await gate;
  });
  await isLocked;
  const during = (await store.claim('relay-b', 10, 60_000)).map((row) => row.id);
  release();
  await holder;
  const after = (await store.claim('relay-c', 10, 60_000)).map((row) => row.id);
  return { during, after };
}

/** What `claimPastALock` answers on PostgreSQL and MySQL. */
const PAST_A_LOCK = { during: ['free'], after: ['k-1', 'k-2'] };

describe('claims with SKIP LOCKED', () => {
  test.skipIf(!POSTGRES)(
    '[outbox-t97] a PostgreSQL claim passes a locked message and holds the later ones of its key',
    async () => {
      const db = SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach();
      testMatch.same(await claimPastALock(db), PAST_A_LOCK);
    },
  );

  test.skipIf(!MYSQL)(
    '[outbox-t98] a MySQL claim passes a locked message and holds the later ones of its key',
    async () => {
      const db = SqlMysql.create('main').configure(config.get(SqlMysqlConfig)).attach();
      testMatch.same(await claimPastALock(db), PAST_A_LOCK);
    },
  );

  test.skipIf(!POSTGRES)(
    '[outbox-t99] a PostgreSQL claim whose answer is lost gives its rows back',
    async () => {
      const db = SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach();
      testMatch.same(await lostClaim(db, 'execute'), ['a', 'b']);
    },
  );

  test.skipIf(!MYSQL)(
    '[outbox-t100] a MySQL claim whose commit answer is lost gives its rows back',
    async () => {
      const db = SqlMysql.create('main').configure(config.get(SqlMysqlConfig)).attach();
      testMatch.same(await lostClaim(db, 'transaction'), ['a', 'b']);
    },
  );
});
