import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, connections, testResets } from '@leyyo/core';
import { outboxes, outboxTargets, type OutboxMessage, type OutboxStats } from '@leyyo/outbox';
import { OutboxSql } from '@leyyo/outbox-sql';
import { outboxStoreSuite, type OutboxSuiteSubject } from '@leyyo/outbox-testing/suite';
import { sqls, type SqlBase } from '@leyyo/sql';
import { SqlMssql, SqlMssqlConfig } from '@leyyo/sql-mssql';
import { SqlMysql, SqlMysqlConfig } from '@leyyo/sql-mysql';
import { SqlOracle, SqlOracleConfig } from '@leyyo/sql-oracle';
import { SqlPostgres, SqlPostgresConfig } from '@leyyo/sql-postgres';
import { OutboxSqlStore } from '../src/sql-store.ts';

// Runs against real servers when SQL_POSTGRES_HOST, SQL_MYSQL_HOST, SQL_MSSQL_HOST or
// SQL_ORACLE_HOST is set, with the other keys of their configs (ly-postgres, ly-mysql,
// ly-mssql, ly-oracle); skipped otherwise. Each run has a table of its own and
// drops it at the end, so a shared server is fine.
const POSTGRES = testTool.envOf('SQL_POSTGRES')['host'] !== undefined;
const MYSQL = testTool.envOf('SQL_MYSQL')['host'] !== undefined;
const MSSQL = testTool.envOf('SQL_MSSQL')['host'] !== undefined;
const ORACLE = testTool.envOf('SQL_ORACLE')['host'] !== undefined;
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
  if (POSTGRES || MYSQL || MSSQL || ORACLE) {
    config.load({ sources: [testTool.source({ ...KEYS })] });
  }
});

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.execute(`DROP TABLE IF EXISTS ${TABLE}`).catch(() => undefined);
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

if (ORACLE) {
  outboxStoreSuite('sql (oracle)', () =>
    subjectOn(SqlOracle.create('main').configure(config.get(SqlOracleConfig)).attach()),
  );
}
