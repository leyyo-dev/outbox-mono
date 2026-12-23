import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  backgroundWork,
  config,
  connections,
  envSource,
  isolateBackgroundWorkHost,
  testResets,
  ServiceUnavailableError,
  type BaseError,
} from '@leyyo/core';
import { outboxes, outboxTargets, type OutboxDraft, type OutboxMessage } from '@leyyo/outbox';
import { OUTBOX_SQL_TABLE, OutboxSql } from '@leyyo/outbox-sql';
import { sqls, type SqlBase, type SqlResult } from '@leyyo/sql';
import { SqlPostgres, SqlPostgresConfig } from '@leyyo/sql-postgres';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { OutboxSqlStore } from '../src/sql-store.ts';
import { vitestKit } from '@leyyo/test/vitest';

beforeEach(() => {
  if (!config.isLoaded) {
    config.load({ sources: [testTool.source({})] });
  }
});

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.close();
  }
  backgroundWork.$testReset();
  connections.$testReset();
  sqls.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** One `listen` of the fake connection: its channel, handler, `onLost` and whether it stopped. */
interface FakeListener {
  readonly channel: string;
  readonly onMessage: (payload: string) => void;
  readonly onLost: ((error: BaseError) => void) | undefined;
  isStopped: boolean;
}

/**
 * A PostgreSQL connection as far as the store uses it: statements recorded, the catalog answers
 * that the table is there, a claim finds nothing; `listen` as `SqlPostgres.listen` has it, failing
 * while `refusals` is above 0.
 */
function fakePostgres(): {
  db: SqlBase;
  statements: { sql: string; params: readonly unknown[] }[];
  listeners: FakeListener[];
  claims: () => number;
  refusals: { count: number };
} {
  const statements: { sql: string; params: readonly unknown[] }[] = [];
  const listeners: FakeListener[] = [];
  const refusals = { count: 0 };
  const db = {
    tech: 'postgres',
    execute: (sql: string, params: readonly unknown[] = []): Promise<SqlResult> => {
      statements.push({ sql, params });
      return Promise.resolve({ rows: sql.includes('AS found') ? [{ found: 1 }] : [], affected: 0 });
    },
    listen: (
      channel: string,
      onMessage: (payload: string) => void,
      options?: { onLost?: (error: BaseError) => void },
    ) => {
      if (refusals.count > 0) {
        refusals.count--;
        return Promise.reject(new TypeError('connection refused'));
      }
      const listener: FakeListener = {
        channel,
        onMessage,
        onLost: options?.onLost,
        isStopped: false,
      };
      listeners.push(listener);
      return Promise.resolve({
        stop: () => {
          listener.isStopped = true;
          return Promise.resolve();
        },
      });
    },
  } as unknown as SqlBase;
  return {
    db,
    statements,
    listeners,
    claims: () => statements.filter((s) => s.sql.includes('ORDER BY o.seq')).length,
    refusals,
  };
}

const DRAFT: OutboxDraft = {
  id: '00000000-0000-4000-8000-000000000001',
  target: 'fake',
  connection: 'main',
  destination: 'a',
  payload: '1',
  orderKey: undefined,
  correlationId: undefined,
};

describe('outbox relays woken by NOTIFY (outbox-64)', () => {
  test('[outbox-t83] on PostgreSQL a write notifies the channel of the table in the same statement', async () => {
    const fake = fakePostgres();
    const store = new OutboxSqlStore(
      'orders',
      'main',
      'billing_outbox',
      () => Promise.resolve(fake.db),
      () => 'billing',
    );
    await store.write(undefined, [DRAFT]);
    const written = fake.statements.at(-1);
    assert.ok(written !== undefined);
    assert.ok(written.sql.startsWith('WITH written AS (INSERT INTO billing_outbox '));
    assert.ok(written.sql.endsWith(') SELECT pg_notify($10, $11)'));
    testMatch.same(written.params.slice(-2), ['billing_outbox', '["orders","billing"]']);
  });

  test('[outbox-t84] SQLite writes a plain INSERT and does not listen; its relay polls', async () => {
    const db = SqlSqlite.create('main').configure({ file: ':memory:' }).attach();
    await db.connect();
    const store = new OutboxSqlStore('orders', 'main', OUTBOX_SQL_TABLE, () => Promise.resolve(db));
    await store.applySchema();
    await store.write(undefined, [DRAFT]);
    let wakes = 0;
    const stop = store.listen(() => wakes++);
    await stop();
    assert.equal(wakes, 0);
    testMatch.same(await store.stats(), { backlog: 1, parked: 0 });
  });

  test('[outbox-t85] a relay wakes for its own outbox and application, and for a payload it cannot read', async () => {
    const fake = fakePostgres();
    const store = new OutboxSqlStore(
      'orders',
      'main',
      OUTBOX_SQL_TABLE,
      () => Promise.resolve(fake.db),
      () => 'billing',
    );
    let wakes = 0;
    const stop = store.listen(() => wakes++);
    await testTool.until(() => fake.listeners.length === 1);
    const listener = fake.listeners[0];
    assert.ok(listener !== undefined);
    assert.equal(listener.channel, OUTBOX_SQL_TABLE);
    listener.onMessage('["orders","billing"]');
    listener.onMessage('["invoices","billing"]');
    listener.onMessage('["orders","shipping"]');
    listener.onMessage('not json');
    assert.equal(wakes, 2);
    await stop();
    assert.equal(listener.isStopped, true);
  });

  test('[outbox-t86] a lost or refused LISTEN is tried again through backgroundWork and wakes once it listens', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    const fake = fakePostgres();
    fake.refusals.count = 1;
    const store = new OutboxSqlStore('orders', 'main', OUTBOX_SQL_TABLE, () =>
      Promise.resolve(fake.db),
    );
    let wakes = 0;
    const stop = store.listen(() => wakes++);
    await testTool.until(() => fake.refusals.count === 0);
    await testTool.settle();
    assert.equal(fake.listeners.length, 0);
    // Refused once: the next try waits 1 s on the timers of backgroundWork.
    await backgroundWork.runDue(new Date(Date.now() + 1_000));
    await testTool.until(() => fake.listeners.length === 1);
    await testTool.until(() => wakes === 1);
    fake.listeners[0]?.onLost?.(new ServiceUnavailableError());
    // A try after a success waits 1 s again.
    await backgroundWork.runDue(new Date(Date.now() + 1_000));
    await testTool.until(() => fake.listeners.length === 2);
    await testTool.until(() => wakes === 2);
    await stop();
    assert.equal(fake.listeners[1]?.isStopped, true);
    // Lost after the stop: nothing is tried again.
    fake.listeners[1].onLost?.(new ServiceUnavailableError());
    await backgroundWork.runDue(new Date(Date.now() + 60_000));
    assert.equal(fake.listeners.length, 2);
  });

  test('[outbox-t87] the relay listens from its start, runs a round on a notification and stops listening at stop', async () => {
    const fake = fakePostgres();
    const sent: OutboxMessage[] = [];
    outboxTargets.define('fake', {
      send: (message) => {
        sent.push(message);
        return Promise.resolve();
      },
    });
    const store = new OutboxSqlStore(
      'orders',
      'main',
      OUTBOX_SQL_TABLE,
      () => Promise.resolve(fake.db),
      () => 'svc',
    );
    outboxes.attach('orders', store, { intervalMs: 600_000 });
    await outboxes.start();
    await testTool.until(() => fake.listeners.length === 1 && fake.claims() === 1);
    fake.listeners[0]?.onMessage('["orders","svc"]');
    await testTool.until(() => fake.claims() === 2);
    await outboxes.stop(1_000);
    assert.equal(fake.listeners[0]?.isStopped, true);
    assert.equal(sent.length, 0);
  });
});

// Two pods on one PostgreSQL table: the relay of the pod that did not write sends at the commit,
// long before its interval. Runs when SQL_POSTGRES_HOST is set and the driver has `listen`.
const POSTGRES =
  testTool.envOf('SQL_POSTGRES')['host'] !== undefined && 'listen' in SqlPostgres.prototype;

describe.skipIf(!POSTGRES)('outbox relays woken on PostgreSQL', () => {
  vitestKit.useRealRun({
    package: '@leyyo/outbox-sql',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  const TABLE = `outbox_l${String(process.pid)}`;

  test('[outbox-t88] a commit on one pod wakes the relay of another before its interval', async () => {
    config.$testReset();
    config.load({ sources: [envSource()] });
    const db = SqlPostgres.create('main').configure(config.get(SqlPostgresConfig)).attach();
    await db.connect();
    const sent: OutboxMessage[] = [];
    outboxTargets.define('fake', {
      send: (message) => {
        sent.push(message);
        return Promise.resolve();
      },
    });
    OutboxSql.create('orders')
      .configure({ sql: 'main', table: TABLE, service: 'svc', intervalMs: 600_000 })
      .attach();
    // The other pod: a store of its own on the same table, which writes but never relays.
    const writer = new OutboxSqlStore(
      'orders',
      'main',
      TABLE,
      () => Promise.resolve(db),
      () => 'svc',
    );
    try {
      await outboxes.applySchema();
      await outboxes.start();
      // The first round has run and the relay waits for its long interval.
      await new Promise((resolve) => setTimeout(resolve, 300));
      await db.transaction((tx) => writer.write(tx, [DRAFT]));
      await testTool.until(() => sent.length === 1);
      assert.equal(sent[0]?.destination, 'a');
    } finally {
      await outboxes.stop(1_000);
      await db.execute(`DROP TABLE IF EXISTS ${TABLE}`).catch(() => undefined);
    }
  });
});
