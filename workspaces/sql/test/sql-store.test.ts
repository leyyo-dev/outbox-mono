import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, connections, DeveloperError, testResets } from '@leyyo/core';
import { OutboxHost, outboxes, outboxTargets, type OutboxMessage } from '@leyyo/outbox';
import { OUTBOX_SQL_TABLE, OutboxSql } from '@leyyo/outbox-sql';
import { sqls } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { OutboxSqlStore } from '../src/sql-store.ts';

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.close();
  }
  connections.$testReset();
  sqls.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A database in memory with the table the tests write an order to. */
async function database(): Promise<SqlSqlite> {
  const db = SqlSqlite.create('main').configure({ file: ':memory:' }).attach();
  await db.connect();
  await db.execute('CREATE TABLE orders (id TEXT PRIMARY KEY)');
  return db;
}

/** A target that records what it was given; it fails while `failing` is set. */
function recordingTarget(): { sent: OutboxMessage[]; failing: { error?: Error | undefined } } {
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
  return { sent, failing };
}

/** An outbox on the database, with its table made. */
async function outboxOn(name = 'orders', maxAttempts?: number): Promise<void> {
  OutboxSql.create(name)
    .configure({ sql: 'main', ...(maxAttempts === undefined ? {} : { maxAttempts }) })
    .attach();
  await outboxes.applySchema();
}

describe('outbox on SQL', () => {
  test('[outbox-t19] a message goes with a committed transaction, never with a rolled-back one', async () => {
    const db = await database();
    const target = recordingTarget();
    await outboxOn();
    const outbox = outboxes.get('orders');
    const id = await db.transaction(async (tx) => {
      await tx.execute("INSERT INTO orders (id) VALUES ('o1')");
      return outbox.in(tx).send('fake', 'orders.order-created', { id: 'o1' });
    });
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.execute("INSERT INTO orders (id) VALUES ('o2')");
        await outbox.in(tx).send('fake', 'orders.order-created', { id: 'o2' });
        throw new TypeError('the work fails');
      }),
      TypeError,
    );
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(target.sent, [
      { id, connection: 'main', destination: 'orders.order-created', payload: { id: 'o1' } },
    ]);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
  });

  test('[outbox-t20] a message of a key waits while an older one of its key is in the table', async () => {
    await database();
    const target = recordingTarget();
    await outboxOn('orders', 1);
    const outbox = outboxes.get('orders');
    await outbox.in().send('fake', 'first', 1, { orderKey: 'order-1' });
    await outbox.in().send('fake', 'second', 2, { orderKey: 'order-1' });
    target.failing.error = new TypeError('refused');
    assert.equal(await outbox.runOnce(), 0);
    target.failing.error = undefined;
    await outbox.in().send('fake', 'other', 3, { orderKey: 'order-2' });
    // `first` is parked: `second` stays behind it until an operator deals with it.
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(
      target.sent.map((m) => m.destination),
      ['other'],
    );
    testMatch.same(await outbox.stats(), { backlog: 1, parked: 1 });
  });

  test('[outbox-t21] two relays never claim one message', async () => {
    const db = await database();
    recordingTarget();
    await outboxOn();
    const outbox = outboxes.get('orders');
    await outbox.in().send('fake', 'a', 1);
    await outbox.in().send('fake', 'b', 2);
    const taken = await db.execute(
      `UPDATE ${OUTBOX_SQL_TABLE} SET claimed_by = 'other-relay', claimed_until = 9999999999999 WHERE destination = 'a'`,
    );
    assert.equal(taken.affected, 1);
    // `a` is held by another relay's lease: only `b` goes.
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(await outbox.stats(), { backlog: 1, parked: 0 });
  });

  test.each([
    { retryAfterMs: 60_000, due: false },
    { retryAfterMs: 0, due: true },
  ])(
    '[outbox-t52] a stale SQL selection cannot claim a rescheduled row (due=$due)',
    async ({ retryAfterMs, due }) => {
      const db = await database();
      recordingTarget();
      await outboxOn();
      const id = await outboxes.get('orders').in().send('fake', 'retry-race', 1);
      const store = new OutboxSqlStore('orders', db.name, OUTBOX_SQL_TABLE, () =>
        Promise.resolve(db),
      );
      const selected = Promise.withResolvers<undefined>();
      const resume = Promise.withResolvers<undefined>();
      const execute = db.execute.bind(db);
      const query = vi.spyOn(db, 'execute').mockImplementationOnce(async (sql, params) => {
        const result = await execute(sql, params);
        selected.resolve(undefined);
        await resume.promise;
        return result;
      });
      const stale = store.claim('stale', 1, 60_000);
      try {
        await selected.promise;
        assert.equal((await store.claim('current', 1, 60_000))[0]?.id, id);
        await store.fail(id, 'current', { attempts: 1, name: 'TemporaryError', retryAfterMs });
        resume.resolve(undefined);
        assert.deepEqual(await stale, []);
        const fresh = await store.claim('fresh', 1, 60_000);
        assert.deepEqual(
          fresh.map((row) => row.attempts),
          due ? [1] : [],
        );
      } finally {
        resume.resolve(undefined);
        await stale;
        query.mockRestore();
      }
    },
  );

  test.each([false, true])(
    '[outbox-t62] a failed SQL batch claim preserves its error and attempts release (cleanup fails=%s)',
    async (cleanupFails) => {
      const db = await database();
      recordingTarget();
      await outboxOn();
      const outbox = outboxes.get('orders');
      const first = await outbox.in().send('fake', 'first', 1);
      const second = await outbox.in().send('fake', 'second', 2);
      const unrelated = await outbox.in().send('fake', 'unrelated', 3);
      const store = new OutboxSqlStore('orders', db.name, OUTBOX_SQL_TABLE, () =>
        Promise.resolve(db),
      );
      await db.execute(
        `UPDATE ${OUTBOX_SQL_TABLE} SET claimed_by = ?, claimed_until = 9999999999999 WHERE id = ?`,
        ['same-owner', unrelated],
      );
      const failure = new Error('the second claim confirmation was lost');
      const execute = db.execute.bind(db);
      const query = vi
        .spyOn(db, 'execute')
        .mockImplementationOnce(execute)
        .mockImplementationOnce(execute)
        .mockImplementationOnce(async (sql, params) => {
          await execute(sql, params);
          throw failure;
        });
      if (cleanupFails) {
        query.mockRejectedValueOnce(new Error('cleanup connection failed'));
      }
      try {
        await assert.rejects(
          store.claim('same-owner', 2, 60_000),
          (error: unknown) => error === failure,
        );
        const next = await store.claim('next-owner', 3, 60_000);
        assert.deepEqual(
          next.map((row) => row.id),
          cleanupFails ? [] : [first, second],
        );
        assert.equal(await store.delete(unrelated, 'same-owner'), true);
      } finally {
        query.mockRestore();
      }
    },
  );

  test('[outbox-t22] several outboxes share one table, each with its own messages', async () => {
    await database();
    const target = recordingTarget();
    await outboxOn('orders');
    await outboxOn('billing');
    await outboxes.get('orders').in().send('fake', 'a', 1);
    await outboxes.get('billing').in().send('fake', 'b', 2);
    await outboxes.get('billing').in().send('fake', 'c', 3);
    testMatch.same(await outboxes.get('orders').stats(), { backlog: 1, parked: 0 });
    assert.equal(await outboxes.get('billing').runOnce(), 2);
    testMatch.same(
      target.sent.map((m) => m.destination),
      ['b', 'c'],
    );
  });

  test('[outbox-t23] a wrong table, transaction or database is a developer error', async () => {
    await database();
    assert.throws(
      () => OutboxSql.create('bad').configure({ sql: 'main', table: 'Outbox-Table' }).attach(),
      testMatch.error({ code: 'leyyo.outbox.sql.invalid-table' }),
    );
    assert.throws(
      () => OutboxSql.create('none').attach(),
      testMatch.error({ code: 'leyyo.outbox.sql.not-configured' }),
    );
    recordingTarget();
    await outboxOn();
    await assert.rejects(
      outboxes.get('orders').in({}).send('fake', 'a', 1),
      testMatch.error({ code: 'leyyo.outbox.sql.invalid-transaction' }),
    );
  });

  test('[outbox-t49] an outbox rejects another connection’s transaction before writing', async () => {
    const main = await database();
    const foreign = SqlSqlite.create('foreign').configure({ file: ':memory:' }).attach();
    await foreign.connect();
    recordingTarget();
    OutboxSql.create('foreign').configure({ sql: 'foreign' }).attach();
    await outboxOn();

    const orders = outboxes.get('orders');
    const invalid = testMatch.error({ code: 'leyyo.outbox.sql.invalid-transaction' });
    await foreign.transaction(async (otherTx) => {
      await assert.rejects(orders.in(otherTx).send('fake', 'foreign', 1), invalid);
      await main.transaction(async () => {
        await assert.rejects(orders.in(otherTx).send('fake', 'nested-foreign', 1), invalid);
      });
    });
    for (const db of [main, foreign]) {
      const result = await db.execute(`SELECT id FROM ${OUTBOX_SQL_TABLE}`);
      assert.deepEqual(result.rows, []);
    }
  });

  test('[outbox-t66] the ownership check of a transaction never opens one or borrows a connection', async () => {
    const db = await database();
    const target = recordingTarget();
    await outboxOn();

    const orders = outboxes.get('orders');
    await db.transaction(async (tx) => {
      const opened = vi.spyOn(db, 'transaction');
      try {
        await orders.in(tx).send('fake', 'own', 1);
        await orders.in(db).send('fake', 'scope', 2);
        assert.equal(opened.mock.calls.length, 0);
      } finally {
        opened.mockRestore();
      }
    });
    assert.equal(await orders.runOnce(), 2);
    assert.deepEqual(
      target.sent.map((m) => m.destination),
      ['own', 'scope'],
    );
  });

  test('[outbox-t50] a pool requires its active transaction and an expired handle is rejected', async () => {
    const db = await database();
    const target = recordingTarget();
    await outboxOn();

    const orders = outboxes.get('orders');
    const invalid = testMatch.error({ code: 'leyyo.outbox.sql.invalid-transaction' });
    const expired = await db.transaction(async (tx) => {
      await orders.in(db).send('fake', 'held', 1);
      return tx;
    });
    await db.transaction(async () => {
      await assert.rejects(orders.in(expired).send('fake', 'expired', 1), invalid);
    });
    assert.equal(await orders.runOnce(), 1);
    assert.equal(target.sent.length, 1);

    await db.close();
    await assert.rejects(orders.in(db).send('fake', 'no-scope', 1), invalid);
    assert.equal(db.isConnected, false);
  });

  test('[outbox-t24] the host makes the table at start and its relay sends', async () => {
    const db = await database();
    const target = recordingTarget();
    OutboxSql.create('orders').configure({ sql: 'main', intervalMs: 20 }).attach();
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await db.transaction((tx) => outboxes.get('orders').in(tx).send('fake', 'a', 1));
    await testTool.until(() => target.sent.length === 1);
    testMatch.same(await outboxes.get('orders').stats(), { backlog: 0, parked: 0 });
  });

  test('[outbox-t68] without the schema at start a missing table stops the start, as the catalog tells', async () => {
    const db = await database();
    config.load({ sources: [testTool.source({ OUTBOX_SCHEMA_ON_START: 'false' })] });
    OutboxSql.create('orders').configure({ sql: 'main', intervalMs: 20 }).attach();
    const missing = await testTool.rejectionOf(testTool.lifecycle([OutboxHost]).start());
    assert.ok(missing instanceof DeveloperError);
    assert.equal(missing.code, 'leyyo.outbox.missing-table');
    testMatch.like(missing.params, { outbox: 'orders', store: 'sql:main' });
    const store = new OutboxSqlStore('orders', 'main', OUTBOX_SQL_TABLE, () => Promise.resolve(db));
    assert.equal(await store.hasSchema(), false);
    await store.applySchema();
    assert.equal(await store.hasSchema(), true);
  });
});
