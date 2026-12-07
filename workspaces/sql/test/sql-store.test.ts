import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, connections, testResets } from '@leyyo/core';
import { OutboxHost, outboxes, outboxTargets, type OutboxMessage } from '@leyyo/outbox';
import { OUTBOX_SQL_TABLE, OutboxSql } from '@leyyo/outbox-sql';
import { sqls } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';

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
});
