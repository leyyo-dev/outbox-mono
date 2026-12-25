import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  asl,
  backgroundWork,
  config,
  DeveloperError,
  Injectable,
  OnServe,
  scheduledRounds,
  ServiceUnavailableError,
  testResets,
} from '@leyyo/core';
import { BrokerHost, brokers, type BrokerMessage } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { QueueHost, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import {
  memoryOutboxStore,
  OUTBOX_EVENT_ID_HEADER,
  OutboxHost,
  outboxes,
  outboxTargets,
  type OutboxDraft,
  type OutboxMessage,
  type OutboxTarget,
} from '@leyyo/outbox';

/** A transaction that runs its `afterCommit` work only when the test commits it. */
class FakeTransaction {
  private readonly _work: (() => void)[] = [];

  afterCommit(work: () => void): void {
    this._work.push(work);
  }

  commit(): void {
    for (const work of this._work) {
      work();
    }
  }
}

/** A target that records what it was given and answers as the test says. */
function recordingTarget(name = 'fake'): { sent: OutboxMessage[]; fail: (e?: Error) => void } {
  const sent: OutboxMessage[] = [];
  let failure: Error | undefined;
  outboxTargets.define(name, {
    send: (message) => {
      if (failure !== undefined) {
        return Promise.reject(failure);
      }
      sent.push(message);
      return Promise.resolve();
    },
  });
  return {
    sent,
    fail: (e) => {
      failure = e;
    },
  };
}

afterEach(async () => {
  vi.unstubAllEnvs();
  await testResets.$testRun();
});

describe('outbox', () => {
  test('[outbox-t51] a late round cannot delete a claim taken by a newer round of the same relay', async () => {
    let now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
    const firstStarted = Promise.withResolvers<undefined>();
    const secondStarted = Promise.withResolvers<undefined>();
    const firstSend = Promise.withResolvers<undefined>();
    const secondSend = Promise.withResolvers<undefined>();
    const send = vi
      .fn()
      .mockImplementationOnce(() => {
        firstStarted.resolve(undefined);
        return firstSend.promise;
      })
      .mockImplementationOnce(() => {
        secondStarted.resolve(undefined);
        return secondSend.promise;
      });
    outboxTargets.define('overlap', { send });
    const outbox = outboxes.attachMemory('overlap', { leaseMs: 100 });
    try {
      await outbox.in().send('overlap', 'orders.created', 1);
      const old = outbox.runOnce();
      await firstStarted.promise;
      now += 101;
      const current = outbox.runOnce();
      await secondStarted.promise;
      firstSend.resolve(undefined);
      await old;
      const pending = await outbox.stats();
      secondSend.resolve(undefined);
      await current;
      assert.equal(pending.backlog, 1);
      assert.equal((await outbox.stats()).backlog, 0);
    } finally {
      firstSend.resolve(undefined);
      secondSend.resolve(undefined);
      clock.mockRestore();
    }
  });

  test('[outbox-t7] a memory outbox sends a message written outside a transaction', async () => {
    const target = recordingTarget();
    const outbox = outboxes.get();
    const id = await outbox.in().send('fake', 'orders.order-created', { total: 3 });
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(target.sent, [
      { id, connection: 'main', destination: 'orders.order-created', payload: { total: 3 } },
    ]);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
  });

  test('[outbox-t8] a memory outbox keeps a message only after the commit', async () => {
    const target = recordingTarget();
    const outbox = outboxes.get();
    const committed = new FakeTransaction();
    const rolledBack = new FakeTransaction();
    await outbox.in(committed).send('fake', 'a', 1);
    await outbox.in(rolledBack).send('fake', 'b', 2);
    assert.equal(await outbox.runOnce(), 0);
    committed.commit();
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(
      target.sent.map((m) => m.destination),
      ['a'],
    );
  });

  test('[outbox-t9] a memory outbox refuses a transaction it cannot see commit', async () => {
    recordingTarget();
    await assert.rejects(
      outboxes.get().in({}).send('fake', 'a', 1),
      testMatch.error({ code: 'leyyo.outbox.memory-without-commit' }),
    );
  });

  test('[outbox-t10] a message of a key waits for the older ones of its key', async () => {
    const target = recordingTarget();
    const outbox = outboxes.get();
    await outbox.in().send('fake', 'first', 1, { orderKey: 'order-1' });
    await outbox.in().send('fake', 'second', 2, { orderKey: 'order-1' });
    target.fail(new TypeError('refused'));
    assert.equal(await outbox.runOnce(), 0);
    target.fail(undefined);
    await outbox.in().send('fake', 'other', 3, { orderKey: 'order-2' });
    // `first` waits for its retry, so `second` stays behind it; `other` has a key of its own.
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(
      target.sent.map((m) => m.destination),
      ['other'],
    );
    testMatch.same(await outbox.stats(), { backlog: 2, parked: 0 });
  });

  test('[outbox-t93] after a message of a key fails, the round gives back the later ones of its key', async () => {
    const attempted: string[] = [];
    let isFirstRefused = true;
    outboxTargets.define('keyed', {
      send: (message) => {
        attempted.push(message.destination);
        if (message.destination === 'first' && isFirstRefused) {
          isFirstRefused = false;
          return Promise.reject(new TypeError('refused'));
        }
        return Promise.resolve();
      },
    });
    const outbox = outboxes.attachMemory('keyed', { retryMs: 0 });
    await outbox.in().send('keyed', 'first', 1, { orderKey: 'order-1' });
    await outbox.in().send('keyed', 'second', 2, { orderKey: 'order-1' });
    await outbox.in().send('keyed', 'other', 3);
    // One claim holds both messages of the key; the failed first one keeps the second back.
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(attempted, ['first', 'other']);
    // The second was given back uncounted: both go in the next round, in order.
    assert.equal(await outbox.runOnce(), 2);
    testMatch.same(attempted, ['first', 'other', 'first', 'second']);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
  });

  test('[outbox-t11] an unavailable target stops the round and counts no failure', async () => {
    const target = recordingTarget();
    const outbox = outboxes.get();
    await outbox.in().send('fake', 'a', 1);
    await outbox.in().send('fake', 'b', 2);
    target.fail(new ServiceUnavailableError('the broker is down'));
    await assert.rejects(outbox.runOnce(), ServiceUnavailableError);
    target.fail(undefined);
    // Given back and not counted: both go at once, with no retry wait.
    assert.equal(await outbox.runOnce(), 2);
  });

  test('[outbox-t124] an unavailable target holds only its own messages, however many wait', async () => {
    const down = recordingTarget('down');
    const healthy = recordingTarget('healthy');
    const outbox = outboxes.attachMemory('mixed', { batchSize: 5, intervalMs: 20, retryMs: 20 });
    down.fail(new ServiceUnavailableError('the partner is down'));
    // More than a batch of the oldest messages are for the target that is down.
    for (let index = 0; index < 23; index++) {
      await outbox.in().send('down', `d${String(index)}`, index);
    }
    await outbox.in().send('healthy', 'h1', 1);
    await outbox.in().send('healthy', 'h2', 2, { orderKey: 'k' });
    for (let round = 0; round < 10 && healthy.sent.length < 2; round++) {
      await outbox.runOnce().catch((e: unknown) => {
        assert.ok(e instanceof ServiceUnavailableError);
      });
    }
    testMatch.same(
      healthy.sent.map((m) => m.destination),
      ['h1', 'h2'],
    );
    // Nothing was counted: all wait, none is parked, and they go once the target is back.
    testMatch.same(await outbox.stats(), { backlog: 23, parked: 0 });
    down.fail(undefined);
    await testTool.until(async () => {
      await outbox.runOnce();
      return down.sent.length === 23;
    });
    testMatch.same(new Set(down.sent.map((m) => m.destination)).size, 23);
  });

  test('[outbox-t128] a message behind one of an unavailable target with the same key waits, also for another target', async () => {
    const down = recordingTarget('down');
    const healthy = recordingTarget('healthy');
    down.fail(new ServiceUnavailableError('the partner is down'));
    for (const batchSize of [2, 100]) {
      const outbox = outboxes.attachMemory(`keyed-${String(batchSize)}`, { batchSize });
      await outbox.in().send('down', 'first', 1, { orderKey: 'k' });
      await outbox.in().send('healthy', 'second', 2, { orderKey: 'k' });
      await assert.rejects(outbox.runOnce(), ServiceUnavailableError);
      assert.equal(healthy.sent.length, 0);
    }
  });

  test('[outbox-t131] a backlog of an unavailable target longer than its wait never holds the others, and the tick ends', async () => {
    // A claim takes 20 ms and an update 5 ms, so putting off 20 000 messages one by one takes 100 s:
    // longer than a target is left alone.
    let now = 1_000_000;
    vi.spyOn(Date, 'now').mockImplementation(() => now);
    vi.spyOn(performance, 'now').mockImplementation(() => now);
    onTestFinished(() => {
      vi.restoreAllMocks();
    });
    const down = recordingTarget('down');
    const healthy = recordingTarget('healthy');
    down.fail(new ServiceUnavailableError('the partner is down'));
    const memory = memoryOutboxStore();
    let updates = 0;
    const slow = <T>(work: () => Promise<T>, ms: number): Promise<T> => {
      now += ms;
      updates += ms === 5 ? 1 : 0;
      return work();
    };
    const outbox = outboxes.attach('long', {
      name: 'slow',
      open: () => memory.open(),
      write: (tx, drafts) => memory.write(tx, drafts),
      claim: (owner, limit, leaseMs, closed) =>
        slow(() => memory.claim(owner, limit, leaseMs, closed), 20),
      delete: (id, owner) => slow(() => memory.delete(id, owner), 5),
      release: (id, owner) => slow(() => memory.release(id, owner), 5),
      fail: (id, owner, failure) => slow(() => memory.fail(id, owner, failure), 5),
      stats: () => memory.stats(),
    });
    const row = (target: string, index: number): OutboxDraft => ({
      id: `${target}${String(index)}`,
      target,
      connection: 'main',
      destination: 'd',
      payload: '1',
      orderKey: undefined,
      correlationId: undefined,
    });
    await memory.write(
      undefined,
      Array.from({ length: 20_000 }, (_v, index) => row('down', index)),
    );
    await memory.write(undefined, [row('healthy', 1), row('healthy', 2)]);
    const startedAt = now;
    await assert.rejects(outbox.tick(new Date(now + 600_000)), ServiceUnavailableError);
    assert.equal(healthy.sent.length, 2);
    assert.ok(now - startedAt < 10_000, `the tick took ${String(now - startedAt)} ms`);
    assert.ok(updates < 500, `${String(updates)} updates`);
    testMatch.same(await outbox.stats(), { backlog: 20_000, parked: 0 });
  });

  test('[outbox-t132] a store that cannot leave a closed target out puts its messages off, and the tick ends', async () => {
    const down = recordingTarget('down');
    const healthy = recordingTarget('healthy');
    down.fail(new ServiceUnavailableError('the partner is down'));
    const memory = memoryOutboxStore();
    let claims = 0;
    const outbox = outboxes.attach(
      'plain',
      {
        name: 'plain',
        open: () => memory.open(),
        write: (tx, drafts) => memory.write(tx, drafts),
        claim: (owner, limit, leaseMs) => {
          claims++;
          return memory.claim(owner, limit, leaseMs);
        },
        delete: (id, owner) => memory.delete(id, owner),
        release: (id, owner) => memory.release(id, owner),
        fail: (id, owner, failure) => memory.fail(id, owner, failure),
        stats: () => memory.stats(),
      },
      { batchSize: 5, intervalMs: 1000 },
    );
    for (let index = 0; index < 23; index++) {
      await outbox.in().send('down', `d${String(index)}`, index);
    }
    await outbox.in().send('healthy', 'h1', 1);
    await assert.rejects(outbox.tick(), ServiceUnavailableError);
    // The round that closed the target and one that only put off.
    assert.equal(claims, 2);
    for (let index = 0; index < 5; index++) {
      await outbox.tick();
    }
    assert.equal(healthy.sent.length, 1);
    testMatch.same(await outbox.stats(), { backlog: 23, parked: 0 });
  });

  test('[outbox-t125] parked messages are sent again after unpark, all, of a target or by id', async () => {
    const first = recordingTarget('first');
    const second = recordingTarget('second');
    const outbox = outboxes.attachMemory('healed', { maxAttempts: 1 });
    first.fail(new TypeError('refused'));
    second.fail(new TypeError('refused'));
    await outbox.in().send('first', 'a', 1);
    await outbox.in().send('first', 'b', 2);
    await outbox.in().send('second', 'c', 3);
    await outbox.runOnce();
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 3 });
    first.fail(undefined);
    second.fail(undefined);
    assert.equal(await outbox.unpark({ target: 'second' }), 1);
    assert.equal(await outbox.runOnce(), 1);
    assert.equal(second.sent.length, 1);
    assert.equal(await outbox.unpark(), 2);
    assert.equal(await outbox.runOnce(), 2);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
    // A store of another package that cannot: a developer error, never a silent 0.
    const store = memoryOutboxStore();
    const old = outboxes.attach('old', {
      name: 'old',
      open: () => store.open(),
      write: (tx, drafts) => store.write(tx, drafts),
      claim: (owner, limit, leaseMs) => store.claim(owner, limit, leaseMs),
      delete: (id, owner) => store.delete(id, owner),
      release: (id, owner) => store.release(id, owner),
      fail: (id, owner, failure) => store.fail(id, owner, failure),
      stats: () => store.stats(),
    });
    assert.equal(
      await testTool.rejectionCodeOf(() => old.unpark()),
      'leyyo.outbox.unpark-unsupported',
    );
  });

  test('[outbox-t12] a message that fails too often is parked and turns its check DOWN', async () => {
    const target = recordingTarget();
    const outbox = outboxes.attachMemory('parking', { maxAttempts: 1 });
    await outbox.in().send('fake', 'a', 1);
    target.fail(new TypeError('refused'));
    assert.equal(await outbox.runOnce(), 0);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 1 });
    target.fail(undefined);
    assert.equal(await outbox.runOnce(), 0, 'a parked message is never sent');
  });

  test('[outbox-t38] a developer error of a target parks the message at its first failure', async () => {
    const target = recordingTarget();
    const outbox = outboxes.attachMemory('mistakes', { maxAttempts: 10 });
    await outbox.in().send('fake', 'a', 1);
    target.fail(new DeveloperError('leyyo.test.bad-name', 'The destination is not a valid name'));
    assert.equal(await outbox.runOnce(), 0);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 1 });
  });

  test('[outbox-t123] a message of a target this pod does not know waits for a pod that does', async () => {
    const outbox = outboxes.attachMemory('rolling', { maxAttempts: 3, retryMs: 0 });
    const sent: string[] = [];
    const target: OutboxTarget = {
      send: (message) => {
        sent.push(message.destination);
        return Promise.resolve();
      },
    };
    outboxTargets.define('new-target', target);
    await outbox.in().send('new-target', 'a', 1);
    await outbox.in().call('new-client', 'POST', '/a', { body: {} });
    await outbox.in().publish('orders.order-created', {}, { connection: 'new-broker' });
    await outbox.in().enqueue('orders.send-mail', { data: {} }, { connection: 'new-queue' });
    // The pod of the version before: it knows none of the four names.
    outboxTargets.$testReset();
    assert.equal(await outbox.runOnce(), 0);
    testMatch.same(await outbox.stats(), { backlog: 4, parked: 0 });
    // The pod of the new version sends its message.
    outboxTargets.define('new-target', target);
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(sent, ['a']);
    // A name no pod knows is still parked, after the last try.
    assert.equal(await outbox.runOnce(), 0);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 3 });
  });

  test('[outbox-t13] a stop during a send deletes the sent message, never sends it twice', async () => {
    const outbox = outboxes.get();
    const controller = new AbortController();
    let sends = 0;
    outboxTargets.define('stopping', {
      send: () => {
        sends++;
        controller.abort();
        return Promise.resolve();
      },
    });
    await outbox.in().send('stopping', 'a', 1);
    await outbox.in().send('stopping', 'b', 2);
    const relay = (outbox as unknown as { relay: { runOnce(s: AbortSignal): Promise<number> } })
      .relay;
    await assert.rejects(relay.runOnce(controller.signal));
    assert.equal(sends, 1);
    // The sent one is gone; the other was given back unsent and goes next round.
    testMatch.same(await outbox.stats(), { backlog: 1, parked: 0 });
    assert.equal(await outbox.runOnce(), 1);
    assert.equal(sends, 2);
  });

  test('[outbox-t53] relay stop acknowledges the active send and gives back the unsent batch tail', async () => {
    const outbox = outboxes.get();
    const seen: string[] = [];
    const started = Promise.withResolvers<undefined>();
    const finish = Promise.withResolvers<undefined>();
    outboxTargets.define('draining', {
      send: (message) => {
        seen.push(message.destination);
        if (message.destination === 'first') {
          started.resolve(undefined);
          return finish.promise;
        }
        return Promise.resolve();
      },
    });
    await outbox.in().send('draining', 'first', 1);
    await outbox.in().send('draining', 'second', 2);
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      finish.resolve(undefined);
      await lifecycle.stop();
    });
    await started.promise;
    const stopped = outboxes.stop(1000);
    finish.resolve(undefined);
    await stopped;
    assert.deepEqual(seen, ['first']);
    assert.equal((await outbox.stats()).backlog, 1);
    assert.equal(await outbox.runOnce(), 1);
    assert.deepEqual(seen, ['first', 'second']);
  });

  test('[outbox-t96] the round leyyo.outbox.relays of scheduledRounds empties every outbox at a tick', async () => {
    const seen: string[] = [];
    outboxTargets.define('ticked', {
      send: (m: OutboxMessage) => {
        seen.push(m.destination);
        return Promise.resolve();
      },
    });
    await outboxes.get().in().send('ticked', 'a', 1);
    await outboxes.attachMemory('second').in().send('ticked', 'b', 2);
    // The bootstrap loads the config before the first tick; the tick opens the stores.
    config.load({ sources: [testTool.source()] });
    const host = new OutboxHost();
    host.schedule();
    host.schedule();
    try {
      assert.equal(scheduledRounds.names.filter((n) => n === 'leyyo.outbox.relays').length, 1);
      // After the deadline nothing is sent.
      await scheduledRounds.run({ deadline: new Date(Date.now() - 1) });
      assert.deepEqual(seen, []);
      const report = await scheduledRounds.run({ deadline: new Date(Date.now() + 60_000) });
      assert.equal(report.isOk, true);
      assert.deepEqual(seen.sort(), ['a', 'b']);
      assert.equal(await outboxes.tick(), 0);
      host.unschedule();
      assert.ok(!scheduledRounds.names.includes('leyyo.outbox.relays'));
    } finally {
      host.unschedule();
    }
  });

  test('[outbox-t14] a message is sent in a context of the correlation id that wrote it', async () => {
    const seen: (string | undefined)[] = [];
    outboxTargets.define('context', {
      send: () => {
        seen.push(asl.correlationId);
        return Promise.resolve();
      },
    });
    const outbox = outboxes.get();
    await asl.run('test', () => outbox.in().send('context', 'a', 1), { correlationId: 'corr-1' });
    await outbox.runOnce();
    testMatch.same(seen, ['corr-1']);
  });

  test('[outbox-t15] a memory outbox outside development and test needs a reason', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    outboxes.attachMemory();
    await assert.rejects(
      testTool.lifecycle([OutboxHost]).start(),
      testMatch.error({ code: 'leyyo.outbox.memory-refused' }),
    );
    await testResets.$testRun();
    outboxes.attachMemory('main', { memory: { reason: 'a demo deploy' } });
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    await lifecycle.stop();
  });

  test('[outbox-t39] a memory main made by a write after the start in production fails that write', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    recordingTarget();
    const tx = new FakeTransaction();
    assert.throws(
      () => outboxes.get().in(tx),
      testMatch.error({ code: 'leyyo.outbox.memory-refused' }),
    );
    assert.equal(outboxes.find(), undefined, 'a refused main is not kept');
  });

  test('[outbox-t16] an outbox of an unknown name or a taken name is a developer error', () => {
    assert.throws(() => outboxes.get('billing'), testMatch.error({ code: 'leyyo.outbox.unknown' }));
    outboxes.attach('billing', memoryOutboxStore());
    assert.throws(
      () => outboxes.attach('billing', memoryOutboxStore()),
      testMatch.error({ code: 'leyyo.outbox.name-taken' }),
    );
    assert.throws(
      () => outboxes.attach('Billing', memoryOutboxStore()),
      testMatch.error({ code: 'leyyo.outbox.invalid-name' }),
    );
    assert.throws(
      () => outboxes.get('billing').in().send('nowhere', 'a', 1),
      testMatch.error({ code: 'leyyo.outbox.target-unknown' }),
    );
  });

  test('[outbox-t17] a broker message is published after the commit with its event id', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    const lifecycle = testTool.lifecycle([BrokerHost, OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    const heard: BrokerMessage[] = [];
    await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'outbox-test',
      handler: (message) => {
        heard.push(message);
        return Promise.resolve();
      },
    });
    const tx = new FakeTransaction();
    const outbox = outboxes.get();
    const id = await outbox
      .in(tx)
      .publish('orders.order-created', { total: 3 }, { key: 'order-1', headers: { tenant: 't1' } });
    tx.commit();
    await testTool.until(() => heard.length === 1);
    const [message] = heard;
    assert.equal(message?.key, 'order-1');
    testMatch.same(message.data, { total: 3 });
    assert.equal(message.headers[OUTBOX_EVENT_ID_HEADER], id);
    assert.equal(message.headers['tenant'], 't1');
    assert.equal(brokers.get(), broker);
  });

  test('[outbox-t37] a queue job is added after the commit with its event id', async () => {
    const queue = QueueMemory.create().configure({}).attach();
    const lifecycle = testTool.lifecycle([QueueHost, OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    const tx = new FakeTransaction();
    const id = await outboxes
      .get()
      .in(tx)
      .enqueue('billing.send-invoice', { data: { orderId: 'o1' }, headers: { tenant: 't1' } });
    await outboxes.get().runOnce();
    assert.equal(queue.native.size, 0, 'nothing before the commit');
    tx.commit();
    await testTool.until(() => queue.native.size === 1);
    const [job] = [...queue.native.values()];
    assert.equal(job?.queue, 'billing.send-invoice');
    assert.equal(job.wire.headers[OUTBOX_EVENT_ID_HEADER], id);
    assert.equal(job.wire.headers['tenant'], 't1');
    assert.equal(queues.get(), queue);
  });

  test('[outbox-t103] a broker message carries its deadline, kept as a point in time while it waits', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    const lifecycle = testTool.lifecycle([BrokerHost, OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    const heard: BrokerMessage[] = [];
    await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'outbox-test',
      handler: (message) => {
        heard.push(message);
        return Promise.resolve();
      },
    });
    const deadline = new Date(Date.now() + 60_000);
    await outboxes.get().in().publish('orders.order-created', { total: 3 }, { deadline });
    await testTool.until(() => heard.length === 1);
    assert.equal(heard[0]?.headers['Deadline'], deadline.toISOString());
  });

  test('[outbox-t104] a queue job carries its deadline, given as a Date or epoch milliseconds', async () => {
    const queue = QueueMemory.create().configure({}).attach();
    const lifecycle = testTool.lifecycle([QueueHost, OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    const deadline = new Date(Date.now() + 60_000);
    await outboxes
      .get()
      .in()
      .enqueue('billing.send-invoice', { data: { orderId: 'o1' }, deadline });
    await outboxes
      .get()
      .in()
      .enqueue('billing.send-invoice', { data: { orderId: 'o2' }, deadline: deadline.getTime() });
    await testTool.until(() => queue.native.size === 2);
    testMatch.same(
      [...queue.native.values()].map((i) => i.wire.headers['Deadline']),
      [deadline.toISOString(), deadline.toISOString()],
    );
  });

  test('[outbox-t105] a deadline that is no time is refused at the write', async () => {
    outboxes.attach('billing', memoryOutboxStore());
    const outbox = outboxes.get('billing').in();
    await assert.rejects(
      outbox.publish('orders.order-created', {}, { deadline: new Date('never') }),
      testMatch.error({ code: 'leyyo.outbox.invalid-input' }),
    );
    await assert.rejects(
      outbox.enqueue('billing.send-invoice', { data: {}, deadline: Number.NaN }),
      testMatch.error({ code: 'leyyo.outbox.invalid-input' }),
    );
  });

  test.each([false, true])(
    '[outbox-t54] a store opening across stop cannot start its relay (late attachment=%s)',
    async (lateAttachment) => {
      config.load({ sources: [testTool.source()] });
      const opened = Promise.withResolvers<undefined>();
      const opening = Promise.withResolvers<undefined>();
      const store = memoryOutboxStore();
      vi.spyOn(store, 'open').mockImplementation(() => {
        opening.resolve(undefined);
        return opened.promise;
      });
      const claim = vi.spyOn(store, 'claim');
      if (lateAttachment) {
        await outboxes.start();
      }
      outboxes.attach('gated', store);
      const starting = lateAttachment ? Promise.resolve() : outboxes.start();
      try {
        await opening.promise;
        await outboxes.stop();
        opened.resolve(undefined);
        await starting;
        await backgroundWork.settle();
        assert.equal(claim.mock.calls.length, 0);
        await outboxes.start();
        assert.equal(claim.mock.calls.length, 1);
      } finally {
        opened.resolve(undefined);
        await starting;
        await outboxes.stop();
      }
    },
  );

  test('[outbox-t69] a store that cannot open fails the start before any serve hook opens a port', async () => {
    config.load({ sources: [testTool.source()] });
    let isServed = false;
    @Injectable()
    class Port {
      @OnServe()
      listen(): void {
        isServed = true;
      }
    }
    const store = memoryOutboxStore();
    vi.spyOn(store, 'open').mockRejectedValue(new ServiceUnavailableError({ table: 'outbox' }));
    outboxes.attach('closed', store);
    await assert.rejects(
      testTool.lifecycle([OutboxHost, Port]).start(),
      testMatch.error({ name: 'LifecycleHookError', params: { stage: 'verify' } }),
    );
    assert.equal(isServed, false);
  });

  test('[outbox-t55] a late serve outcome cannot reactivate relays after drain', async () => {
    config.load({ sources: [testTool.source()] });
    const host = new OutboxHost();
    const outcome = Promise.withResolvers<boolean>();
    const store = memoryOutboxStore();
    const claim = vi.spyOn(store, 'claim');
    outboxes.attach('gated', store);
    try {
      await host.start({
        stage: 'serve',
        signal: new AbortController().signal,
        timeoutMs: 100,
        activationOutcome: outcome.promise,
      });
      await host.stop();
      outcome.resolve(true);
      await backgroundWork.settle();
      assert.equal(claim.mock.calls.length, 0);
    } finally {
      outcome.resolve(false);
      await host.stop();
    }
  });

  test.each([false, true])(
    '[outbox-t57] restart waits for a timed-out round and a new stop can cancel it (cancel=%s)',
    async (cancelRestart) => {
      config.load({ sources: [testTool.source()] });
      const entered = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const seen: string[] = [];
      outboxTargets.define('restart', {
        send: (message) => {
          seen.push(message.destination);
          if (message.destination === 'first') {
            entered.resolve(undefined);
            return release.promise;
          }
          return Promise.resolve();
        },
      });
      const outbox = outboxes.attachMemory('restart', { intervalMs: 60_000 });
      await outbox.in().send('restart', 'first', 1);
      await outbox.in().send('restart', 'second', 2);
      await outboxes.start();
      try {
        await entered.promise;
        await outboxes.stop(1);
        await outboxes.start();
        assert.deepEqual(seen, ['first']);
        const stopped = cancelRestart ? outboxes.stop() : undefined;
        release.resolve(undefined);
        if (stopped === undefined) {
          await testTool.until(() => seen.length === 2, { timeoutMs: 200 });
          assert.deepEqual(seen, ['first', 'second']);
        } else {
          await stopped;
          assert.deepEqual(seen, ['first']);
          assert.equal((await outbox.stats()).backlog, 1);
        }
      } finally {
        release.resolve(undefined);
        await outboxes.stop();
      }
    },
  );

  test('[outbox-t58] a cron deadline leaves the unsent tail of a claimed batch available', async () => {
    let now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
    const sent: string[] = [];
    outboxTargets.define('cron', {
      send: (message) => {
        sent.push(message.destination);
        now += 101;
        return Promise.resolve();
      },
    });
    const outbox = outboxes.get();
    try {
      await outbox.in().send('cron', 'first', 1);
      await outbox.in().send('cron', 'second', 2);
      assert.equal(await outbox.tick(new Date(now + 100)), 1);
      assert.deepEqual(sent, ['first']);
      assert.equal((await outbox.stats()).backlog, 1);
      assert.equal(await outbox.runOnce(), 1);
      assert.deepEqual(sent, ['first', 'second']);
    } finally {
      clock.mockRestore();
    }
  });

  test('[outbox-t70] the commit of a write wakes the relay of the pod; it does not wait for its next round', async () => {
    config.load({ sources: [testTool.source()] });
    const target = recordingTarget('awake');
    // A store attached with attach(), as an SQL one is: it does not wake the relay itself.
    const outbox = outboxes.attach('awake', memoryOutboxStore(), { intervalMs: 60_000 });
    await outboxes.start();
    try {
      await testTool.settle(20);
      const tx = new FakeTransaction();
      await outbox.in(tx).send('awake', 'first', 1);
      await outbox.in(tx).send('awake', 'second', 2);
      tx.commit();
      await testTool.until(() => target.sent.length === 2, { timeoutMs: 500 });
      await outbox.in().send('awake', 'third', 3);
      await testTool.until(() => target.sent.length === 3, { timeoutMs: 500 });
      assert.deepEqual(
        target.sent.map((m) => m.destination),
        ['first', 'second', 'third'],
      );
    } finally {
      await outboxes.stop();
    }
  });

  test('[outbox-t59] a claim that returns after the cron deadline starts no delivery', async () => {
    let now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
    const target = recordingTarget('late-claim');
    const store = memoryOutboxStore();
    const claim = store.claim.bind(store);
    const delayed = vi.spyOn(store, 'claim').mockImplementationOnce(async (...args) => {
      const rows = await claim(...args);
      now += 101;
      return rows;
    });
    const outbox = outboxes.attach('cron', store);
    try {
      await outbox.in().send('late-claim', 'first', 1);
      assert.equal(await outbox.tick(new Date(now + 100)), 0);
      assert.equal(target.sent.length, 0);
      assert.equal(await outbox.runOnce(), 1);
    } finally {
      delayed.mockRestore();
      clock.mockRestore();
    }
  });

  test('[outbox-t60] an acknowledgement error releases only the unsent batch tail', async () => {
    const target = recordingTarget('ack-error');
    const store = memoryOutboxStore();
    const failure = new Error('delete did not confirm');
    const remove = vi.spyOn(store, 'delete').mockRejectedValueOnce(failure);
    const outbox = outboxes.attach('ack-error', store, { leaseMs: 60_000 });
    try {
      await outbox.in().send('ack-error', 'first', 1);
      await outbox.in().send('ack-error', 'second', 2);
      await assert.rejects(outbox.runOnce(), (error: unknown) => error === failure);
      assert.equal(await outbox.runOnce(), 1);
      assert.deepEqual(
        target.sent.map((message) => message.destination),
        ['first', 'second'],
      );
      assert.equal((await outbox.stats()).backlog, 1);
    } finally {
      remove.mockRestore();
    }
  });

  test('[outbox-t144] the lease counts from the first message taken, when the claim tells it', async () => {
    for (const [name, isTold, expected] of [
      ['told', true, 1],
      ['untold', false, 0],
    ] as const) {
      const memory = memoryOutboxStore();
      const claim = memory.claim.bind(memory);
      memory.claim = async (...args) => {
        // It looks for longer than the lease before it finds one.
        await new Promise((resolve) => setTimeout(resolve, 150));
        const claimedAtMs = Date.now();
        const rows = await claim(...args);
        return isTold ? Object.assign([...rows], { claimedAtMs }) : rows;
      };
      let sent = 0;
      outboxTargets.define(name, {
        send: () => {
          sent++;
          return Promise.resolve();
        },
      });
      const outbox = outboxes.attach(name, memory, { leaseMs: 100 });
      await outbox.in().send(name, 'first', 1);
      await outbox.tick();
      assert.equal(sent, expected);
    }
  });

  test('[outbox-t61] a slow send cannot start an expired batch tail after another round takes it', async () => {
    let wallMs = Date.now();
    let elapsedMs = 0;
    const wall = vi.spyOn(Date, 'now').mockImplementation(() => wallMs);
    const elapsed = vi.spyOn(performance, 'now').mockImplementation(() => elapsedMs);
    const oldStarted = Promise.withResolvers<undefined>();
    const oldFinish = Promise.withResolvers<undefined>();
    const newStarted = Promise.withResolvers<undefined>();
    const newFinish = Promise.withResolvers<undefined>();
    const sent: string[] = [];
    outboxTargets.define('expired-tail', {
      send: (message) => {
        sent.push(message.destination);
        if (sent.length === 1) {
          oldStarted.resolve(undefined);
          return oldFinish.promise;
        }
        if (sent.length === 3) {
          newStarted.resolve(undefined);
          return newFinish.promise;
        }
        return Promise.resolve();
      },
    });
    const outbox = outboxes.attachMemory('expired-tail', { leaseMs: 100 });
    try {
      await outbox.in().send('expired-tail', 'first', 1);
      await outbox.in().send('expired-tail', 'second', 2);
      const old = outbox.runOnce();
      await oldStarted.promise;
      wallMs += 101;
      elapsedMs += 101;
      const replacement = outbox.runOnce();
      await newStarted.promise;
      oldFinish.resolve(undefined);
      const oldCount = await old;
      const beforeReplacementFinishes = [...sent];
      newFinish.resolve(undefined);
      assert.equal(await replacement, 2);
      assert.equal(oldCount, 1);
      assert.deepEqual(beforeReplacementFinishes, ['first', 'first', 'second']);
      assert.equal((await outbox.stats()).backlog, 0);
    } finally {
      oldFinish.resolve(undefined);
      newFinish.resolve(undefined);
      wall.mockRestore();
      elapsed.mockRestore();
    }
  });

  test('[outbox-t56] the host passes a bounded share of the actual drain budget', async () => {
    const stop = vi.spyOn(outboxes, 'stop').mockResolvedValueOnce(undefined);
    try {
      await new OutboxHost().stop({
        stage: 'drain',
        signal: new AbortController().signal,
        timeoutMs: 200,
      });
      assert.deepEqual(stop.mock.calls, [[100]]);
    } finally {
      stop.mockRestore();
    }
  });

  test('[outbox-t67] a loop round cut by its lease budget runs the next round without waiting for the interval', async () => {
    const realNow = performance.now.bind(performance);
    let skewMs = 0;
    const elapsed = vi.spyOn(performance, 'now').mockImplementation(() => realNow() + skewMs);
    const sent: string[] = [];
    outboxTargets.define('budget', {
      send: (message) => {
        sent.push(message.destination);
        // The first send uses up the lease of its round; the rest of the batch is given back.
        if (sent.length === 1) {
          skewMs += 101;
        }
        return Promise.resolve();
      },
    });
    const outbox = outboxes.attachMemory('main', { intervalMs: 600_000, leaseMs: 100 });
    for (const destination of ['a', 'b', 'c']) {
      await outbox.in().send('budget', destination, 1);
    }
    const lifecycle = testTool.lifecycle([OutboxHost]);
    onTestFinished(async () => {
      await lifecycle.stop();
      elapsed.mockRestore();
    });
    await lifecycle.start();
    await testTool.until(() => sent.length === 3);
    assert.deepEqual(sent, ['a', 'b', 'c']);
  });

  test('[outbox-t18] the relay loop sends a message without waiting for its interval', async () => {
    const target = recordingTarget();
    outboxes.attachMemory('main', { intervalMs: 600_000 });
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await testTool.until(() => outboxes.get().stats());
    await outboxes.get().in().send('fake', 'a', 1);
    await testTool.until(() => target.sent.length === 1);
    assert.equal(target.sent[0]?.destination, 'a');
  });
});
