import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { asl, DeveloperError, ServiceUnavailableError, testResets } from '@leyyo/core';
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
  type OutboxMessage,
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
