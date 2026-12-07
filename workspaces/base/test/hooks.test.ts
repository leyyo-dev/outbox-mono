import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, testResets } from '@leyyo/core';
import {
  outboxes,
  outboxTargets,
  type OutboxParked,
  type OutboxStarted,
  type OutboxStopped,
} from '@leyyo/outbox';

afterEach(async () => {
  await outboxes.stop(0);
  config.$testReset();
  await testResets.$testRun();
});

describe('outbox hooks', () => {
  test('[outbox-t46] a relay tells its start with its store and tuning, and its stop', async () => {
    const started: OutboxStarted[] = [];
    const stopped: OutboxStopped[] = [];
    outboxes.hook({
      started: (e) => {
        started.push(e);
      },
      stopped: (e) => {
        stopped.push(e);
      },
    });
    config.load({ sources: [testTool.source()] });
    outboxes.attachMemory('orders', { batchSize: 7, maxAttempts: 3 });
    await outboxes.start();
    await testTool.until(() => started.length === 1);
    testMatch.like(started[0], {
      outbox: 'orders',
      store: 'memory',
      settings: { batchSize: 7, maxAttempts: 3, intervalMs: 1000, retryMs: 1000, leaseMs: 60_000 },
    });
    assert.equal(typeof started[0]?.service, 'string');
    assert.equal(typeof started[0]?.pod, 'string');
    await outboxes.stop();
    await testTool.until(() => stopped.length === 1);
    testMatch.like(stopped[0], { outbox: 'orders' });
    assert.ok((stopped[0]?.runMs ?? -1) >= 0);
  });

  test('[outbox-t47] a parked message is told by its id, target and error, never its payload', async () => {
    const parked: OutboxParked[] = [];
    outboxes.hook({
      parked: (e) => {
        parked.push(e);
      },
    });
    outboxTargets.define('fake', {
      send: () => Promise.reject(new TypeError('refused')),
    });
    const outbox = outboxes.attachMemory('mails', { maxAttempts: 1 });
    const id = await outbox.in().send('fake', 'mails.send-welcome', { secret: 'x' });
    assert.equal(await outbox.runOnce(), 0);
    await testTool.until(() => parked.length === 1);
    testMatch.like(parked[0], {
      outbox: 'mails',
      id,
      target: 'fake',
      connection: 'main',
      destination: 'mails.send-welcome',
      attempts: 1,
      error: 'TypeError',
    });
    assert.equal(JSON.stringify(parked[0]).includes('secret'), false);
  });

  test('[outbox-t48] a hook that throws never fails the relay', async () => {
    let calls = 0;
    outboxes.hook({
      parked: () => {
        calls++;
        throw new TypeError('the hook is broken');
      },
    });
    outboxTargets.define('fake', {
      send: () => Promise.reject(new TypeError('refused')),
    });
    const outbox = outboxes.attachMemory('mails', { maxAttempts: 1 });
    await outbox.in().send('fake', 'a', 1);
    await outbox.in().send('fake', 'b', 2);
    assert.equal(await outbox.runOnce(), 0);
    await testTool.until(() => calls === 2);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 2 });
  });
});
