import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { backgroundWork, config, Injectable, OnServe, testResets } from '@leyyo/core';
import { memoryOutboxStore, OutboxHost, outboxes, type OutboxStore } from '@leyyo/outbox';

afterEach(async () => {
  vi.unstubAllEnvs();
  await testResets.$testRun();
});

/** A stored outbox's store on the memory one: its table exists once `applySchema` made it. */
function tableStore(): { store: OutboxStore; calls: string[] } {
  const calls: string[] = [];
  const store = memoryOutboxStore();
  let hasTable = false;
  const open = store.open.bind(store);
  store.open = async () => {
    calls.push('open');
    await open();
  };
  store.applySchema = () => {
    calls.push('applySchema');
    hasTable = true;
    return Promise.resolve();
  };
  store.hasSchema = () => {
    calls.push('hasSchema');
    return Promise.resolve(hasTable);
  };
  return { store, calls };
}

describe('outboxes attached after the start (record-39)', () => {
  test('[outbox-t118] an outbox attached while the application runs gets its table as one attached before the start does, then opens and its relay starts', async () => {
    config.load({ sources: [testTool.source()] });
    const early = tableStore();
    outboxes.attach('early', early.store);
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    try {
      await backgroundWork.settle();
      const late = tableStore();
      const claim = vi.spyOn(late.store, 'claim');
      outboxes.attach('late', late.store);
      await backgroundWork.settle();
      assert.deepEqual(early.calls, ['applySchema', 'open']);
      assert.deepEqual(late.calls, ['applySchema', 'open']);
      assert.ok(claim.mock.calls.length > 0);
    } finally {
      await lifecycle.stop();
    }
  });

  test('[outbox-t119] without the schema on start an outbox attached while the application runs whose table is missing is not started; the attach does not throw and the next tick names the table', async () => {
    config.load({ sources: [testTool.source({ OUTBOX_SCHEMA_ON_START: 'false' })] });
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    try {
      await backgroundWork.settle();
      const late = tableStore();
      const claim = vi.spyOn(late.store, 'claim');
      outboxes.attach('late', late.store);
      await backgroundWork.settle();
      assert.deepEqual(late.calls, ['open', 'hasSchema']);
      const claims = (): number => claim.mock.calls.length;
      assert.equal(claims(), 0);
      // The table is made (the schema step): the next round of the platform opens it.
      await late.store.applySchema?.();
      await outboxes.tick();
      assert.ok(claims() > 0);
    } finally {
      await lifecycle.stop();
    }
  });

  test('[outbox-t120] an outbox attached in a serve hook after the host opens inside the start, in the order of the attaches', async () => {
    config.load({ sources: [testTool.source()] });
    const order: string[] = [];
    const storeOf = (name: string): OutboxStore => {
      const made = tableStore();
      const open = made.store.open.bind(made.store);
      made.store.open = async () => {
        order.push(name);
        await open();
      };
      return made.store;
    };
    const first = storeOf('first');
    const second = storeOf('second');
    @Injectable()
    class Setup {
      @OnServe()
      attach(): void {
        outboxes.attach('first', first);
        outboxes.attach('second', second);
      }
    }
    const lifecycle = testTool.lifecycle([OutboxHost, Setup]);
    await lifecycle.start();
    try {
      await backgroundWork.settle();
      assert.deepEqual(order, ['first', 'second']);
    } finally {
      await lifecycle.stop();
    }
  });
});
