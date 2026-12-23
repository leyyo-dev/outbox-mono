import { afterEach, beforeEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import {
  backgroundWork,
  config,
  isolateBackgroundWorkHost,
  nodeBackgroundWorkHost,
  scheduledRounds,
  ServiceUnavailableError,
  testResets,
} from '@leyyo/core';
import {
  memoryOutboxStore,
  OutboxHost,
  outboxes,
  outboxTargets,
  type OutboxStarted,
  type OutboxStopped,
} from '@leyyo/outbox';

/** Later than any wait a loop could have planned: a `runDue` at it runs every planned wait. */
const FAR_MS = 3_600_000;

/** A target that records the destinations it was given, each send held until the test lets it go. */
function gatedTarget(name: string): {
  sent: string[];
  entered: string[];
  hold(): { release(): void };
} {
  const sent: string[] = [];
  const entered: string[] = [];
  let gate: Promise<undefined> | undefined;
  outboxTargets.define(name, {
    send: async (message) => {
      entered.push(message.destination);
      await gate;
      sent.push(message.destination);
    },
  });
  return {
    sent,
    entered,
    hold: () => {
      const held = Promise.withResolvers<undefined>();
      gate = held.promise;
      return {
        release: () => {
          gate = undefined;
          held.resolve(undefined);
        },
      };
    },
  };
}

beforeEach(() => {
  config.load({ sources: [testTool.source()] });
});

afterEach(async () => {
  await outboxes.stop(0);
  backgroundWork.use(nodeBackgroundWorkHost);
  config.$testReset();
  await testResets.$testRun();
});

describe('outbox relay, tick-only on an isolate', () => {
  test('[outbox-t107] under the isolate host a started relay runs no loop, plans no wait and listens to no push', async () => {
    assert.equal(outboxes.isTickOnly, false);
    backgroundWork.use(isolateBackgroundWorkHost);
    assert.equal(outboxes.isTickOnly, true);
    const target = gatedTarget('edge');
    const store = memoryOutboxStore();
    const claim = vi.spyOn(store, 'claim');
    let listens = 0;
    store.listen = () => {
      listens++;
      return () => Promise.resolve();
    };
    const outbox = outboxes.attach('edge', store, { intervalMs: 1 });
    await outbox.in().send('edge', 'before', 1);
    await outboxes.start();
    await outbox.in().send('edge', 'after', 2);
    // Whatever a loop had planned would fall due here; nothing was planned, so nothing is read.
    await backgroundWork.runDue(new Date(Date.now() + FAR_MS));
    await backgroundWork.settle();
    assert.equal(listens, 0);
    assert.equal(claim.mock.calls.length, 0);
    assert.deepEqual(target.sent, []);
    assert.equal((await outbox.stats()).backlog, 2);
  });

  test('[outbox-t108] a tick of a relay started on an isolate relays what is pending, awaited, batch after batch', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    const target = gatedTarget('edge');
    const outbox = outboxes.attach('edge', memoryOutboxStore(), { batchSize: 2 });
    await outboxes.start();
    for (const destination of ['a', 'b', 'c', 'd', 'e']) {
      await outbox.in().send('edge', destination, 1);
    }
    // Generous: the deadline only has to lie after the tick, which sends in memory.
    assert.equal(await outbox.tick(new Date(Date.now() + FAR_MS)), 5);
    assert.deepEqual(target.sent, ['a', 'b', 'c', 'd', 'e']);
    assert.equal((await outbox.stats()).backlog, 0);
    // A tick whose deadline passed starts no batch: nothing is claimed.
    await outbox.in().send('edge', 'f', 1);
    assert.equal(await outbox.tick(new Date(Date.now() - 1)), 0);
    assert.equal((await outbox.stats()).backlog, 1);
  });

  test('[outbox-t109] stop waits for a running tick, which ends between two messages and gives the rest back', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    const target = gatedTarget('edge');
    const outbox = outboxes.attach('edge', memoryOutboxStore(), { leaseMs: 600_000 });
    await outboxes.start();
    await outbox.in().send('edge', 'first', 1);
    await outbox.in().send('edge', 'second', 2);
    const held = target.hold();
    const ticking = outbox.tick();
    await testTool.until(() => target.entered.length === 1);
    let isStopped = false;
    const stopping = outboxes.stop().then(() => {
      isStopped = true;
    });
    // The stop has no time limit here, so it can only end with the tick; the send is still held.
    await testTool.settle(20);
    assert.equal(isStopped, false);
    held.release();
    await stopping;
    // The batch was cut by the stop: the tick answers the batches it finished.
    assert.equal(await ticking, 0);
    assert.deepEqual(target.sent, ['first']);
    // `second` was given back, not left to its lease of ten minutes: the next tick takes it.
    assert.equal(await outbox.tick(), 1);
    assert.deepEqual(target.sent, ['first', 'second']);
  });

  test('[outbox-t110] no second tick joins a running one; the failure of a tick goes to its caller, not to the stop', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    const target = gatedTarget('edge');
    const outbox = outboxes.attach('edge', memoryOutboxStore());
    await outboxes.start();
    await outbox.in().send('edge', 'a', 1);
    const held = target.hold();
    const first = outbox.tick();
    await testTool.until(() => target.entered.length === 1);
    assert.equal(await outbox.tick(), 0);
    assert.deepEqual(target.entered, ['a']);
    held.release();
    assert.equal(await first, 1);
    // A target that is down fails the tick of the outbox; a stop beside it still resolves.
    const down = Promise.withResolvers<undefined>();
    let isAsked = false;
    outboxTargets.define('down', {
      send: () => {
        isAsked = true;
        return down.promise;
      },
    });
    await outbox.in().send('down', 'b', 1);
    const failing = outbox.tick();
    await testTool.until(() => isAsked);
    const stopping = outboxes.stop();
    down.reject(new ServiceUnavailableError('The broker is down', {}));
    await assert.rejects(failing, ServiceUnavailableError);
    await stopping;
    assert.equal((await outbox.stats()).backlog, 1);
  });

  test('[outbox-t111] a relay started on an isolate tells its start once and its stop; on Node.js the tick of a started relay sends nothing', async () => {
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
    backgroundWork.use(isolateBackgroundWorkHost);
    const edge = outboxes.attach('edge', memoryOutboxStore());
    await outboxes.start();
    await outboxes.start();
    await outboxes.stop();
    await testTool.until(() => stopped.length === 1);
    assert.deepEqual(
      started.map((e) => e.outbox),
      ['edge'],
    );
    assert.equal(stopped[0]?.outbox, 'edge');
    // A stop of a relay that is not started tells nothing more.
    await outboxes.stop();
    await testTool.settle(20);
    assert.equal(stopped.length, 1);
    // Back on Node.js the same relay runs its loop, and a tick beside the loop sends nothing.
    backgroundWork.use(nodeBackgroundWorkHost);
    const target = gatedTarget('edge');
    const held = target.hold();
    await edge.in().send('edge', 'a', 1);
    await outboxes.start();
    await testTool.until(() => target.entered.length === 1);
    assert.equal(await edge.tick(), 0);
    held.release();
    await testTool.until(() => target.sent.length === 1);
    assert.deepEqual(target.entered, ['a']);
  });

  test('[outbox-t112] on an isolate the host starts the relays without a loop and the round of scheduledRounds sends, within its deadline', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    const target = gatedTarget('edge');
    // Without an attached store: the memory `main`, which wakes its relay at every write.
    const outbox = outboxes.attachMemory('main', { intervalMs: 1 });
    const lifecycle = testTool.lifecycle([OutboxHost]);
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await lifecycle.start();
    await backgroundWork.settle();
    await outbox.in().send('edge', 'a', 1);
    await outbox.in().send('edge', 'b', 2);
    // Neither the wake of the write nor a wait falling due sends outside a tick.
    await backgroundWork.runDue(new Date(Date.now() + FAR_MS));
    await backgroundWork.settle();
    assert.deepEqual(target.sent, []);
    assert.ok(scheduledRounds.names.includes('leyyo.outbox.relays'));
    await scheduledRounds.run({ deadline: new Date(Date.now() - 1) });
    assert.deepEqual(target.sent, []);
    // Generous: the deadline only has to lie after the round.
    const report = await scheduledRounds.run({ deadline: new Date(Date.now() + FAR_MS) });
    assert.equal(report.isOk, true);
    assert.deepEqual(target.sent, ['a', 'b']);
  });
});
