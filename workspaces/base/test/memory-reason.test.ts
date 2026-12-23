import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  backgroundWork,
  config,
  DeveloperError,
  developerWarnings,
  isolateBackgroundWorkHost,
  nodeBackgroundWorkHost,
  testResets,
} from '@leyyo/core';
import { OutboxHost, outboxes } from '@leyyo/outbox';

/** The params of the refusal and of the lines this file reads. */
interface MemoryParams {
  readonly outbox?: unknown;
  readonly environment?: unknown;
  readonly reason?: unknown;
  readonly isTickOnly?: unknown;
  readonly hint?: unknown;
  readonly fix?: unknown;
}

/** One call of `developerWarnings.warn`. */
interface Warned {
  readonly message: string;
  readonly params: MemoryParams;
}

/** The warnings recorded since `recordWarnings`. */
interface RecordedWarnings {
  /** The warnings of a key. */
  of(key: string): Warned[];
  /** The one warning of a key; fails when there is none or more than one. */
  only(key: string, about?: string): Warned;
  /** Forgets what was recorded. */
  clear(): void;
  /** Ends the recording. */
  restore(): void;
}

/** Records the calls of `developerWarnings.warn` from here on; they still warn. */
function recordWarnings(): RecordedWarnings {
  const spy = vi.spyOn(developerWarnings, 'warn');
  const of = (key: string): Warned[] =>
    spy.mock.calls.filter((i) => i[0] === key).map((i) => ({ message: i[1], params: i[2] ?? {} }));
  return {
    of,
    only: (key, about = '') => {
      const [first, ...rest] = of(key);
      assert.ok(first !== undefined && rest.length === 0, `${key} is warned once ${about}`);
      return first;
    },
    clear: () => {
      spy.mockClear();
    },
    restore: () => {
      spy.mockRestore();
    },
  };
}

/** The error a start rejected with. */
async function refusalOf(start: Promise<unknown>): Promise<DeveloperError> {
  const refusal = await start.then(
    () => undefined,
    (e: unknown) => e,
  );
  assert.ok(refusal instanceof DeveloperError, 'the start is refused with a developer error');
  return refusal;
}

afterEach(async () => {
  await outboxes.stop(0);
  backgroundWork.use(nodeBackgroundWorkHost);
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  config.$testReset();
  await testResets.$testRun();
});

describe('memory outbox, allowed with a reason', () => {
  test('[outbox-t113] on an isolate host a memory outbox without a reason fails the start, naming the isolate risk and the one line first', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    backgroundWork.use(isolateBackgroundWorkHost);
    outboxes.attachMemory();
    const refusal = await refusalOf(testTool.lifecycle([OutboxHost]).start());
    testMatch.error({ code: 'leyyo.outbox.memory-refused' })(refusal);
    const params = refusal.params as MemoryParams;
    assert.equal(params.isTickOnly, true);
    assert.equal(params.environment, 'production');
    assert.match(String(params.hint), /when the pod dies/);
    assert.match(String(params.hint), /ends the isolate before a tick/);
    const fix = String(params.fix);
    const reasonAt = fix.indexOf("OUTBOX_MEMORY_REASON='");
    const storedAt = fix.indexOf('OutboxSql.create');
    assert.ok(reasonAt > 0, 'the fix states the one line');
    assert.ok(fix.includes("memory: { reason: '"), 'the fix names the option too');
    assert.ok(storedAt > reasonAt, 'the stored outbox comes second');
  });

  test('[outbox-t114] on an isolate host the one reason, as the option or the variable, lets it run and is logged once with the host', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    backgroundWork.use(isolateBackgroundWorkHost);
    const warnings = recordWarnings();
    outboxes.attachMemory('main', { memory: { reason: 'lossy notifications' } });
    const first = testTool.lifecycle([OutboxHost]);
    await first.start();
    await backgroundWork.settle();
    // A tick opens nothing twice: the line is not repeated.
    await outboxes.tick();
    await first.stop();
    const logged = warnings.only('leyyo.outbox.memory.exception');
    assert.match(logged.message, /on an isolate host/);
    assert.equal(logged.params.reason, 'lossy notifications');
    assert.equal(logged.params.isTickOnly, true);
    assert.equal(logged.params.environment, 'production');
    assert.match(String(logged.params.hint), /ends the isolate before a tick/);

    await testResets.$testRun();
    backgroundWork.use(isolateBackgroundWorkHost);
    warnings.clear();
    // An empty option never hides the variable.
    outboxes.attachMemory('main', { memory: { reason: ' ' } });
    config.load({ sources: [testTool.source({ OUTBOX_MEMORY_REASON: 'a preview deploy' })] });
    const second = testTool.lifecycle([OutboxHost]);
    await second.start();
    await second.stop();
    const again = warnings.only('leyyo.outbox.memory.exception');
    assert.equal(again.params.reason, 'a preview deploy');
    assert.equal(again.params.isTickOnly, true);
  });

  test('[outbox-t115] development and test need no reason on an isolate host either', async () => {
    backgroundWork.use(isolateBackgroundWorkHost);
    for (const environment of ['test', 'development']) {
      vi.stubEnv('DEPLOY_ENV', environment);
      const warnings = recordWarnings();
      outboxes.attachMemory();
      const lifecycle = testTool.lifecycle([OutboxHost]);
      await lifecycle.start();
      await lifecycle.stop();
      assert.equal(warnings.of('leyyo.outbox.memory.exception').length, 0, environment);
      const warned = warnings.only('leyyo.outbox.memory', environment);
      assert.match(String(warned.params.hint), /ends the isolate before a tick/);
      warnings.restore();
      await testResets.$testRun();
      backgroundWork.use(isolateBackgroundWorkHost);
    }
  });

  test('[outbox-t116] on an isolate host a memory outbox made after the start is checked when it is made; on Node.js the texts name the pod only', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    backgroundWork.use(isolateBackgroundWorkHost);
    const warnings = recordWarnings();
    const lifecycle = testTool.lifecycle([OutboxHost]);
    await lifecycle.start();
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    // A write that asks for `main`, and an outbox attached by name: both fail where they are made.
    for (const make of [() => outboxes.get().in(), () => outboxes.attachMemory('late')]) {
      assert.throws(make, (e: unknown) => {
        testMatch.error({ code: 'leyyo.outbox.memory-refused' })(e);
        const params = (e as DeveloperError).params as MemoryParams;
        assert.equal(params.isTickOnly, true);
        assert.match(String(params.hint), /ends the isolate before a tick/);
        return true;
      });
    }
    assert.deepEqual(outboxes.names, [], 'a refused outbox is not kept');
    const late = outboxes.attachMemory('late', { memory: { reason: 'lossy notifications' } });
    await backgroundWork.settle();
    assert.equal(await late.tick(), 0);
    const logged = warnings.only('leyyo.outbox.memory.exception');
    assert.equal(logged.params.outbox, 'late');
    assert.equal(logged.params.isTickOnly, true);

    await lifecycle.stop();
    await testResets.$testRun();
    backgroundWork.use(nodeBackgroundWorkHost);
    warnings.clear();
    outboxes.attachMemory();
    const refusal = await refusalOf(testTool.lifecycle([OutboxHost]).start());
    const params = refusal.params as MemoryParams;
    assert.equal(params.isTickOnly, false);
    assert.doesNotMatch(String(params.hint), /isolate/);
    assert.match(String(params.fix), /OUTBOX_MEMORY_REASON='one pod'/);
    await testResets.$testRun();
    outboxes.attachMemory('main', { memory: { reason: 'one pod' } });
    const node = testTool.lifecycle([OutboxHost]);
    await node.start();
    await node.stop();
    const onNode = warnings.only('leyyo.outbox.memory.exception');
    assert.equal(onNode.params.isTickOnly, false);
    assert.doesNotMatch(String(onNode.params.hint), /isolate/);
  });

  test('[outbox-t117] in a process that never opens its outboxes the first write of a memory outbox is checked: refused without a reason, logged once with one', async () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    const warnings = recordWarnings();
    const early = outboxes.attachMemory('early');
    // Before the config stage the variable cannot be read: nothing is decided yet.
    early.in();
    config.load({ sources: [testTool.source({})] });
    assert.throws(() => early.in(), testMatch.error({ code: 'leyyo.outbox.memory-refused' }));
    const bare = outboxes.attachMemory();
    for (const use of [() => bare.in(), () => bare.runOnce()]) {
      assert.throws(use, (e: unknown) => {
        testMatch.error({ code: 'leyyo.outbox.memory-refused' })(e);
        assert.equal(((e as DeveloperError).params as MemoryParams).isTickOnly, false);
        return true;
      });
    }
    assert.deepEqual(await bare.stats(), await outboxes.attachMemory('empty').stats());

    const stated = outboxes.attachMemory('stated', { memory: { reason: 'one pod' } });
    stated.in();
    stated.in();
    assert.equal(await stated.runOnce(), 0);
    const logged = warnings.only('leyyo.outbox.memory.exception', 'over several writes');
    assert.equal(logged.params.outbox, 'stated');
    assert.equal(logged.params.reason, 'one pod');
  });
});
