import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import type { OutboxStore, OutboxTransaction } from '@leyyo/outbox';
import { outboxDraft } from '../draft.ts';

/** What a test of the suite runs on: an empty, opened store and how it writes. */
export interface OutboxSuiteSubject {
  readonly store: OutboxStore;
  /**
   * Runs `work` in a committed transaction of the store's database and answers the transaction to
   * write in; without it the suite writes outside a transaction.
   */
  readonly inTransaction?: (work: (tx: OutboxTransaction) => Promise<void>) => Promise<void>;
}

/** The lease of the tests: long enough that none ends by itself. */
const LEASE_MS = 60_000;

/**
 * The contract of an `OutboxStore` (`docs/design.md` section 6 of leyyo/outbox-mono): every store,
 * in this repository or in another area, runs it on an empty store per test.
 */
export function outboxStoreSuite(name: string, open: () => Promise<OutboxSuiteSubject>): void {
  /** Writes drafts through the subject's transaction, or outside one. */
  const write = async (
    subject: OutboxSuiteSubject,
    ...drafts: ReturnType<typeof outboxDraft>[]
  ): Promise<void> => {
    if (subject.inTransaction === undefined) {
      await subject.store.write(undefined, drafts);
      return;
    }
    await subject.inTransaction((tx) => subject.store.write(tx, drafts));
  };

  describe(`outbox store ${name}`, () => {
    test('[outbox-t27] a written message is claimed once, with what was written', async () => {
      const subject = await open();
      const draft = outboxDraft({ correlationId: 'corr-1', orderKey: 'k1', payload: '{"a":1}' });
      await write(subject, draft);
      const [row, ...rest] = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.deepEqual(rest, []);
      assert.deepEqual(row, { ...draft, attempts: 0 });
      assert.deepEqual(await subject.store.claim('relay-2', 10, LEASE_MS), []);
    });

    test('[outbox-t28] messages are claimed oldest first, up to the limit', async () => {
      const subject = await open();
      await write(subject, outboxDraft({ destination: 'a' }), outboxDraft({ destination: 'b' }));
      await write(subject, outboxDraft({ destination: 'c' }));
      const first = await subject.store.claim('relay-1', 2, LEASE_MS);
      assert.deepEqual(
        first.map((r) => r.destination),
        ['a', 'b'],
      );
      const second = await subject.store.claim('relay-1', 2, LEASE_MS);
      assert.deepEqual(
        second.map((r) => r.destination),
        ['c'],
      );
    });

    test('[outbox-t29] a deleted message is gone; only its holder deletes it', async () => {
      const subject = await open();
      const draft = outboxDraft();
      await write(subject, draft);
      await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.equal(await subject.store.delete(draft.id, 'relay-2'), false);
      assert.equal(await subject.store.delete(draft.id, 'relay-1'), true);
      assert.deepEqual(await subject.store.stats(), { backlog: 0, parked: 0 });
    });

    test('[outbox-t30] a released message is claimed again at once', async () => {
      const subject = await open();
      const draft = outboxDraft();
      await write(subject, draft);
      await subject.store.claim('relay-1', 10, LEASE_MS);
      await subject.store.release(draft.id, 'relay-2');
      assert.deepEqual(
        await subject.store.claim('relay-2', 10, LEASE_MS),
        [],
        'only the holder releases',
      );
      await subject.store.release(draft.id, 'relay-1');
      const again = await subject.store.claim('relay-2', 10, LEASE_MS);
      assert.deepEqual(
        again.map((r) => r.id),
        [draft.id],
      );
    });

    test('[outbox-t31] a failed message waits for its retry with its attempts counted', async () => {
      const subject = await open();
      const draft = outboxDraft();
      await write(subject, draft);
      await subject.store.claim('relay-1', 10, LEASE_MS);
      await subject.store.fail(draft.id, 'relay-1', {
        attempts: 1,
        name: 'TypeError',
        retryAfterMs: 0,
      });
      const [row] = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.equal(row?.attempts, 1);
      await subject.store.fail(draft.id, 'relay-1', {
        attempts: 2,
        name: 'TypeError',
        retryAfterMs: LEASE_MS,
      });
      assert.deepEqual(await subject.store.claim('relay-1', 10, LEASE_MS), [], 'it waits');
      assert.deepEqual(await subject.store.stats(), { backlog: 1, parked: 0 });
    });

    test('[outbox-t32] a parked message is never claimed and counts as parked', async () => {
      const subject = await open();
      const draft = outboxDraft();
      await write(subject, draft);
      await subject.store.claim('relay-1', 10, LEASE_MS);
      await subject.store.fail(draft.id, 'relay-1', { attempts: 10, name: 'TypeError' });
      assert.deepEqual(await subject.store.claim('relay-1', 10, LEASE_MS), []);
      assert.deepEqual(await subject.store.stats(), { backlog: 0, parked: 1 });
    });

    test('[outbox-t33] a message of a key waits while an older one of its key is unsent', async () => {
      const subject = await open();
      const first = outboxDraft({ orderKey: 'k1', destination: 'first' });
      await write(subject, first, outboxDraft({ orderKey: 'k1', destination: 'second' }));
      await write(subject, outboxDraft({ orderKey: 'k2', destination: 'other' }));
      const held = await subject.store.claim('relay-1', 1, LEASE_MS);
      assert.deepEqual(
        held.map((r) => r.destination),
        ['first'],
      );
      const claimed = await subject.store.claim('relay-2', 10, LEASE_MS);
      assert.deepEqual(
        claimed.map((r) => r.destination),
        ['other'],
        'a claimed one holds its key',
      );
      await subject.store.release(first.id, 'relay-1');
      await subject.store.claim('relay-1', 1, LEASE_MS);
      await subject.store.fail(first.id, 'relay-1', { attempts: 10, name: 'TypeError' });
      assert.deepEqual(
        await subject.store.claim('relay-1', 10, LEASE_MS),
        [],
        'a parked one holds its key',
      );
      await subject.store.release(first.id, 'relay-1');
    });

    test('[outbox-t34] a message whose older one of its key was sent goes next', async () => {
      const subject = await open();
      const first = outboxDraft({ orderKey: 'k1', destination: 'first' });
      await write(subject, first, outboxDraft({ orderKey: 'k1', destination: 'second' }));
      await subject.store.claim('relay-1', 1, LEASE_MS);
      await subject.store.delete(first.id, 'relay-1');
      const next = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.deepEqual(
        next.map((r) => r.destination),
        ['second'],
      );
    });

    test('[outbox-t90] a claim takes every due message of a key in order, up to its limit', async () => {
      const subject = await open();
      await write(
        subject,
        outboxDraft({ orderKey: 'k1', destination: 'a' }),
        outboxDraft({ orderKey: 'k1', destination: 'b' }),
        outboxDraft({ orderKey: 'k2', destination: 'x' }),
        outboxDraft({ orderKey: 'k1', destination: 'c' }),
      );
      const first = await subject.store.claim('relay-1', 2, LEASE_MS);
      assert.deepEqual(
        first.map((r) => r.destination),
        ['a', 'b'],
      );
      const second = await subject.store.claim('relay-2', 10, LEASE_MS);
      assert.deepEqual(
        second.map((r) => r.destination),
        ['x'],
        'c waits behind the claimed ones of its key',
      );
      for (const row of first) {
        assert.equal(await subject.store.delete(row.id, 'relay-1'), true);
      }
      const third = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.deepEqual(
        third.map((r) => r.destination),
        ['c'],
      );
    });

    test('[outbox-t91] a message of a key that waits for its retry holds the later ones', async () => {
      const subject = await open();
      const first = outboxDraft({ orderKey: 'k1', destination: 'first' });
      const second = outboxDraft({ orderKey: 'k1', destination: 'second' });
      await write(subject, first, second);
      const claimed = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.deepEqual(
        claimed.map((r) => r.destination),
        ['first', 'second'],
      );
      // What the relay does when the first one fails: it counts it and gives the second back.
      await subject.store.fail(first.id, 'relay-1', {
        attempts: 1,
        name: 'TypeError',
        retryAfterMs: LEASE_MS,
      });
      await subject.store.release(second.id, 'relay-1');
      assert.deepEqual(await subject.store.claim('relay-2', 10, LEASE_MS), []);
      assert.deepEqual(await subject.store.stats(), { backlog: 2, parked: 0 });
    });

    test('[outbox-t92] a parked message holds the later ones of its key; others go', async () => {
      const subject = await open();
      const first = outboxDraft({ orderKey: 'k1', destination: 'first' });
      await write(subject, first, outboxDraft({ orderKey: 'k1', destination: 'second' }));
      await write(subject, outboxDraft({ destination: 'free' }));
      await subject.store.claim('relay-1', 1, LEASE_MS);
      await subject.store.fail(first.id, 'relay-1', { attempts: 10, name: 'TypeError' });
      const claimed = await subject.store.claim('relay-1', 10, LEASE_MS);
      assert.deepEqual(
        claimed.map((r) => r.destination),
        ['free'],
      );
      assert.deepEqual(await subject.store.stats(), { backlog: 2, parked: 1 });
    });

    test('[outbox-t133] a claim leaves out the messages of closed targets and what waits behind them', async () => {
      const subject = await open();
      const to = (
        target: string,
        connection: string,
        destination: string,
        orderKey?: string,
      ): ReturnType<typeof outboxDraft> =>
        outboxDraft({
          target,
          connection,
          destination,
          ...(orderKey === undefined ? {} : { orderKey }),
        });
      await write(
        subject,
        // More than a batch of the oldest are for the closed targets.
        ...Array.from({ length: 6 }, (_v, index) => to('one', 'main', `down-${String(index)}`)),
        to('one', 'main', 'held', 'k1'),
        to('two', 'main', 'behind', 'k1'),
        to('one', 'other', 'other-connection'),
        to('two', 'main', 'other-target', 'k2'),
        to('three', 'main', 'closed-too'),
      );
      const closed = [
        { target: 'one', connection: 'main' },
        { target: 'three', connection: 'main' },
      ];
      assert.deepEqual(
        (await subject.store.claim('relay-1', 4, LEASE_MS, closed)).map((r) => r.destination),
        ['other-connection', 'other-target'],
      );
      // Open again: everything else goes, oldest first.
      assert.deepEqual(
        (await subject.store.claim('relay-1', 20, LEASE_MS, [])).map((r) => r.destination),
        [
          ...Array.from({ length: 6 }, (_v, index) => `down-${String(index)}`),
          'held',
          'behind',
          'closed-too',
        ],
      );
    });

    test('[outbox-t135] a claim takes as many closed targets as the relay gives, 100', async () => {
      const subject = await open();
      const closed = Array.from({ length: 100 }, (_v, index) => ({
        target: 'down',
        connection: `c${String(index)}`,
      }));
      const down = closed.map((c, index) =>
        outboxDraft({ ...c, destination: `down-${String(index)}`, orderKey: 'k' }),
      );
      // In two transactions: DynamoDB takes 100 documents in one.
      await write(subject, ...down.slice(0, 50));
      await write(subject, ...down.slice(50));
      await write(
        subject,
        outboxDraft({ target: 'up', destination: 'behind', orderKey: 'k' }),
        outboxDraft({ target: 'up', destination: 'free' }),
      );
      assert.deepEqual(
        (await subject.store.claim('relay-1', 4, LEASE_MS, closed)).map((r) => r.destination),
        ['free'],
      );
    });

    test('[outbox-t126] unpark makes parked messages due again, uncounted, by id or target', async (ctx) => {
      const subject = await open();
      const { store } = subject;
      if (store.unpark === undefined) {
        ctx.skip('the store has no unpark');
        return;
      }
      const drafts = [
        outboxDraft({ target: 'one' }),
        outboxDraft({ target: 'two' }),
        outboxDraft({ target: 'two' }),
        outboxDraft({ target: 'one' }),
      ];
      await write(subject, ...drafts);
      const rows = await store.claim('relay-1', 3, LEASE_MS);
      for (const row of rows) {
        await store.fail(row.id, 'relay-1', { attempts: 4, name: 'TypeError' });
      }
      assert.deepEqual(await store.stats(), { backlog: 1, parked: 3 });
      assert.equal(await store.unpark({ ids: [] }), 0);
      assert.equal(await store.unpark({ target: 'one' }), 1);
      const again = await store.claim('relay-2', 1, LEASE_MS);
      assert.deepEqual(
        again.map((r) => [r.id, r.attempts]),
        [[drafts[0]?.id, 0]],
      );
      assert.equal(await store.unpark({ ids: [drafts[2]?.id ?? '', drafts[3]?.id ?? ''] }), 1);
      assert.equal(await store.unpark({}), 1);
      assert.deepEqual(await store.stats(), { backlog: 4, parked: 0 });
    });

    test('[outbox-t35] of many relays claiming at once, each message goes to one', async () => {
      const subject = await open();
      await write(subject, ...Array.from({ length: 8 }, () => outboxDraft()));
      const claims = await Promise.all(
        Array.from({ length: 6 }, (_, index) =>
          subject.store.claim(`relay-${String(index)}`, 8, LEASE_MS),
        ),
      );
      const ids = claims.flat().map((r) => r.id);
      assert.equal(ids.length, 8);
      assert.equal(new Set(ids).size, 8);
    });
  });
}
