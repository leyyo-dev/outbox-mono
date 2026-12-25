import { afterEach, beforeEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  config,
  connections,
  DeveloperError,
  logger,
  ServiceUnavailableError,
  testResets,
} from '@leyyo/core';
import {
  type DocumentCapabilities,
  type DocumentCollection,
  documents,
  type DocumentQuery,
  DocumentScanLimitError,
} from '@leyyo/document';
import { DocumentMemory, DocumentMemorySetup } from '@leyyo/document/testing';
import { outboxes, outboxTargets, type OutboxDraft, type OutboxMessage } from '@leyyo/outbox';
import { OUTBOX_DOCUMENT_COLLECTION, OutboxDocument } from '@leyyo/outbox-document';
import { OutboxDocumentStore } from '../src/document-store.ts';

/** A memory store that acts as a driver without transactions. */
class DocumentWithoutTransactions extends DocumentMemory {
  static override create(name?: string): DocumentMemorySetup {
    return new DocumentMemorySetup(
      name,
      (settings, n) => new DocumentWithoutTransactions(n, settings),
      undefined,
    );
  }

  override get capabilities(): DocumentCapabilities {
    return { ...super.capabilities, hasTransactions: false };
  }
}

beforeEach(() => {
  // The store reads OutboxDocumentConfig at first use; outside a lifecycle the tests load it.
  if (!config.isLoaded) {
    config.load({ sources: [testTool.source({})] });
  }
});

afterEach(async () => {
  connections.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A memory document store, connected. */
async function database(): Promise<DocumentMemory> {
  const db = DocumentMemory.create('main').configure({}).attach();
  await db.connect();
  return db;
}

/** A target that records what it was given. */
function recordingTarget(): OutboxMessage[] {
  const sent: OutboxMessage[] = [];
  outboxTargets.define('fake', {
    send: (message) => {
      sent.push(message);
      return Promise.resolve();
    },
  });
  return sent;
}

const draft = (id: string, orderKey?: string): OutboxDraft => ({
  id,
  target: 'fake',
  connection: 'main',
  destination: id,
  payload: '1',
  orderKey,
  correlationId: undefined,
});

describe('outbox on a document store', () => {
  test('[outbox-t121] the schema step asks for its two indexes together, so a store that waits for each new index waits once', async () => {
    const db = await database();
    OutboxDocument.create('orders').configure({ document: 'main' }).attach();
    const asked: string[][] = [];
    const kind = Object.getPrototypeOf(db.collection('outbox')) as DocumentCollection;
    const ensure = vi.spyOn(kind, 'ensureIndexes').mockImplementation((indexes) => {
      asked.push(indexes.map((i) => i.name));
      return Promise.resolve();
    });
    try {
      await outboxes.applySchema();
    } finally {
      ensure.mockRestore();
    }
    assert.deepEqual(asked, [['ix_leyyo_outbox_due', 'ix_leyyo_outbox_order_key']]);
  });

  test('[outbox-t127] a long backlog behind a parked message of one key never holds the other messages', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    await store.write(undefined, [draft('head', 'k')]);
    await store.claim('relay', 1, 60_000);
    await store.fail('head', 'relay', { attempts: 1, name: 'TypeError' });
    await store.write(
      undefined,
      Array.from({ length: 450 }, (_v, index) => draft(`k${String(index)}`, 'k')),
    );
    await store.write(undefined, [draft('free'), draft('other', 'j')]);
    const claimed: string[] = [];
    for (let round = 0; round < 4 && claimed.length < 2; round++) {
      claimed.push(...(await store.claim(`relay-${String(round)}`, 100, 60_000)).map((r) => r.id));
    }
    assert.deepEqual(claimed, ['free', 'other']);
    // Once its head goes, the backlog of the key goes from its oldest on.
    assert.equal(await store.unpark({ ids: ['head'] }), 1);
    const next = await store.claim('relay-9', 3, 60_000);
    assert.deepEqual(
      next.map((r) => r.id),
      ['head', 'k0', 'k1'],
    );
  });

  test('[outbox-t134] a store that scans for the closed targets and refuses a long backlog still reaches the others', async () => {
    const db = DocumentMemory.create('main').configure({ isNarrow: true, scanLimit: 700 }).attach();
    await db.connect();
    const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    await store.write(
      undefined,
      Array.from({ length: 650 }, (_v, index) => ({
        ...draft(`d${String(index)}`, index === 0 ? 'k' : undefined),
        target: 'down',
      })),
    );
    await store.write(undefined, [draft('behind', 'k'), draft('free')]);
    const closed = [{ target: 'down', connection: 'main' }];
    const find = vi.spyOn(
      db.collection('outbox').constructor.prototype as DocumentCollection,
      'find',
    );
    onTestFinished(() => {
      find.mockRestore();
    });
    find.mockImplementationOnce(() => Promise.reject(new DocumentScanLimitError({ limit: 700 })));
    const claimed: string[] = [];
    for (let round = 0; round < 4 && claimed.length === 0; round++) {
      const rows = await store.claim(`relay-${String(round)}`, 100, 60_000, closed);
      claimed.push(...rows.map((r) => r.id));
    }
    assert.deepEqual(claimed, ['free']);
    // The query with the closed targets was tried once only.
    assert.equal(find.mock.calls.filter(([q]) => q?.where?.some((w) => 'or' in w)).length, 1);
  });

  /** The collection's `find` with `refuse` deciding which queries are over the scan limit. */
  const scanning = (
    db: DocumentMemory,
    refuse: (query: DocumentQuery, matching: number) => boolean,
  ): { readonly queries: DocumentQuery[] } => {
    const kind = db.collection('outbox').constructor.prototype as DocumentCollection;
    const real = Reflect.get(kind, 'find');
    const queries: DocumentQuery[] = [];
    const find = vi.spyOn(kind, 'find').mockImplementation(async function (
      this: DocumentCollection,
      query: DocumentQuery = {},
    ) {
      queries.push(query);
      const { where = [] } = query;
      const matching = (await real.call(this, { where })).length;
      if (refuse(query, matching)) {
        throw new DocumentScanLimitError({ limit: 100 });
      }
      return real.call(this, query);
    });
    onTestFinished(() => {
      find.mockRestore();
    });
    return { queries };
  };
  const hasOr = (query: DocumentQuery): boolean => query.where?.some((w) => 'or' in w) === true;

  test('[outbox-t136] a query leaves at most 10 closed targets out, so it stays in the limits of an expression; the claim passes the others', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    const closed = Array.from({ length: 25 }, (_v, index) => ({
      target: 'down',
      connection: `c${String(index)}`,
    }));
    await store.write(undefined, [
      ...closed.map((c, index) => ({ ...draft(`d${String(index)}`), ...c })),
      draft('free'),
    ]);
    const { queries } = scanning(db, () => false);
    const rows = await store.claim('relay', 10, 60_000, closed);
    assert.deepEqual(
      rows.map((r) => r.id),
      ['free'],
    );
    assert.deepEqual(
      queries.map((q) => q.where?.filter((w) => 'or' in w).length),
      [10],
    );
  });

  test('[outbox-t137] a process of its own for every tick goes past a long backlog of a closed target', async () => {
    const db = await database();
    const make = (): OutboxDocumentStore =>
      new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    const down = { target: 'down', connection: 'main' };
    await make().write(undefined, [
      ...Array.from({ length: 1500 }, (_v, index) => ({ ...draft(`d${String(index)}`), ...down })),
      draft('free'),
    ]);
    scanning(db, hasOr);
    // Without time for more than a few pages, the place is kept in the collection.
    const claimed: string[] = [];
    let claims = 0;
    while (claimed.length === 0 && claims < 20) {
      claims++;
      claimed.push(
        ...(await make().claim(`r${String(claims)}`, 50, 60_000, [down])).map((r) => r.id),
      );
    }
    assert.deepEqual([claimed, claims], [['free'], 10]);
    await make().release('free', `r${String(claims)}`);
    // With the time of a tick, the first claim goes on to it.
    const rows = await make().claim('tick', 50, 60_000, [down], Date.now() + 30_000);
    assert.deepEqual(
      rows.map((r) => r.id),
      ['free'],
    );
    // The time over, it stops after its few pages.
    assert.deepEqual(await make().claim('late', 50, 60_000, [down], Date.now() - 1), []);
    assert.deepEqual(await make().stats(), { backlog: 1501, parked: 0 });
  });

  test('[outbox-t138] a tick gives the claim the time it has left, a round of the loop none', async () => {
    const db = await database();
    const down = { target: 'down', connection: 'main' };
    let sent = 0;
    outboxTargets.define('down', {
      send: () => Promise.reject(new ServiceUnavailableError('down')),
    });
    outboxTargets.define('fake', {
      send: () => {
        sent++;
        return Promise.resolve();
      },
    });
    OutboxDocument.create('orders').configure({ document: 'main', collection: 'outbox' }).attach();
    await new OutboxDocumentStore('orders', 'main', 'outbox', () => db).write(undefined, [
      ...Array.from({ length: 1500 }, (_v, index) => ({ ...draft(`d${String(index)}`), ...down })),
      draft('free'),
    ]);
    scanning(db, hasOr);
    await assert.rejects(outboxes.get('orders').tick(), ServiceUnavailableError);
    assert.equal(sent, 1);
  });

  test('[outbox-t139] a due backlog over the scan limit of a store that sorts by a scan is claimed, oldest first', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    const down = { target: 'down', connection: 'main' };
    await store.write(undefined, [
      ...Array.from({ length: 2000 }, (_v, index) => ({
        ...draft(`k${String(index)}`, `key-${String(index % 7)}`),
        ...(index % 2 === 0 ? down : {}),
      })),
    ]);
    // DynamoDB: the documents come in the order of the hash of their keys, an order is a scan.
    const { queries } = scanning(db, (q, matching) => q.orderBy !== undefined && matching > 100);
    const rows = await store.claim('relay', 5, 60_000);
    assert.deepEqual(
      rows.map((r) => r.id),
      ['k0', 'k1', 'k2', 'k3', 'k4'],
    );
    await Promise.all(rows.map((r) => store.release(r.id, 'relay')));
    // The first of each key is for the closed target or behind one of it, but for the odd ones.
    const open = await store.claim('relay', 5, 60_000, [down]);
    assert.deepEqual(
      open.map((r) => r.id),
      ['k1', 'k3', 'k5'],
    );
    // The refusal is learned once.
    assert.equal(queries.filter((q) => q.orderBy !== undefined).length, 1);
  });

  test.each([1000, 4000, 8000])(
    '[outbox-t140] a claim keeps most of its lease for the sends, also when every query takes %i ms and samples are read',
    async (costMs) => {
      const db = await database();
      let now = 1_000_000_000_000;
      const clocks = [
        vi.spyOn(Date, 'now').mockImplementation(() => now),
        vi.spyOn(performance, 'now').mockImplementation(() => now),
      ];
      onTestFinished(() => {
        clocks.forEach((c) => {
          c.mockRestore();
        });
      });
      const make = (): OutboxDocumentStore =>
        new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
      const store = make();
      // A long backlog behind a parked message of its key, and one free message at its head.
      await store.write(undefined, [draft('head', 'k')]);
      await store.claim('x', 1, 60_000);
      await store.fail('head', 'x', { attempts: 1, name: 'E' });
      await store.write(undefined, [
        draft('free'),
        ...Array.from({ length: 2000 }, (_v, index) => draft(`w${String(index)}`, 'k')),
        draft('last'),
      ]);
      scanning(db, (q) => {
        now += costMs;
        return q.orderBy !== undefined;
      });
      // With and without the time of a tick: the first message is claimed and there is time for it.
      for (const untilMs of [undefined, now + 3_600_000]) {
        const rows = await make().claim('relay', 50, 60_000, [], untilMs);
        assert.deepEqual(
          rows.map((r) => r.id),
          ['free'],
        );
        // The lease counts from the first message taken.
        const heldMs = now - (rows.claimedAtMs ?? 0);
        assert.ok(heldMs <= 30_000, `${String(heldMs)} ms`);
        await store.release('free', 'relay');
      }
      // Once it is sent, claims of processes of their own reach the end of the backlog.
      await store.claim('sent', 1, 60_000);
      await store.delete('free', 'sent');
      const claimed: string[] = [];
      for (let round = 0; round < 60 && claimed.length === 0; round++) {
        const from = now;
        const rows = await make().claim(`r${String(round)}`, 50, 60_000, [], now + 3_600_000);
        claimed.push(...rows.map((r) => r.id));
        assert.ok(now - from <= 45_000, `${String(now - from)} ms`);
      }
      assert.deepEqual(claimed, ['last']);
    },
  );

  test.each([4000, 16_000, 31_000, 61_000])(
    '[outbox-t143] a free message goes however slow a query is (%i ms), alone and behind blocked ones; a slow query is warned of once',
    async (costMs) => {
      const db = await database();
      const sent = recordingTarget();
      let now = 1_000_000_000_000;
      let cost = 0;
      const kind = db.collection('outbox').constructor.prototype as DocumentCollection;
      const count = Reflect.get(kind, 'count');
      const spies = [
        vi.spyOn(Date, 'now').mockImplementation(() => now),
        vi.spyOn(performance, 'now').mockImplementation(() => now),
        vi.spyOn(kind, 'count').mockImplementation(function (this: DocumentCollection, ...args) {
          now += cost;
          return count.apply(this, args);
        }),
      ];
      onTestFinished(() => {
        spies.forEach((s) => {
          s.mockRestore();
        });
      });
      scanning(db, (q) => {
        now += q.orderBy === undefined ? cost : 0;
        return cost > 0 && q.orderBy !== undefined;
      });
      const lines = logger.$testCapture();
      OutboxDocument.create('orders')
        .configure({ document: 'main', collection: 'outbox' })
        .attach();
      const tick = (): Promise<number> => outboxes.get('orders').tick(new Date(now + 600_000));
      const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
      await store.write(undefined, [draft('free')]);
      cost = costMs;
      assert.equal(await tick(), 1);
      await tick();
      assert.equal(
        lines.filter((l) => JSON.stringify(l).includes('takes long')).length,
        costMs > 15_000 ? 1 : 0,
      );
      // 20 messages, each behind a parked one of its key, before a free one.
      cost = 0;
      const keys = Array.from({ length: 20 }, (_v, index) => `k${String(index)}`);
      await store.write(
        undefined,
        keys.map((k) => draft(`parked-${k}`, k)),
      );
      for (const row of await store.claim('x', 60, 60_000)) {
        await store.fail(row.id, 'x', { attempts: 1, name: 'E' });
      }
      await store.write(undefined, [...keys.map((k) => draft(`b-${k}`, k)), draft('last')]);
      cost = costMs;
      for (let index = 0; index < 40 && sent.length < 2; index++) {
        await tick();
      }
      assert.deepEqual(
        sent.map((m) => m.destination),
        ['free', 'last'],
      );
    },
  );

  test('[outbox-t141] a tick goes on until the end of the backlog, as long as its deadline allows', async () => {
    const db = await database();
    let sent = 0;
    const down = { target: 'down', connection: 'main' };
    outboxTargets.define('down', {
      send: () => Promise.reject(new ServiceUnavailableError('down')),
    });
    outboxTargets.define('fake', {
      send: () => {
        sent++;
        return Promise.resolve();
      },
    });
    OutboxDocument.create('orders').configure({ document: 'main', collection: 'outbox' }).attach();
    await new OutboxDocumentStore('orders', 'main', 'outbox', () => db).write(
      undefined,
      Array.from({ length: 3000 }, (_v, index) => ({
        ...draft(`d${String(index)}`),
        ...(index % 500 === 499 ? {} : down),
      })),
    );
    scanning(db, hasOr);
    await assert.rejects(
      outboxes.get('orders').tick(new Date(Date.now() + 3_600_000)),
      ServiceUnavailableError,
    );
    assert.equal(sent, 6);
  });

  test('[outbox-t142] a claim tells whether it stopped before the end of the due messages', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', 'outbox', () => db);
    const down = { target: 'down', connection: 'main' };
    await store.write(undefined, [
      ...Array.from({ length: 300 }, (_v, index) => ({ ...draft(`d${String(index)}`), ...down })),
      draft('free'),
    ]);
    scanning(db, hasOr);
    const first = await store.claim('relay', 10, 60_000, [down]);
    testMatch.same([first.length, first.hasMore], [0, true]);
    const second = await store.claim('relay', 10, 60_000, [down]);
    assert.deepEqual(
      second.map((r) => r.id),
      ['free'],
    );
    assert.equal(second.hasMore, false);
  });

  test('[outbox-t75] a message goes with a committed transaction, never with a rolled-back one', async () => {
    const db = await database();
    const sent = recordingTarget();
    OutboxDocument.create('orders').configure({ document: 'main' }).attach();
    await outboxes.applySchema();
    const outbox = outboxes.get('orders');
    const orders = db.collection('orders');
    const id = await db.transaction(async (tx) => {
      await tx.insert(orders, 'o1', { id: 'o1' });
      return outbox.in(tx).send('fake', 'orders.order-created', { id: 'o1' });
    });
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.insert(orders, 'o2', { id: 'o2' });
        await outbox.in(tx).send('fake', 'orders.order-created', { id: 'o2' });
        throw new TypeError('the work fails');
      }),
      TypeError,
    );
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(sent, [
      { id, connection: 'main', destination: 'orders.order-created', payload: { id: 'o1' } },
    ]);
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
    assert.equal(outbox.storeName, 'document:main');
  });

  test('[outbox-t76] a document store without transactions is refused at attach', async () => {
    await DocumentWithoutTransactions.create('main').configure({}).attach().connect();
    const error = testTool.errorOf(() =>
      OutboxDocument.create('orders').configure({ document: 'main' }).attach(),
    );
    assert.ok(error instanceof DeveloperError);
    assert.equal(error.code, 'leyyo.outbox.document.no-transactions');
    testMatch.like(error.params, { outbox: 'orders', document: 'main', tech: 'memory' });
    assert.equal(outboxes.find('orders'), undefined);
  });

  test('[outbox-t77] a store without transactions attached after the outbox fails its open', async () => {
    const store = new OutboxDocumentStore('orders', 'main', OUTBOX_DOCUMENT_COLLECTION, () =>
      documents.get('main'),
    );
    DocumentWithoutTransactions.create('main').configure({}).attach();
    const error = await testTool.rejectionOf(store.open());
    assert.ok(error instanceof DeveloperError);
    assert.equal(error.code, 'leyyo.outbox.document.no-transactions');
  });

  test('[outbox-t78] a transaction that is not one of @leyyo/document is refused', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', OUTBOX_DOCUMENT_COLLECTION, () => db);
    const error = await testTool.rejectionOf(
      store.write({ execute: () => undefined }, [draft('00000000-0000-4000-8000-000000000001')]),
    );
    assert.ok(error instanceof DeveloperError);
    assert.equal(error.code, 'leyyo.outbox.document.invalid-transaction');
    testMatch.same(await store.stats(), { backlog: 0, parked: 0 });
  });

  test('[outbox-t79] two applications on one collection relay and count only their own messages', async () => {
    const db = await database();
    const billing = new OutboxDocumentStore(
      'main',
      'main',
      'leyyo_outbox',
      () => db,
      () => 'billing',
    );
    const orders = new OutboxDocumentStore(
      'main',
      'main',
      'leyyo_outbox',
      () => db,
      () => 'orders',
    );
    await billing.applySchema();
    await billing.write(undefined, [draft('00000000-0000-4000-8000-000000000001', 'k')]);
    await orders.write(undefined, [
      draft('00000000-0000-4000-8000-000000000002', 'k'),
      draft('00000000-0000-4000-8000-000000000003'),
    ]);
    // The key `k` of billing does not hold back the message of `k` of orders.
    testMatch.same(
      (await orders.claim('relay-o', 10, 60_000)).map((r) => r.destination),
      ['00000000-0000-4000-8000-000000000002', '00000000-0000-4000-8000-000000000003'],
    );
    testMatch.same(
      (await billing.claim('relay-b', 10, 60_000)).map((r) => r.destination),
      ['00000000-0000-4000-8000-000000000001'],
    );
    testMatch.same(await billing.stats(), { backlog: 1, parked: 0 });
    testMatch.same(await orders.stats(), { backlog: 2, parked: 0 });
    // Another relay of orders never takes billing's message, nor holds it.
    assert.equal(await orders.delete('00000000-0000-4000-8000-000000000001', 'relay-b'), false);
  });

  test('[outbox-t80] OUTBOX_DOCUMENT_COLLECTION names the collection of an outbox whose code names none', async () => {
    const db = await database();
    recordingTarget();
    config.load({ sources: [testTool.source({ OUTBOX_DOCUMENT_COLLECTION: 'billing_outbox' })] });
    OutboxDocument.create('orders').configure({ document: 'main' }).attach();
    await outboxes.applySchema();
    await outboxes.get('orders').in().send('fake', 'a', 1);
    const found = await db.collection('billing_outbox').find({
      where: [{ path: 'outbox', op: 'eq', values: ['orders'] }],
    });
    assert.equal(found.length, 1);
    assert.equal((await db.collection(OUTBOX_DOCUMENT_COLLECTION).find({})).length, 0);
  });

  test('[outbox-t81] a collection that is not snake_case fails, from the code at once, from the config at first use', async () => {
    const db = await database();
    const atOnce = testTool.errorOf(
      () => new OutboxDocumentStore('orders', 'main', 'Bad-Collection', () => db),
    );
    assert.ok(atOnce instanceof DeveloperError);
    assert.equal(atOnce.code, 'leyyo.outbox.document.invalid-collection');
    const store = new OutboxDocumentStore(
      'orders',
      'main',
      () => 'Bad-Collection',
      () => db,
    );
    const later = await testTool.rejectionOf(store.stats());
    assert.ok(later instanceof DeveloperError);
    assert.equal(later.code, 'leyyo.outbox.document.invalid-collection');
  });

  test('[outbox-t82] a message another relay changed after the read is not claimed', async () => {
    const db = await database();
    const store = new OutboxDocumentStore('orders', 'main', OUTBOX_DOCUMENT_COLLECTION, () => db);
    const id = '00000000-0000-4000-8000-000000000001';
    await store.write(undefined, [draft(id)]);
    const collection = db.collection(OUTBOX_DOCUMENT_COLLECTION);
    // The memory store makes a collection object per call: the store gets this one each time.
    db.collection = () => collection;
    const find = collection.find.bind(collection);
    // The read of the claim answers, then another relay takes the message before the replace.
    collection.find = async (query) => {
      const found = await find(query);
      collection.find = find;
      await store.claim('other', 1, 60_000);
      return found;
    };
    testMatch.same(await store.claim('late', 1, 60_000), []);
    assert.equal(await store.delete(id, 'late'), false);
    assert.equal(await store.delete(id, 'other'), true);
  });
});
