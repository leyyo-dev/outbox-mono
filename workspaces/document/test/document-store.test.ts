import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, connections, DeveloperError, testResets } from '@leyyo/core';
import { type DocumentCapabilities, type DocumentCollection, documents } from '@leyyo/document';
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
