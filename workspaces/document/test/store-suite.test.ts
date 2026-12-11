import { afterEach } from 'vitest';
import { connections, testResets } from '@leyyo/core';
import type { DocumentTransaction } from '@leyyo/document';
import { DocumentMemory } from '@leyyo/document/testing';
import { outboxStoreSuite } from '@leyyo/outbox-testing/suite';
import { OutboxDocumentStore } from '../src/document-store.ts';

afterEach(async () => {
  connections.$testReset();
  await testResets.$testRun();
});

for (const isNarrow of [false, true]) {
  // Narrow: the memory store buffers the writes of a transaction, as a driver without native ones.
  outboxStoreSuite(`document (memory${isNarrow ? ', narrow' : ''})`, async () => {
    const db = DocumentMemory.create('main').configure({ isNarrow }).attach();
    await db.connect();
    const store = new OutboxDocumentStore('main', 'main', 'leyyo_outbox', () => db);
    await store.applySchema();
    return {
      store,
      inTransaction: (work) => db.transaction((tx: DocumentTransaction) => work(tx)),
    };
  });
}
