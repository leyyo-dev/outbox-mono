import { memoryOutboxStore } from '@leyyo/outbox';
import { outboxStoreSuite } from '@leyyo/outbox-testing/suite';

outboxStoreSuite('memory', () => Promise.resolve({ store: memoryOutboxStore() }));
