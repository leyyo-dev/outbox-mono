🟩 leyyo
🟩 outbox
🟩 document
🟩 mongodb
🟩 couchbase
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental — 0.x, no stability promise yet.

# @leyyo/outbox-document

The store of `@leyyo/outbox` on a document store of `@leyyo/document`: MongoDB, Couchbase, Cosmos
DB, DynamoDB, Firestore. The messages are documents of one collection, written in the caller's
transaction, so they are committed or rolled back with the business documents.

```bash
npm install @leyyo/core @leyyo/outbox @leyyo/outbox-document @leyyo/document @leyyo/document-mongodb
```

## Use

```ts
import { documents } from '@leyyo/document';
import { outboxes } from '@leyyo/outbox';
import { OutboxDocument } from '@leyyo/outbox-document';

OutboxDocument.create().configure({ document: 'main' }).attach(); // `main` on `documents.get('main')`
OutboxDocument.create('billing')
  .configure({ document: 'main', collection: 'billing_outbox' })
  .attach();

await documents.get('main').transaction(async (tx) => {
  await tx.insert(orders, order.id, order);
  await outboxes.get().in(tx).publish('orders.order-created', order);
});
```

| Option                          | Default        | What it does                                                         |
| ------------------------------- | -------------- | -------------------------------------------------------------------- |
| `document`                      |                | the store of `@leyyo/document` whose transactions carry the messages |
| `collection`                    | `leyyo_outbox` | the collection; lowercase snake_case, several outboxes may share it  |
| `service`                       | the app's name | the application's name in the documents; its relay claims only those |
| `batchSize`, `maxAttempts`, ... | the settings   | the relay of this outbox (see `@leyyo/outbox`)                       |

The config `OUTBOX_DOCUMENT_*` (`OutboxDocumentConfig`), read at the first use of a store, gives
what the setup leaves out; the options in code win:

| Key                          | Default                                   | What it does                                            |
| ---------------------------- | ----------------------------------------- | ------------------------------------------------------- |
| `OUTBOX_DOCUMENT_COLLECTION` | `leyyo_outbox`                            | the collection of every document outbox that names none |
| `OUTBOX_DOCUMENT_SERVICE`    | `systemInfo.serviceName` of `@leyyo/core` | the application's name in the documents it writes       |

Write with `outboxes.get(name).in(tx)`, `tx` being the transaction of
`documents.get(document).transaction`; without a transaction the document is written on its own.
Anything that is not a transaction of `@leyyo/document` is refused
(`leyyo.outbox.document.invalid-transaction`); only its shape can be checked, so a transaction of
another document store is not told apart. A transaction of `@leyyo/document` has no hook after its
commit, so the relay finds a new message at its next round (`intervalMs`), not at once.

A store whose driver runs no transactions (`capabilities.hasTransactions`) is refused
(`leyyo.outbox.document.no-transactions`): at `attach()` when the store is attached already, else
when the outbox opens at the start.

## The collection

The schema step `outbox` (`leyyo run core.schema`) makes the collection and two indexes, or the
start does when `OUTBOX_SCHEMA_ON_START` (or `SCHEMA_ON_START`) says so:

- `ix_<collection>_due` on `outbox, service, dueAt, seq`: the due messages of a claim, oldest first;
- `ix_<collection>_order_key` on `outbox, service, orderKey, seq`: the older messages of a key.

A document store cannot tell whether a collection exists, so the start does not check it (no
`leyyo.outbox.missing-table`).

Each message is numbered by a counter document of the collection (`leyyo-outbox-seq`), taken
before the write and outside the transaction: "oldest first" never depends on the clocks of the
pods, and a rolled-back write only leaves a gap. Leases and retry times use the clock of the pod,
as a document store has no clock to ask; keep the clocks of the pods in sync (NTP).

A claim reads the due messages (`dueAt` passed) and replaces each with the CAS of its read, so of
two relays one wins; a driver that gives no CAS claims in a transaction. A message of an order key
is claimed only while every older message of its key and application still in the collection was
claimed by the same claim, so one claim takes the due messages of a key in order. A claim
reads at most four pages of candidates (at least 50 each), so a backlog held back by its keys costs
a bound per round.

### Two applications on one database

Each document keeps the application that wrote it (`service`), and a relay claims, changes and
counts only the messages of its own application, as `@leyyo/outbox-sql` does. When a service is
renamed while messages wait, set `OUTBOX_DOCUMENT_SERVICE` (or `service`) to the old name until
they are sent.

Developer errors: `leyyo.outbox.document.invalid-collection`,
`leyyo.outbox.document.invalid-transaction`, `leyyo.outbox.document.no-transactions`,
`leyyo.outbox.document.configured`, `leyyo.outbox.document.not-configured`.
