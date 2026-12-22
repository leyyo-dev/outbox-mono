# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, and what it
brings to a team.

## Relays on several pods pass each other's messages: `SKIP LOCKED` claims (2026-12-18)

**Situation.** An order service runs four pods, each with an outbox relay on the same PostgreSQL
table. After an outage 10 000 messages wait. Every relay selects the oldest 100 and then tries to
take each one with an update of its own: four relays race for the same rows, most updates miss,
and each claim of 100 is 101 round trips.

**In NestJS.** NestJS has no outbox; a team writes its own relay, usually with a select and an
update per row, or elects one leader so only one pod sends.

**What Leyyo offers.** `@leyyo/outbox-sql` claims with `FOR UPDATE SKIP LOCKED` on PostgreSQL (one
`UPDATE ... RETURNING`) and MySQL 8 (a locked select and one update in a short `READ COMMITTED`
transaction). A relay skips the rows another relay is taking, so the four relays take four
different batches. Nothing changes in the application:

```ts
OutboxSql.create('orders').configure({ sql: 'main' }).attach();
```

**What it brings.**

- Measured on 10 000 messages with 4 relays: a claim of 100 took 3 ms instead of 36 ms on
  PostgreSQL and 5 ms instead of 88 ms on MySQL, with 108 claims instead of 224 and 310; the
  backlog drained about three times faster.
- No leader to elect: every pod relays, and adding pods adds throughput.
- The order of a key holds: a message of an order key is taken only when every older one of its
  key still in the table was locked by the same claim, so a row another relay holds keeps the
  later ones waiting.

**Why it is shaped this way.** A skipped row is not seen at all, so the check of a key's older
messages, which used to rely on the update missing, moved into the claim: the older rows of a key
must be among the rows the claim locked. MySQL has no `RETURNING`, so its claim is a transaction,
run as `READ COMMITTED` so its locks never take gaps that would hold up the business transactions
inserting new messages. SQLite has one writer per file, and SQL Server and Oracle keep the update
per message until a measurement asks for their own lock hints; Spanner has no lock to skip.

## The outbox on Spanner, in the order of the commits (2026-12-18)

**Situation.** A service keeps its data on Spanner and must publish an event with every order it
writes. Messages of one order must go in the order they were written, and Spanner's identity
columns are bit-reversed: a growing number would spread the writes, but it no longer tells which
row came first.

**In NestJS.** NestJS has no outbox; a team on Spanner writes its own, and usually orders the rows
by a client clock, which pods do not share.

**What Leyyo offers.** `@leyyo/outbox-sql` runs on a `@leyyo/newsql-spanner` connection like on
any other database (queue-289): the table and its indexes are made through `updateSchema` by the
schema step, and the rows are ordered by their commit timestamp, then by their place in the writes
of the pod.

```ts
NewsqlSpanner.create('main').configure(NEWSQL_SPANNER_CONFIG).attach();
OutboxSql.create('orders').configure({ sql: 'main' }).attach();
```

**What it brings.**

- The same outbox, the same relay and the same shared suite on Spanner as on PostgreSQL.
- The order is Spanner's own: a commit that another commit saw has a later timestamp, whichever
  pod made it, so no pod clock decides.

**Why it is shaped this way.** Spanner has no sequence that keeps its order, and a commit
timestamp is the one value that grows with the commits. Rows of one transaction share it, so a
counter of the pod orders them; rows of two transactions with the same timestamp were concurrent,
and either order is right. Spanner has no `SKIP LOCKED`, so the claim stays one conditional update
per message.

## A message that is worthless once late: a deadline through the outbox (2026-12-23)

**Situation.** A service writes "send the pickup reminder" with the order, in one transaction. The
broker is down for an hour; the relay then sends a reminder for a pickup that has passed.

**In NestJS.** No outbox and no message deadline in the framework; a hand-written outbox table gets
an `expires_at` column and the consumer a check of its own.

**What Leyyo offers.** `publish` and `enqueue` of an outbox take the `deadline` of `@leyyo/broker`
and `@leyyo/queue` (server-441). It is a point in time, never a time left, so the wait in the outbox
does not stretch it; the relay hands it on and the consumer side does not run a late message
(outbox-t103, outbox-t104, outbox-t105).

```ts
await outboxes.get().in(tx).publish('orders.pickup-reminder', { orderId }, { deadline: pickupAt });
```

**What it does not bring.** The relay still sends a message whose deadline passed; the broker or
the queue is the one that ends it, by its own rule (dead letters, `failed`).
