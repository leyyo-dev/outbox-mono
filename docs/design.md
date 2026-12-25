# Design

The outbox of the Leyyo platform: a message written in the transaction of the business data, sent
by a relay after the commit. Decided by the user on 2026-12-07 (todo `outbox-1` to `outbox-6` of
leyyo/common-mono).

## 1. Why an area of its own

Before this repository two outboxes lived in other areas: `@leyyo/entity` kept the events of its
records in its own store, and `@leyyo/queue` kept jobs in a SQL table (`.outbox({ sql })`). The
broker had none, though a publish that must follow a database write is its most common need. The
outbox has nothing to do with records or queues: it is a table and a relay. This repository gives
every area one engine; entity moved onto it last (entity-800, 2026-12-11).

The queue moved on 2026-12-07: `add(queue, input, { tx })` of `@leyyo/queue` writes into an outbox
of this area (`main`, or `.outbox('name')` of the queue's setup), so `@leyyo/queue` depends on
`@leyyo/outbox` as a peer, and both are stable. The queue's own table (`.outbox({ sql })`) stays
deprecated until the queue's next major, not before 2027-06-07 (queue-300), since a stable package
keeps a deprecated API 6 months (the user, 2026-12-07).

It is not part of leyyo/core: the core is kept small (`prd.3`) and an outbox needs a database.

## 2. Not a data source

An outbox opens no connection of its own: it writes into the connection of the business data and
must use the caller's transaction there. So it is not a data source of the `dsr` rule (no
connection pool, no `eager`, no config section of a driver, no connection health of its own). It
is a store plugged into an area, as the store of `@leyyo/lock`, with several outboxes by name:

```ts
OutboxSql.create('orders').configure({ sql: 'main' }).attach();
OutboxSql.create('billing').configure({ sql: 'reports', table: 'billing_outbox' }).attach();

await sqls.get('main').transaction(async (tx) => {
  await tx.execute('INSERT INTO orders ...', [...]);
  await outboxes.get('orders').in(tx).publish('orders.order-created', order, { key: order.id });
});
```

For SQL writes with `in(tx)`, the transaction must be the current one on the configured
connection. Inside that scope callers can also pass the configured connection itself.
A foreign or expired transaction, or a connection passed outside its transaction, fails
before the row is inserted.

`outboxes.get(name)` answers `main` when no name is given. The tuning (batch, interval, attempts,
waits, lease) is `OutboxSettings`, changeable while running; a store's setup may override it.

## 3. The memory outbox

An outbox without a store keeps its messages in memory and sends them after the commit: through
`afterCommit` of a transaction of `@leyyo/sql`, at once outside a transaction. That is
"send after commit", not an outbox: a pod that dies loses what it held. So (the user, 2026-12-07):

- in `development` and `test` it runs with the developer warning `leyyo.outbox.memory`;
- in any other environment (`deployment.environment`, `production` until stated) it refuses to
  start unless `memory: { reason }` is given in code or `OUTBOX_MEMORY_REASON` is set, as the
  `insecure` exception of `transportPolicy`; the exception is warned about once
  (`leyyo.outbox.memory.exception`, with the reason).

Since 2026-12-23 this is the rule prd.12 (not preferred is not forbidden: a reason), checked the
same day against the three places a memory outbox is made: the start by `OutboxHost` (`open`), an
outbox attached after the start and the memory `main` a write asks for (both checked where they are
made, so a refused one is never kept). The reason is a text that is not empty, read and never
judged; an empty option no longer hides the variable (before, `memory: { reason: '' }` was refused
although `OUTBOX_MEMORY_REASON` was set). The `fix` leads with the one line that states a reason and
names a stored outbox second. Under the isolate host the same one reason covers the isolate's risk
too (section 5, "Tick-only on an isolate"). A process that never opens the outboxes
(no `OutboxHost`, no `outboxes.open`, `start` or `tick`) has no start to fail at, so there the
first write (`in`) or `runOnce` of a memory outbox checks it (the user, 2026-12-23): refused, the
write fails and keeps nothing; allowed, the line is logged then. Each outbox is checked and logged
once, whichever path comes first; a later write costs one lookup. A write before the config
stage is not checked yet (the variable cannot be read there); the start or the next write is.

`outboxes.get('main')` without an attached outbox makes a memory one, so an application can write
to an outbox before it picks a store.

## 4. Writing

A message names its target and its destination: `publish(topic, data, options)` goes to a broker
connection (`brokers.get(options.connection)`), `enqueue(queue, input, options)` to a queue
connection, `emit(type, data, { owner })` to `emit` of `@leyyo/webhook`, and
`call(client, method, path, options)` to `request` of the client `client` of `@leyyo/http`
(outbox-4, 2026-12-07). Further targets are defined with `outboxTargets.define(name, target)`;
pub/sub and MQTT get none, since their messages may be lost anyway (the user, 2026-12-07).

- The webhook target hands the message to the webhook area, which keeps it and delivers it to the
  owner's endpoints with its own schedule, signatures and pauses; the outbox only makes sure the
  emit happens after the commit. The outbox id is the emit's `key` unless the caller gives one, so
  a message the relay sends twice is emitted once. `@leyyo/webhook` is experimental (0.x), an
  optional peer.
- The HTTP target is for a third party or a service without a broker: the client gives the base
  URL, the token and the address guard, the message the method, the path, the body, the query and
  its own headers. Only methods that change something (`POST`, `PUT`, `PATCH`, `DELETE`); a read
  needs no outbox. The outbox id goes as `event-id` and as `Idempotency-Key` (unless the caller
  gives one), so a receiver that honours the draft (`@Idempotent` of `@leyyo/caller-idempotency`,
  most payment APIs) answers a second copy without doing the work again. Credentials never go into
  the payload: they would wait in the store; the client's `tokenProvider` adds them at the send
  (`authorization` is a reserved header of `HttpClient`).

A row keeps: an id (UUID), the outbox's name, the target, the connection, the destination, the
payload as JSON (with `key`, `dataVersion`, `headers`), the correlation id of the call that wrote
it, an `order_key` (the message's `key` when it has one), the time it was written by the
database's clock, and the relay's bookkeeping (`attempts`, `retry_at`, `parked_at`, `failure`,
`claimed_by`, `claimed_until`).

## 5. The relay

One engine, from the relays of queue and entity:

- Every pod may run a relay; a relay claims a message before it sends it (`claimed_by`,
  `claimed_until`, held for `leaseMs`), with a conditional update or a `SKIP LOCKED` lock. A relay stops starting sends
  when its local lease budget expires, measured from before the claim. A send that began inside
  the lease can still be in flight when a new relay takes the message. No leader is elected.
- The order: messages go oldest first. A message with an `order_key` never goes while an older
  message of the same key is unsent (waiting, failed or parked), so the messages of one record keep
  their order; messages without a key pass each other.
- A claim takes every due message of a key, in order (outbox-89, 2026-12-11): a message is
  claimable when each older one of its key is claimed by the same call, so the second event of an
  entity write no longer waits one `intervalMs`. A waiting, claimed or parked message holds the
  later ones. After a message of a key fails in a round, the relay gives back the later ones of its
  key unsent (no attempt counted), so they keep waiting behind it. The SQL store selects the rows
  whose older rows of the key are all due and drops a key at the first row its update misses; the
  document store counts the older messages of a key and compares with those it took.
- On PostgreSQL and MySQL 8 the SQL store claims with `FOR UPDATE SKIP LOCKED` (outbox-3,
  2026-12-18): one `UPDATE ... RETURNING` over the locked select on PostgreSQL, the locked select
  and one update in a `READ COMMITTED` transaction on MySQL (no gap locks against the writers).
  Relays pass each other's rows, and a claim of 100 is one or three round trips instead of 101; a
  measurement on 10 000 messages and 4 relays cut a claim from 36 to 3 ms (PostgreSQL) and from 88
  to 5 ms (MySQL), and the claims from 224 to 108. A keyed row is taken only when every older row
  of its key still in the table was locked by the same claim, since a row another relay holds is
  skipped, not seen. SQLite, SQL Server, Oracle and Spanner keep the conditional update per
  message; Spanner has no lock to skip. On MySQL the check of a key's older rows reads the index of
  the order: on the primary key it walked every deleted row not purged yet (a claim with 50 keys
  went from about 30 to 7 ms with one relay, 2026-12-18).
- An unavailable target (`ServiceUnavailableError`, 503) holds the messages of its target and
  connection, uncounted; the others of the batch go (2026-12-24, outbox-t124; before, the round
  stopped, and a partner that was down held every newer message). After a full batch the
  relay leaves the target alone for a time that doubles up to a minute, a tick until it ends, and
  the claims leave it out in their query (`closed` of `OutboxStore.claim`, 2026-12-25, outbox-t131,
  outbox-t133), so one try costs one batch however long the backlog is; putting its messages off
  one by one, until one shared moment, never got past 20 000 of them. The messages behind one left
  out, of its order key, wait. A store that ignores `closed` gets its messages put off (outbox-t132).
  Firestore answers the condition only by a scan: past its scan limit the document store passes the
  closed targets itself, 4 pages a claim (outbox-t134). Its query leaves out 10 closed targets at
  most (DynamoDB: 300 operators, 4 KB; outbox-t136), the place of a claim is kept in the collection
  for processes that live one tick (outbox-t137), and a store that sorts only by a scan is read in
  samples past its scan limit (outbox-t139). The lease counts from the first message taken
  and the claim stops within a quarter of it; without a message it stops at half of the time and keeps
  its place (outbox-t140, outbox-t143), and says with
  `hasMore` that it did not reach the end: the tick claims again then (outbox-t141). A SQL claim binds 4 parameters a closed target, 400 at
  most (outbox-t135). `unpark` of the store makes parked messages due again.
  The document store's claim reads on where the last one ended when blocked messages filled its
  pages (outbox-t127). Any other failure counts an attempt and waits (`retryMs`, doubled up to
  5 minutes through `retryTool`); after `maxAttempts` the message is parked and logged as an error.
  A `DeveloperError` parks it at the first failure, since a retry would not fix it (the user,
  2026-12-07), except the ones that say this pod does not know the target, client, connection or
  store of the message (outbox-t123, 2026-12-24): in a rolling deploy a pod of the version before
  claims messages only the new version can send, so they are counted and wait like any failure.
  A client status parks at the first failure too: an error with a client status (4xx) other than 408, 409, 423, 425 and 429
  (outbox-4): the target refused the message as it is (a 422 of an API, a webhook type that is
  not valid, a broker message too large), and nine more tries would be refused the same way.
- A cron deadline prevents new sends after the deadline, including after a slow claim. A send
  already in progress may still finish and be acknowledged.
- When acknowledging a send fails, the relay releases the unsent batch tail. The uncertain
  message stays under its existing lease and can be retried if it was not deleted.
- SQL claims recheck the selected attempt count and retry time in the update. A stale selection
  cannot claim a newly rescheduled row.
- A failed SQL batch claim tries to release just the rows acquired by that batch, including
  the row whose update failed to confirm (with `SKIP LOCKED`: every row of the claim's owner, new
  for each round). If cleanup fails, the rows become eligible at expiry.
- Each relay round sets a fresh claim owner. A late send can complete after the lease expires,
  but its delete, release and failure updates cannot affect a replacement claim. A round attempts
  to delete a sent message during stop. Stop signals the active round immediately, so it
  gives back unsent claims at the next message boundary.
- Delivery is at least once. The message's id travels as the `event-id` header, so a consumer drops
  a second copy.
- Leases are counted by the database's clock where the store has one, so clocks of pods that differ
  change nothing.
- A message is sent in a context of the correlation id that wrote it.

`OutboxHost` starts the relays once the start succeeded (`activationOutcome` of the serve hook)
and stops them at drain, within a share of the actual drain budget. Store opens and serve
activation that resolve after drain cannot start a relay. An explicit restart waits for the
previous round to settle, and a subsequent stop cancels that queued restart.

**Tick-only on an isolate** (entity-648, decided 2026-12-23; the sibling of the loops of
leyyo/entity-mono). Under `isolateBackgroundWorkHost` of `@leyyo/core` (an edge or function host,
where nothing may run between two calls) a started relay runs only through `tick`, driven by the
round `leyyo.outbox.relays` of `scheduledRounds`. Before, its loop was started unawaited and its
wait was a `backgroundWork.retryLater`, due at the next `runDue`: a round ran inside whatever call
came next, outside the deadline of a scheduled invocation, and the first round was frozen with the
call that started the relay, its claims left to their lease. `outboxes.isTickOnly` says so (the
host of `backgroundWork` is the isolate host, asked at `start`). On Node.js nothing changed: the
loop of the start, and a relay never started may be ticked by a CronJob.

- `relay.start()` then starts no loop, plans no wait and does not call `OutboxStore.listen`. It
  still tells `started` (once) and `stop` tells `stopped`: the hooks say that the outbox is
  attached to the lifecycle, not that a loop runs.
- `tick(deadline)` is the one place a message goes: awaited, no batch started after the deadline,
  the running batch ended between two messages when it comes (the rest given back), as since
  queue-290. The guard "a started relay sends nothing at a tick" only looks at a running loop.
- `stop()` ends a running tick between two messages (the unsent claims are given back, like a
  round of the loop) and waits for it within its budget. A tick ended so answers the messages of
  the batches it finished; a failure of the tick itself (an unavailable target) still goes to the
  tick's caller, never to the stop.
- Decided by proposal (2026-12-23): no second tick joins a running tick of the same outbox; it
  answers 0, on every host. Before, two ticks of one relay ran side by side and only the claims
  kept them apart. Two invocations of one isolate that overlap would double the claims' round
  trips for nothing, and the stop has one tick to wait for.
- Decided by proposal (2026-12-23): no listener on an isolate. The `LISTEN` of the SQL store
  (outbox-64) holds a connection of the pool, defers its first attempt and retries on
  `backgroundWork`; its only effect is to end the wait of a loop, and there is none. So
  `OutboxSqlStore.listen` is not called, and a write is sent at the next tick.
- Decided (the user, 2026-12-23): a wake starts nothing on an isolate. The wake of a commit
  (`afterCommit` of the writer, the memory store's own) only ends the wait of the loop; without a
  loop it is a flag nobody reads, never unawaited work. The message goes at the next tick, so the
  delay of a message on an edge host is the period of the platform cron. A write does not hand
  a round to `backgroundWork.defer` (the call's `waitUntil` would send right after the commit, at
  the price of a claim per writing call): the user chose the next tick.
- A memory outbox on an isolate keeps its messages until a tick of the same isolate; an isolate
  the platform ends before that loses them, which is the memory outbox's stated limit (section 3),
  only likelier there. Decided (the user, 2026-12-23, rule prd.12 "not preferred is not forbidden:
  a reason"): it is not refused under the isolate host, it is allowed with a reason, like every
  memory outbox outside `development` and `test` (section 3). No second option and no second
  variable: the one reason (`memory: { reason }`, `OUTBOX_MEMORY_REASON`) covers the setup. Under
  the isolate host the hint of `leyyo.outbox.memory-refused` and the line
  `leyyo.outbox.memory.exception` name both risks (the pod that dies, the isolate ended before a
  tick), both carry `isTickOnly`, and the `fix` leads with the one line and names a stored outbox
  second. `development` and `test` need no reason there either (outbox-t113 to outbox-t116).

Other work nobody awaited, checked the same day: the start of the relays after the activation
(`OutboxHost.start`) and of an outbox attached after the start go through `backgroundWork.defer`
already; the first `LISTEN` attempt is deferred and its retries are `retryLater` (not reached on
an isolate now); `stop` of `$testReset` is for tests only. The relay has no lease renewal (a round
stops starting sends when its lease budget is spent) and no cleanup of delivered rows (a sent row
is deleted in its round, awaited); a writer's notify is part of its transaction.

An outbox attached after the host's hooks (record-39, checked 2026-12-23): the host has no list
taken once, so nothing is left unopened. `OutboxHost.open` (`verify`) opens what is attached by
then, `OutboxHost.start` (`serve`) what was attached since, in the order of the attaches, and a
store that cannot open fails the start in both; an outbox attached while the application runs is
opened and its relay started as it is attached (`_add` of `outboxes`), its failure logged as an
error (`an outbox attached after the start could not start`) and never thrown into the caller of
`attach()`, and the next tick or start tries again. One difference from the start was closed the
same day: such an outbox now gets its table where the schema on start says so
(`OUTBOX_SCHEMA_ON_START` / `SCHEMA_ON_START`, on in `development` and `test`); before, it was
only checked and reported `leyyo.outbox.missing-table` in a development run that had made the
table of every outbox attached earlier. The memory check (prd.12) runs where a late memory outbox
is made, and the health check is registered at the attach, early or late. The stores keep no
connection of their own: the SQL and the document store ask their pool at every use
(`sqls.get`, `documents.get`), so an outbox attached before its source uses the connection the
source's host opened (outbox-t118 to outbox-t120).

## 6. Stores

`OutboxStore` is the contract (claim, delete, release, fail, stats, the schema step);
`outboxStoreSuite` of `@leyyo/outbox-testing/suite` checks it, on every store. Drivers:

- `@leyyo/outbox-sql` on a connection of leyyo/sql-mono: PostgreSQL, MySQL, SQLite, SQL Server,
  Oracle (2026-12-17) and Spanner (queue-289, 2026-12-18): Spanner's identity columns are
  bit-reversed, so there a row is ordered by its commit timestamp (`committed_at`,
  `PENDING_COMMIT_TIMESTAMP()`) and then by `seq`, its place in the writes of its pod, which only
  orders the rows of one transaction; rows of two transactions with one timestamp were concurrent,
  so either order is right. The table made by the schema step `outbox` (`leyyo run core.schema`) or at
  start where `OUTBOX_SCHEMA_ON_START` / `SCHEMA_ON_START` says so.
- `@leyyo/outbox-document` on leyyo/document-mono (outbox-5): a document per message in the
  write's `DocumentTransaction`; a driver without transactions is refused at attach (or at the
  start when its store is attached later). The order comes from a counter document of the
  collection (taken outside the transaction: a rollback leaves a gap), leases from the pod's clock;
  a claim is a replace with the CAS of its read. Like the SQL store it keeps `service` per message
  and reads `OUTBOX_DOCUMENT_COLLECTION` / `OUTBOX_DOCUMENT_SERVICE`.
- `EntityOutboxStore` of `@leyyo/entity/outbox` (leyyo/entity-mono, entity-800, 2026-12-11) on the
  outbox collection of the entity repositories, on every record store: the repositories write
  their events in the record's transaction, and `EntityOutbox.create().configure({ broker })`
  attaches it with a target of its own (`entity:<name>`). It keeps the entity's event shape and
  its order (a record's unsent events by revision and seq, taken while each is due), counts leases by the record
  store's clock and runs `outboxStoreSuite`. Unlike the SQL and document stores it keeps no
  `service`: the outbox collection belongs to one service's record store.

## 7. Observability

Metrics through `metricFactory`: `outbox_messages_total` by outbox, target and outcome (`sent`,
`failed`, `parked`), and `outbox_backlog` (a gauge set at the health check). A non-critical health
check per outbox (`outbox-<name>`) reads the backlog and the parked count; parked messages make it
`DOWN`, so the service turns `DEGRADED` and an operator looks.

Hooks (outbox-1, 2026-12-07; `docs/hooks.md` of leyyo/common-mono): `outboxes.hook(h)` takes an
`OutboxHook` or a transport (`outbox.started`, `outbox.stopped`, `outbox.parked`). A relay tells
when it starts (its store and its tuning) and stops, and a message tells when it is parked (its
id, target, connection, destination, attempts and the error's class name; never its payload).
The todo asked for hooks before a message is written and after it is sent; they were left out on
purpose: the hooks of leyyo carry metadata and changes, never traffic that grows with the work,
and never the values of the work. What is written and sent is counted by `outbox_messages_total`;
a check of every message before it is written belongs in the caller's code, in its transaction.
