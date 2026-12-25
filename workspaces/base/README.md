<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                       ░██   ░██
                       ░██   ░██
 ░███████ ░██    ░██░████████░████████  ░███████░██    ░██
░██    ░██░██    ░██   ░██   ░██    ░██░██    ░██░██  ░██
░██    ░██░██    ░██   ░██   ░██    ░██░██    ░██ ░█████
░██    ░██░██   ░███   ░██   ░███   ░██░██    ░██░██  ░██
 ░███████  ░█████░██    ░████░██░█████  ░███████░██    ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 outbox
🟩 transactional-outbox
🟩 relay
🟩 stable

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

# @leyyo/outbox

A message written in the same transaction as the business data, and sent by a relay after the
commit: to a broker (`@leyyo/broker`), a queue (`@leyyo/queue`), a webhook (`@leyyo/webhook`), an
HTTP call (`@leyyo/http`) or a target of the application's own. A rolled-back transaction sends nothing; a committed one is sent even when the pod dies right
after the commit, because the message waits in the store. The application attaches the store:
`@leyyo/outbox-sql` on PostgreSQL, MySQL or SQLite.

```bash
npm install @leyyo/core @leyyo/outbox @leyyo/outbox-sql @leyyo/sql @leyyo/sql-postgres
```

## Use

```ts
import { outboxes } from '@leyyo/outbox';
import { OutboxSql } from '@leyyo/outbox-sql';
import { sqls } from '@leyyo/sql';

OutboxSql.create().configure({ sql: 'main' }).attach(); // once, in the setup: the outbox `main`

await sqls.get('main').transaction(async (tx) => {
  await tx.execute('INSERT INTO orders (id, total) VALUES ($1, $2)', [id, total]);
  await outboxes.get().in(tx).publish('orders.order-created', { id, total }, { key: id }); // sent after the commit
  await outboxes
    .get()
    .in(tx)
    .enqueue('billing.send-invoice', { data: { orderId: id } });
});
```

`OutboxHost` puts the outboxes into the lifecycle: it opens the stores in the start (a store that
cannot open fails it), starts the relays once the start succeeded, and stops them at drain. An
outbox attached while the application runs is opened and started as it is attached, with the checks
of the start (its table made where `SCHEMA_ON_START` says so, else checked); a failure is logged as
an error, never thrown into the caller of `attach()`, and the next tick tries again.

| Method of `in(tx)`                               | What it writes                                                   |
| ------------------------------------------------ | ---------------------------------------------------------------- |
| `publish(topic, data, { connection, key, ... })` | a message for `brokers.get(connection).publish(topic, ...)`      |
| `enqueue(queue, { data, ... }, { orderKey })`    | a job for `queues.get(connection).add(queue, ...)`               |
| `emit(type, data, { owner, key })`               | a webhook for `webhooks.emit({ owner, type, data, key })`        |
| `call(client, method, path, options)`            | a call for `httpClients.get(client).request(method, path, ...)`  |
| `send(target, destination, payload, options)`    | a message for a target of `outboxTargets.define(name, { send })` |

Each answers the message's id; it travels as the `event-id` header, so a consumer drops a second
copy (delivery is at least once).

A message can wait in the outbox, so `publish` and `enqueue` take a `deadline` (a `Date` or epoch
milliseconds), the one of `publish` of `@leyyo/broker` and `add` of `@leyyo/queue`: it is kept as a
point in time and handed on when the relay sends, and the consumer does not run a message that
comes past it (outbox-t103, outbox-t104). A deadline that is no time is refused at the write
(outbox-t105).

```ts
await outboxes
  .get()
  .in(tx)
  .publish('orders.order-created', { id }, { deadline: new Date(Date.now() + 15 * 60_000) });
```

### Webhooks and HTTP calls

```ts
await sqls.get('main').transaction(async (tx) => {
  await tx.execute('UPDATE invoices SET paid = true WHERE id = $1', [id]);
  await outboxes.get().in(tx).emit('invoices.invoice-paid', { invoiceId: id }, { owner: orgId });
  await outboxes
    .get()
    .in(tx)
    .call('crm', 'POST', '/contacts', { body: { email }, orderKey: email });
});
```

- `emit` hands the webhook to `@leyyo/webhook` after the commit; its sender delivers it to the
  owner's endpoints, signs it and tries it again on its own schedule. The outbox id is the emit's
  `key` unless one is given, so a message the relay sends twice is emitted once. The application
  sets up `@leyyo/webhook` (its store and HTTP client) as its README says.
- `call` sends through a client the application attached (`new HttpClient({ name: 'crm', baseUrl,
tokenProvider }).attach()`), to a path below its base URL; `POST`, `PUT`, `PATCH` and `DELETE`
  only. The outbox id goes as `event-id` and as `Idempotency-Key` unless the call gives its own.
  Never put credentials into `headers`: they would wait in the store; the client's
  `tokenProvider` adds them when the call is sent.
- `@leyyo/webhook` and `@leyyo/http` are optional peers, loaded with the first message of their
  target; `@leyyo/webhook` is experimental (0.x).

## Several outboxes

An outbox has a name (kebab-case); `main` is the default. Attach one per database or per kind of
work, and write with `outboxes.get('billing').in(tx)`:

```ts
OutboxSql.create('billing').configure({ sql: 'billing', batchSize: 50, maxAttempts: 5 }).attach();
```

## The relay

- Every pod runs a relay for every outbox; a relay claims a message before sending it, so two pods
  never send one message at once. No leader is elected.
- Messages go oldest first. A message with an order key (the `key` of `publish`, the `orderKey` of
  `enqueue`, `emit`, `call` and `send`) waits while an older message of its key is unsent, parked ones included.
  One claim takes the due messages of a key together, in order, so the events of one write go in
  one round; when one of them fails, the round gives the later ones of its key back unsent, and
  they wait behind it.
- A target that answers `ServiceUnavailableError` (503) holds the messages of its target and
  connection only: they are given back, nothing is counted, and the others of the batch go. When
  the batch was full the next claims leave the target out (the time doubles, a minute at most), so
  a backlog of one target never fills a batch, however long it is; a message with the order key of
  one left out waits behind it. `runOnce` and `tick` throw the error once the
  other messages went. The health check names such targets in `unavailable` and is `DOWN` (not
  critical) once one was unavailable for 5 minutes. Any other failure waits `retryMs`, doubled up to 5 minutes, and parks the
  message after `maxAttempts`. A `DeveloperError` (a mistake in the code or its setup, such as an invalid
  queue name) parks it at the first failure, since a retry would not fix it; so does an error with
  a client status (4xx) other than 408, 409, 423, 425 and 429 (a 422 of an API, a webhook type
  that is not valid), since the target refuses the message as it is.
- **Behaviour change (2026-12-24):** a target, HTTP client, broker, queue connection or webhook store
  this pod does not know no longer parks the message at its first failure; it waits and is parked
  after `maxAttempts` like any other failure (outbox-t123). In a rolling deploy a pod of the version
  before may claim a message of a target only the new version has, and a parked message was sent by
  no pod. With the defaults (10 tries, 1 second doubled) it has about 8 minutes to reach a pod that
  knows the target; raise `maxAttempts` when a deploy takes longer. A name no pod knows is parked
  that much later, with a warning at every try.
- **Behaviour change (2026-12-24):** an unavailable target no longer stops the round for the
  others (outbox-t124, outbox-t128). Before, one partner that answered 503 held every newer message
  of the outbox, uncounted, with a green health check. The store leaves the closed targets out of
  its claim (the fourth argument of `OutboxStore.claim`; outbox-t131, outbox-t133). A tick gives
  its claim the time it may go on while it finds nothing (the fifth, `untilMs`; optional for a
  store, outbox-t138). A store of
  another package that does not know the argument keeps working: its messages of a closed target are
  put off one by one, and a tick ends after a batch that only did that, so a long backlog there
  takes several ticks to pass (outbox-t132).
- A claim returns the messages it took (`OutboxClaim`). A store that may stop before it saw every due
  message says so with `hasMore: true`, and a tick then claims again, also after a claim that took
  none (outbox-t141). A plain array, without it, stays right for a store that always looks at all.
  The relay counts `leaseMs` from the call of `claim`, or from `claimedAtMs` when the claim tells when
  it took its first message (outbox-t144); the sends run on the same lease.
- Give a `tick` of a cron a deadline (`tick(new Date(Date.now() + 50_000))`, below the limit of the
  platform). A tick goes on until it saw every due message, so over a long backlog of blocked
  messages (behind a parked one, of a target that is down) it reads all of it; without a deadline
  the platform cuts it, and the messages it had claimed wait for their lease.
- A parked message goes again with `unpark`, once what parked it is repaired:
  `await outboxes.get().unpark()` for all, `unpark({ target: 'http' })` or `unpark({ ids })` for
  some; its failures are counted from 0 again (outbox-t125). With the defaults a partner that
  refuses connections or times out (502, 504) is given up after about 8 minutes; raise
  `maxAttempts` for a longer outage. A store of another package without `unpark` is a developer
  error (`leyyo.outbox.unpark-unsupported`).
- A message is sent in the correlation id of the call that wrote it.
- `outbox.runOnce()` sends one batch by hand; `outbox.tick(deadline)` sends batches for a platform
  cron. On a platform without a long-running process (an edge `scheduled` handler, a CronJob),
  `OutboxHost` adds the round `leyyo.outbox.relays` to `scheduledRounds` of `@leyyo/core` at
  bootstrap: every tick runs `outboxes.tick(deadline)`, which empties each outbox in turn and
  starts no send after the deadline; where the relay loops run, the tick sends nothing
  (outbox-t96).
- Under `isolateBackgroundWorkHost` of `@leyyo/core` (`backgroundWork.use(isolateBackgroundWorkHost)`
  on an edge or function host; `outboxes.isTickOnly`) the relays are tick-only: started, a relay
  runs no loop, plans no wait and holds no `LISTEN`, since nothing there outlives the call that
  started it. Its messages go at the ticks, awaited by the `scheduled` handler and within its
  deadline: no batch starts after it and the running one ends between two messages. A write is
  sent at the next tick, so the delay is the period of the cron. The drain (`outboxes.stop`) ends a
  running tick between two messages and waits for it; a second tick of an outbox beside a running
  one sends nothing (outbox-t107 to outbox-t112). On Node.js nothing differs.

  ```ts
  backgroundWork.use(isolateBackgroundWorkHost);

  export default {
    async scheduled(
      controller: ScheduledController,
      env: Record<string, string>,
      ctx: ExecutionContext,
    ) {
      if (!config.isLoaded) {
        config.load({ env });
      }
      await lifecycle.startOnce();
      // Runs the round leyyo.outbox.relays, awaited; 25 s is this worker's own budget for a tick.
      await scheduledRounds.run({
        at: new Date(controller.scheduledTime),
        deadline: new Date(Date.now() + 25_000),
        waitUntil: ctx.waitUntil.bind(ctx),
      });
    },
  };
  ```

## The memory outbox

Without an attached store, `outboxes.get()` makes a memory outbox: it keeps the messages in the
process and sends them after the commit (`afterCommit` of a `@leyyo/sql` transaction, at once
without one). A pod that dies loses what it held. It is not the setup leyyo prefers, and it is not
forbidden: outside `development` and `test` it runs when you state a reason, and nothing more is
asked.

- in `development` and `test` it runs with the developer warning `leyyo.outbox.memory`;
- elsewhere the start fails with `leyyo.outbox.memory-refused` until a reason is stated, by one
  line: `OUTBOX_MEMORY_REASON='one pod'`, or `memory: { reason: 'one pod' }` given to
  `attachMemory`. The reason is a text that is not empty; it is read, never judged, and logged once
  at the start (`leyyo.outbox.memory.exception`). An application of several pods attaches a stored
  outbox instead (`@leyyo/outbox-sql`).
- on an edge or function host (`isolateBackgroundWorkHost`, tick-only) a memory outbox is allowed
  the same way, by the same one reason. It has a second risk there: its messages wait for a tick
  of the same isolate, and an isolate the platform ends before that tick loses them. The error and
  the line of the log name that risk and carry `isTickOnly: true` (outbox-t113 to outbox-t116).
- a memory `main` made by the first write after the start is checked when it is made: refused, the
  write fails with `leyyo.outbox.memory-refused` (and its transaction with it), so no message is
  kept that would never be sent (outbox-t39).

## Observability

- `outbox_messages_total{outbox, target, outcome}` (`sent`, `failed`, `parked`) and the
  gauge `outbox_backlog{outbox}`.
- A health check `outbox-<name>` per outbox, not critical: `DOWN` while it holds parked messages.

### Hooks

```ts
outboxes.hook({
  started: (e) => registry.outboxStarted(e), // { outbox, store, settings, service, pod, startedAt }
  stopped: (e) => registry.outboxStopped(e), // { outbox, runMs, stoppedAt, ... }
  parked: (e) => alerts.raise(e), // { outbox, id, target, connection, destination, attempts, error, ... }
});
outboxes.hook(httpHookTransport({ ... })); // or a transport: outbox.started, outbox.stopped, outbox.parked
```

- A hook runs after the work, is not awaited by it, and a hook that throws is logged and dropped:
  it never stops a relay (outbox-t48).
- There is no hook per message written or sent: that is traffic, counted by
  `outbox_messages_total`. A parked event names the message, never its payload (outbox-t47).

## Errors

Developer errors: `leyyo.outbox.unknown`, `leyyo.outbox.invalid-name`, `leyyo.outbox.name-taken`,
`leyyo.outbox.target-taken`, `leyyo.outbox.target-unknown`, `leyyo.outbox.invalid-input` (a
webhook without an owner, a call that changes nothing), `leyyo.outbox.memory-refused`,
`leyyo.outbox.memory-without-commit` (a memory outbox given a transaction it cannot follow).

## Config and settings

| Key                                       | Default                   | What it does                                  |
| ----------------------------------------- | ------------------------- | --------------------------------------------- |
| `OUTBOX_SCHEMA_ON_START`                  | `SCHEMA_ON_START` of core | makes the tables at the start                 |
| `OUTBOX_MEMORY_REASON`                    |                           | lets memory outboxes run outside dev and test |
| `leyyo.outbox.OutboxSettings.batchSize`   | `100`                     | messages a relay claims per round             |
| `leyyo.outbox.OutboxSettings.intervalMs`  | `1000`                    | the wait between rounds when nothing was due  |
| `leyyo.outbox.OutboxSettings.maxAttempts` | `10`                      | failures before a message is parked           |
| `leyyo.outbox.OutboxSettings.retryMs`     | `1000`                    | the first wait after a failure                |
| `leyyo.outbox.OutboxSettings.leaseMs`     | `60000`                   | how long a claim holds                        |

The options of `attach` (`batchSize`, `intervalMs`, ...) override the settings for one outbox.

A round that runs out of its lease (`leaseMs`) gives the rest of its claims back; when it sent
something, the next round runs at once instead of after `intervalMs` (outbox-t67).

A write wakes the relay of its pod once it is in the store: after the commit of its transaction
(`afterCommit` of a `@leyyo/sql` transaction, once per transaction and outbox), at once without a
transaction (outbox-t70). The message goes out within the time of one round instead of waiting up
to `intervalMs`. The relays of other pods still find it at their next round.

`leyyo run core.schema --dry-run` lists the statements of a missing table, and `outbox --dry-run:
up to date` when the SQL store finds it (outbox-63).

The schema step `outbox` (`leyyo run core.schema`) makes the tables of every outbox. A store that can
tell (`hasSchema` of `OutboxStore`, the SQL store) is asked at a start that does not make them, and
a missing table stops the start (`leyyo.outbox.missing-table`).
