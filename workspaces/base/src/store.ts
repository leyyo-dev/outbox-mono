/**
 * The transaction a message is written in: what the store of the outbox takes (a transaction of
 * `@leyyo/sql` for `@leyyo/outbox-sql`). The outbox passes it to its store as it is; each store
 * says which it takes and refuses another.
 */
export type OutboxTransaction = object;

/** A message as the outbox hands it to its store to write. */
export interface OutboxDraft {
  /** A UUID; sent as the `event-id` header, so a consumer drops a second copy. */
  readonly id: string;
  /** The name of the target (`broker`, `queue`, or one of `outboxTargets.define`). */
  readonly target: string;
  /** The connection of the target (`brokers.get(connection)`); `main` by default. */
  readonly connection: string;
  /** Where the target sends it: a topic, a queue. */
  readonly destination: string;
  /** What the target sends, as JSON. */
  readonly payload: string;
  /**
   * The order key: a message with one never goes while an older message of the same key is
   * unsent. The message's `key` when it has one.
   */
  readonly orderKey: string | undefined;
  /** The correlation id of the call that wrote it; the relay sends it in a context of this id. */
  readonly correlationId: string | undefined;
}

/** What a claim took, oldest first. */
export interface OutboxClaim extends ReadonlyArray<OutboxRow> {
  /**
   * Whether the claim ended before it saw every due message: a tick goes on then, also when it
   * claimed none. A store that always looks at all of them leaves it out (a plain array).
   */
  readonly hasMore?: boolean;
  /**
   * When the first message was taken (epoch milliseconds), its lease with it, for a claim that may
   * look for long before: the relay counts the lease from there, else from the call of `claim`.
   */
  readonly claimedAtMs?: number | undefined;
}

/** A message a relay claimed: the draft and its failures so far. */
export interface OutboxRow extends OutboxDraft {
  /** The failures before this try. */
  readonly attempts: number;
}

/** Which parked messages `unpark` makes due again; a filter left out leaves none out. */
export interface OutboxUnparkFilter {
  /** Only the messages of these ids (the `id` of the log and of the `parked` hook). */
  readonly ids?: readonly string[];
  /** Only the messages of this target (`broker`, `queue`, `http`, ...). */
  readonly target?: string;
}

/** How many messages wait in an outbox. */
export interface OutboxStats {
  /** Messages not parked: due, waiting for a retry or claimed. */
  readonly backlog: number;
  /** Messages parked after their last try; an operator sends them again (`Outbox.unpark`). */
  readonly parked: number;
}

/** Where a message goes: its target and the connection of it. */
export interface OutboxRoute {
  readonly target: string;
  readonly connection: string;
}

/**
 * Where the messages of one outbox wait. Drivers implement it: `@leyyo/outbox-sql`, the memory
 * store of this package, a store of another area (leyyo/entity-mono). Every method is scoped to
 * the outbox the store was made for; several outboxes may share one table. A store whose table
 * several applications may share (one database) also keeps the application that wrote each message
 * and claims and counts only its own (`@leyyo/outbox-sql`, queue-291).
 *
 * Claims are atomic per message, also across pods: of many relays that claim a message at the
 * same moment, one gets it. Leases are counted by the store's clock where it has one.
 */
export interface OutboxStore {
  /** For logs: `memory`, `sql:main`. */
  readonly name: string;
  /** Resolves what the store is plugged into and checks it; called once, before the first use. */
  open(): Promise<void>;
  /** What the schema step `outbox` would make: one line per table or collection. */
  planSchema?(): Promise<readonly string[]>;
  /** Makes the table or collection when it is missing; may run again and on several pods. */
  applySchema?(): Promise<void>;
  /**
   * Whether the table or collection of the store exists; asked at the start when the schema is not
   * made there, so a missing table stops the start instead of every write (outbox-63). A store
   * that cannot tell leaves it out.
   */
  hasSchema?(): Promise<boolean>;
  /**
   * Wakes the relay when a message of its outbox is committed on another pod (outbox-64): a store
   * whose database pushes (PostgreSQL `LISTEN` in `@leyyo/outbox-sql`) calls `wake` for each, and
   * the relay still polls at its interval. Called when the relay loop starts; the answer is called
   * when the loop ends and releases what the store holds for it. A store that cannot leaves it out.
   */
  listen?(wake: () => void): () => Promise<void>;
  /**
   * Writes messages in the caller's transaction (`undefined`: outside one, where the store allows
   * it), so they are committed or rolled back with the caller's data.
   */
  write(tx: OutboxTransaction | undefined, drafts: readonly OutboxDraft[]): Promise<void>;
  /**
   * Claims up to `limit` messages that are due, oldest first, for `owner` and `leaseMs`: not
   * parked, past their retry time, not held by a lease that runs, and every older unsent message of
   * their order key claimed in the same call (outbox-89). So a claim may take every due message of
   * a key, in order, and a waiting, claimed or parked message holds the later ones of its key.
   *
   * The messages of a `closed` route are left out and hold the later ones of their key too. The
   * store leaves them out before it counts to `limit` (in its query), so a long backlog of a target
   * that is down never hides what is behind it (outbox-t133). The relay puts off the messages of a
   * store that does not know `closed`, one by one.
   *
   * `untilMs` (epoch milliseconds) is given by a tick: a store that reads a bounded number of
   * messages a claim may go on until then while it has found none to claim. The lease is what the
   * relay has for the claim and the sends together, so a claim that reads long ends well before it.
   */
  claim(
    owner: string,
    limit: number,
    leaseMs: number,
    closed?: readonly OutboxRoute[],
    untilMs?: number,
  ): Promise<OutboxClaim>;
  /** Deletes a sent message while `owner` holds it; `false` when it no longer does. */
  delete(id: string, owner: string): Promise<boolean>;
  /** Gives a claim back, so any relay takes the message next round. */
  release(id: string, owner: string): Promise<void>;
  /**
   * Counts a failure while `owner` holds the message: it waits `retryAfterMs` before the next try,
   * or is parked when `retryAfterMs` is `undefined`. `failure` is the error's class name.
   */
  fail(
    id: string,
    owner: string,
    failure: { readonly attempts: number; readonly name: string; readonly retryAfterMs?: number },
  ): Promise<void>;
  /**
   * Makes parked messages due again, with no failure counted, and answers how many; those of this
   * outbox (and application) only. A store that cannot leaves it out.
   */
  unpark?(filter: OutboxUnparkFilter): Promise<number>;
  /** How many messages wait. */
  stats(): Promise<OutboxStats>;
}
