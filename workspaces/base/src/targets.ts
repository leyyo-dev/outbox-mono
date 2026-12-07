import { DeveloperError, testResets } from '@leyyo/core';

/** The header that carries a message's outbox id, so a consumer drops a second copy. */
export const OUTBOX_EVENT_ID_HEADER = 'event-id';

/** A message as a relay hands it to its target. */
export interface OutboxMessage {
  /** The outbox id of the message. */
  readonly id: string;
  /** The connection of the target. */
  readonly connection: string;
  /** Where the target sends it: a topic, a queue. */
  readonly destination: string;
  /** What `in(tx).send(...)` was given, read back from JSON. */
  readonly payload: unknown;
}

/**
 * Sends the messages of one kind. A send that resolves deletes the message; one that throws
 * `ServiceUnavailableError` (503) stops the relay's round and the message waits uncounted; any
 * other error counts a failed try.
 */
export interface OutboxTarget {
  /** Sends one message. */
  send(message: OutboxMessage): Promise<void>;
}

/**
 * The targets of the outboxes: `broker` (`publish` of `@leyyo/broker`) and `queue` (`add` of
 * `@leyyo/queue`) are defined here, loaded when their first message is sent; further ones
 * (a webhook, an HTTP call) with `define`.
 */
export interface OutboxTargets {
  /**
   * Defines a target by name; a message written with `in(tx).send(name, ...)` goes through it.
   * @throws {DeveloperError} `leyyo.outbox.target-taken` for a name that is defined already.
   */
  define(name: string, target: OutboxTarget): void;
  /**
   * The target of a name.
   * @throws {DeveloperError} `leyyo.outbox.target-unknown` for a name never defined.
   */
  get(name: string): OutboxTarget;
  /** Whether a target of the name is defined. */
  has(name: string): boolean;
  /** Only for tests: forgets the targets defined with `define`; the built-in ones stay. */
  $testReset(): void;
}

/** The payload of a broker message, as `publish` of an outbox writes it. */
interface BrokerPayload {
  readonly key?: string;
  readonly data: unknown;
  readonly dataVersion?: number;
  readonly headers?: Readonly<Record<string, string>>;
}

/** The payload of a queue job, as `enqueue` of an outbox writes it. */
interface QueuePayload {
  readonly input: { readonly data: unknown } & Readonly<Record<string, unknown>>;
}

/** Publishes to a broker connection of `@leyyo/broker`, loaded with the first message. */
class BrokerTarget implements OutboxTarget {
  async send(message: OutboxMessage): Promise<void> {
    const { brokers } = await import('@leyyo/broker');
    const payload = message.payload as BrokerPayload;
    await brokers.get(message.connection).publish(message.destination, {
      ...payload,
      headers: { ...payload.headers, [OUTBOX_EVENT_ID_HEADER]: message.id },
    });
  }
}

/** Adds to a queue connection of `@leyyo/queue`, loaded with the first message. */
class QueueTarget implements OutboxTarget {
  async send(message: OutboxMessage): Promise<void> {
    const { queues } = await import('@leyyo/queue');
    const { input } = message.payload as QueuePayload;
    const headers = (input['headers'] ?? {}) as Readonly<Record<string, string>>;
    await queues.get(message.connection).add(message.destination, {
      ...input,
      headers: { ...headers, [OUTBOX_EVENT_ID_HEADER]: message.id },
    });
  }
}

const BUILT_IN: ReadonlyMap<string, OutboxTarget> = new Map<string, OutboxTarget>([
  ['broker', new BrokerTarget()],
  ['queue', new QueueTarget()],
]);

class OutboxTargetsImpl implements OutboxTargets {
  private readonly _own = new Map<string, OutboxTarget>();

  define(name: string, target: OutboxTarget): void {
    if (this.has(name)) {
      throw new DeveloperError('leyyo.outbox.target-taken', `The outbox target ${name} exists`, {
        name,
        fix: 'Give the target a name of its own; broker and queue are built in.',
      });
    }
    this._own.set(name, target);
  }

  get(name: string): OutboxTarget {
    const found = BUILT_IN.get(name) ?? this._own.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.outbox.target-unknown', `No outbox target ${name}`, {
        name,
        fix: `Define it at start: outboxTargets.define('${name}', { send: async (message) => ... }).`,
      });
    }
    return found;
  }

  has(name: string): boolean {
    return BUILT_IN.has(name) || this._own.has(name);
  }

  $testReset(): void {
    this._own.clear();
  }
}

/** The targets of the outboxes. */
export const outboxTargets: OutboxTargets = new OutboxTargetsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.outbox.targets', () => {
  outboxTargets.$testReset();
});
