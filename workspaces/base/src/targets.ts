import { DeveloperError, testResets } from '@leyyo/core';
import type { OutboxCallMethod } from './outbox-call-method.ts';

/** The header that carries a message's outbox id, so a consumer drops a second copy. */
export const OUTBOX_EVENT_ID_HEADER = 'event-id';

/**
 * The header an HTTP call of the outbox carries its id in too, unless the call gives one: the
 * `Idempotency-Key` of the IETF draft, which `@Idempotent` of `@leyyo/caller-idempotency` and many
 * public APIs read.
 */
export const OUTBOX_IDEMPOTENCY_HEADER = 'Idempotency-Key';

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
 * `ServiceUnavailableError` (503) lets the messages of its target and connection wait uncounted; any
 * other error counts a failed try.
 */
export interface OutboxTarget {
  /** Sends one message. */
  send(message: OutboxMessage): Promise<void>;
}

/**
 * The targets of the outboxes. Built in, each loaded when its first message is sent: `broker`
 * (`publish` of `@leyyo/broker`), `queue` (`add` of `@leyyo/queue`), `webhook` (`emit` of
 * `@leyyo/webhook`) and `http` (`request` of a client of `@leyyo/http`); further ones with
 * `define`.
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
  /** Epoch milliseconds. */
  readonly deadline?: number;
}

/** The payload of a queue job, as `enqueue` of an outbox writes it. */
interface QueuePayload {
  readonly input: {
    readonly data: unknown;
    readonly headers?: Readonly<Record<string, string>>;
    /** Epoch milliseconds. */
    readonly deadline?: number;
  };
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
    const headers = input.headers ?? {};
    await queues.get(message.connection).add(message.destination, {
      ...input,
      headers: { ...headers, [OUTBOX_EVENT_ID_HEADER]: message.id },
    });
  }
}

/** The payload of a webhook message, as `emit` of an outbox writes it. */
interface WebhookPayload {
  readonly owner: string;
  readonly data: unknown;
  readonly key?: string;
}

/**
 * Emits through `@leyyo/webhook`, loaded with the first message: the webhook's own store and sender
 * deliver it to the endpoints of the owner. Without a key of the caller the outbox id is the key,
 * so a message the relay sends twice is emitted once.
 */
class WebhookTarget implements OutboxTarget {
  async send(message: OutboxMessage): Promise<void> {
    const { webhooks } = await import('@leyyo/webhook');
    const { owner, data, key } = message.payload as WebhookPayload;
    await webhooks.emit({
      owner,
      type: message.destination,
      data,
      key: key ?? `outbox:${message.id}`,
    });
  }
}

/** The payload of an HTTP call, as `call` of an outbox writes it. */
interface HttpPayload {
  readonly method: OutboxCallMethod;
  readonly body?: unknown;
  readonly query?: Readonly<Record<string, string | number | boolean>>;
  readonly headers?: Readonly<Record<string, string>>;
}

/**
 * Calls a client of `@leyyo/http` (`httpClients.get(connection)`), loaded with the first message:
 * the client gives the base URL, the token, the timeout and the address guard; the message the
 * method, the path below the base URL, the body, the query and its own headers.
 */
class HttpTarget implements OutboxTarget {
  async send(message: OutboxMessage): Promise<void> {
    const { httpClients } = await import('@leyyo/http');
    const { method, body, query, headers = {} } = message.payload as HttpPayload;
    const hasKey = Object.keys(headers).some(
      (i) => i.toLowerCase() === OUTBOX_IDEMPOTENCY_HEADER.toLowerCase(),
    );
    await httpClients.get(message.connection).request(method, message.destination, {
      ...(body === undefined ? {} : { body }),
      ...(query === undefined ? {} : { query }),
      headers: {
        ...headers,
        [OUTBOX_EVENT_ID_HEADER]: message.id,
        ...(hasKey ? {} : { [OUTBOX_IDEMPOTENCY_HEADER]: message.id }),
      },
    });
  }
}

const BUILT_IN: ReadonlyMap<string, OutboxTarget> = new Map<string, OutboxTarget>([
  ['broker', new BrokerTarget()],
  ['queue', new QueueTarget()],
  ['webhook', new WebhookTarget()],
  ['http', new HttpTarget()],
]);

class OutboxTargetsImpl implements OutboxTargets {
  private readonly _own = new Map<string, OutboxTarget>();

  define(name: string, target: OutboxTarget): void {
    if (this.has(name)) {
      throw new DeveloperError('leyyo.outbox.target-taken', `The outbox target ${name} exists`, {
        name,
        fix: 'Give the target a name of its own; broker, queue, webhook and http are built in.',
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
