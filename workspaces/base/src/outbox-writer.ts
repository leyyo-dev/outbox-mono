import { randomUUID } from 'node:crypto';
import { asl, DeveloperError } from '@leyyo/core';
import { type OutboxCallMethod, OutboxCallMethodItems } from './outbox-call-method.ts';
import type { OutboxDraft, OutboxStore, OutboxTransaction } from './store.ts';
import { outboxTargets } from './targets.ts';

/** Where a message goes besides its destination, and how it is ordered. */
export interface OutboxSendOptions {
  /** The connection of the target (`brokers.get(connection)`); `main` by default. */
  readonly connection?: string | undefined;
  /** The messages of one key go in the order they were written. */
  readonly orderKey?: string | undefined;
}

/** A broker message written into the outbox: `publish` of `@leyyo/broker` once sent. */
export interface OutboxPublishOptions {
  /** The broker connection; `main` by default. */
  readonly connection?: string;
  /** Messages with the same key keep their order, in the outbox and in the broker. */
  readonly key?: string;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
  /** Own headers; `event-id` is written by the outbox. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not run anymore (`deadline` of `publish` of
   * `@leyyo/broker`): a `Date` or epoch milliseconds. A message can wait in the outbox, so give it
   * as a point in time; it is kept as epoch milliseconds and handed on when the relay publishes.
   */
  readonly deadline?: Date | number;
}

/** A job as `enqueue` takes it: `data`, own headers and the deadline of `add` of `@leyyo/queue`. */
export interface OutboxEnqueueInput {
  /** The data of the job; it must survive JSON. */
  readonly data: unknown;
  /** Own headers; `event-id` is written by the outbox. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the job is not run anymore (`deadline` of `add` of `@leyyo/queue`): a
   * `Date` or epoch milliseconds, kept as epoch milliseconds and handed on when the relay adds it.
   */
  readonly deadline?: Date | number;
}

/** A queue job written into the outbox: `add` of `@leyyo/queue` once sent. */
export interface OutboxEnqueueOptions {
  /** The queue connection; `main` by default. */
  readonly connection?: string;
  /** Jobs with the same order key are added in the order they were written. */
  readonly orderKey?: string;
}

/** A webhook written into the outbox: `emit` of `@leyyo/webhook` once sent. */
export interface OutboxEmitOptions {
  /** Whose endpoints get it (`EmitInput.owner` of `@leyyo/webhook`). */
  readonly owner: string;
  /**
   * Makes the webhook one of its kind: a second emit with the key adds nothing. The outbox id by
   * default, so a message the relay sends twice is emitted once.
   */
  readonly key?: string;
  /** Webhooks with the same order key are emitted in the order they were written. */
  readonly orderKey?: string;
}

/** An HTTP call written into the outbox: `request` of a client of `@leyyo/http` once sent. */
export interface OutboxCallOptions {
  /** The body, sent as JSON; it must survive JSON. */
  readonly body?: unknown;
  /** The query of the call. */
  readonly query?: Readonly<Record<string, string | number | boolean>>;
  /**
   * Own headers; `event-id` is written by the outbox, and `Idempotency-Key` too unless given here.
   * No credentials: they would wait in the store; the client's `tokenProvider` adds them.
   */
  readonly headers?: Readonly<Record<string, string>>;
  /** Calls with the same order key are sent in the order they were written. */
  readonly orderKey?: string;
}

/** Writes messages into an outbox in one transaction: `outboxes.get().in(tx)`. */
export interface OutboxWriter {
  /**
   * Writes a broker message; it is published once the transaction committed. Answers its outbox
   * id, sent as the `event-id` header.
   * @throws {DeveloperError} `leyyo.outbox.invalid-input` for a deadline that is no time.
   */
  publish(topic: string, data: unknown, options?: OutboxPublishOptions): Promise<string>;
  /**
   * Writes a queue job (the input of `add` of `@leyyo/queue`: `data` and its options); it is added
   * once the transaction committed. Answers its outbox id, sent as the `event-id` header.
   */
  enqueue(
    queue: string,
    input: OutboxEnqueueInput,
    options?: OutboxEnqueueOptions,
  ): Promise<string>;
  /**
   * Writes a webhook of a type (`invoices.invoice-paid`); it is emitted through `@leyyo/webhook`
   * once the transaction committed, and the webhook's sender delivers it to the endpoints of the
   * owner. Answers its outbox id.
   * @throws {DeveloperError} `leyyo.outbox.invalid-input` for an empty owner or key.
   */
  emit(type: string, data: unknown, options: OutboxEmitOptions): Promise<string>;
  /**
   * Writes an HTTP call through the client `client` of `@leyyo/http` (`httpClients.get(client)`),
   * to a path below its base URL; it is sent once the transaction committed. Answers its outbox
   * id, sent as the `event-id` and the `Idempotency-Key` headers.
   * @throws {DeveloperError} `leyyo.outbox.invalid-input` for a method other than POST, PUT,
   * PATCH and DELETE.
   */
  call(
    client: string,
    method: OutboxCallMethod,
    path: string,
    options?: OutboxCallOptions,
  ): Promise<string>;
  /**
   * Writes a message for a target of `outboxTargets.define`; the payload must survive JSON.
   * @throws {DeveloperError} `leyyo.outbox.target-unknown` for a target never defined.
   */
  send(
    target: string,
    destination: string,
    payload: unknown,
    options?: OutboxSendOptions,
  ): Promise<string>;
}

/** The relays a transaction's commit wakes already: each once per transaction. */
const WOKEN = new WeakMap<object, Set<() => void>>();

/** @internal */
export class OutboxWriterImpl implements OutboxWriter {
  /**
   * @param _store The store the messages are written to.
   * @param _tx The caller's transaction, when the messages are written inside one.
   * @param _wake Wakes the relay of this pod once the messages are in the store: after the commit
   * of a transaction with `afterCommit` (a `@leyyo/sql` one), at once without a transaction
   * (outbox-64). Without it the relay finds them at its next round.
   */
  constructor(
    private readonly _store: OutboxStore,
    private readonly _tx: OutboxTransaction | undefined,
    private readonly _wake?: () => void,
  ) {}

  publish(topic: string, data: unknown, options: OutboxPublishOptions = {}): Promise<string> {
    const { connection, key, dataVersion, headers } = options;
    const deadline = this._deadlineOf(options.deadline, topic);
    if (deadline instanceof DeveloperError) {
      return Promise.reject(deadline);
    }
    return this._write(
      'broker',
      topic,
      { key, data, dataVersion, headers, deadline },
      { connection, orderKey: key },
    );
  }

  enqueue(
    queue: string,
    input: OutboxEnqueueInput,
    options: OutboxEnqueueOptions = {},
  ): Promise<string> {
    const deadline = this._deadlineOf(input.deadline, queue);
    if (deadline instanceof DeveloperError) {
      return Promise.reject(deadline);
    }
    return this._write('queue', queue, { input: { ...input, deadline } }, options);
  }

  /**
   * A deadline as the store keeps it: epoch milliseconds, since a `Date` would come back from
   * JSON as text. `undefined` stays out of the JSON; a time that is none is refused at the write,
   * not when the relay sends.
   */
  private _deadlineOf(
    deadline: Date | number | undefined,
    destination: string,
  ): number | undefined | DeveloperError {
    if (deadline === undefined) {
      return undefined;
    }
    const at = deadline instanceof Date ? deadline.getTime() : deadline;
    return Number.isFinite(at)
      ? at
      : new DeveloperError('leyyo.outbox.invalid-input', 'A deadline is a point in time', {
          destination,
          fix: 'Give a valid Date or epoch milliseconds: { deadline: new Date(Date.now() + 60_000) }; leave it out for a message without a deadline.',
        });
  }

  emit(type: string, data: unknown, options: OutboxEmitOptions): Promise<string> {
    const { owner, key, orderKey } = options;
    if (owner === '' || key === '') {
      return Promise.reject(
        new DeveloperError(
          'leyyo.outbox.invalid-input',
          'A webhook has an owner and no empty key',
          {
            type,
            fix: 'Give the owner whose endpoints get it: in(tx).emit(type, data, { owner: orgId }); leave key out for the outbox id.',
          },
        ),
      );
    }
    return this._write('webhook', type, { owner, data, key }, { orderKey });
  }

  call(
    client: string,
    method: OutboxCallMethod,
    path: string,
    options: OutboxCallOptions = {},
  ): Promise<string> {
    if (!(OutboxCallMethodItems as readonly string[]).includes(method)) {
      return Promise.reject(
        new DeveloperError('leyyo.outbox.invalid-input', 'An outbox call changes something', {
          method,
          fix: `Use one of ${OutboxCallMethodItems.join(', ')}; a read needs no outbox.`,
        }),
      );
    }
    const { body, query, headers, orderKey } = options;
    return this._write(
      'http',
      path,
      { method, body, query, headers },
      { connection: client, orderKey },
    );
  }

  send(
    target: string,
    destination: string,
    payload: unknown,
    options: OutboxSendOptions = {},
  ): Promise<string> {
    // Asked now, so a message nobody could send is never written.
    outboxTargets.get(target);
    return this._write(target, destination, payload, options);
  }

  private async _write(
    target: string,
    destination: string,
    payload: unknown,
    options: OutboxSendOptions,
  ): Promise<string> {
    const draft: OutboxDraft = {
      id: randomUUID(),
      target,
      connection: options.connection ?? 'main',
      destination,
      payload: JSON.stringify(payload),
      orderKey: options.orderKey,
      correlationId: asl.correlationId,
    };
    await this._store.write(this._tx, [draft]);
    this._wakeAfterCommit();
    return draft.id;
  }

  /** Wakes the relay after the commit, once per transaction, or now without one. */
  private _wakeAfterCommit(): void {
    const wake = this._wake;
    if (wake === undefined) {
      return;
    }
    const tx = this._tx;
    if (tx === undefined) {
      wake();
      return;
    }
    const hooks = tx as { afterCommit?: unknown };
    const woken = WOKEN.get(tx) ?? new Set<() => void>();
    if (typeof hooks.afterCommit !== 'function' || woken.has(wake)) {
      return;
    }
    woken.add(wake);
    WOKEN.set(tx, woken);
    (hooks.afterCommit as (work: () => void) => void).call(tx, wake);
  }
}
