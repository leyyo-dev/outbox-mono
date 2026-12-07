import { randomUUID } from 'node:crypto';
import {
  asl,
  backgroundWork,
  BaseError,
  config,
  deployment,
  DeveloperError,
  developerWarnings,
  healthChecks,
  logger,
  schemaSteps,
  testResets,
} from '@leyyo/core';
import { OutboxMemoryConfig } from './config/outbox-memory.config.ts';
import { OutboxSchemaConfig } from './config/outbox-schema.config.ts';
import { memoryOutboxStore } from './memory-store.ts';
import { outboxMetrics } from './metrics.ts';
import { OutboxRelay, type OutboxRelayOptions } from './relay.ts';
import type { OutboxDraft, OutboxStats, OutboxStore, OutboxTransaction } from './store.ts';
import { outboxTargets } from './targets.ts';

/** The name of the outbox `outboxes.get()` answers without a name. */
export const OUTBOX_DEFAULT_NAME = 'main';

/** How an outbox is attached: the tuning of its relay and the exception of a memory outbox. */
export interface OutboxAttachOptions extends OutboxRelayOptions {
  /**
   * Lets a memory outbox run outside `development` and `test`, with the reason; it loses what it
   * holds when the pod dies. `OUTBOX_MEMORY_REASON` does the same for every memory outbox.
   */
  readonly memory?: { readonly reason: string };
}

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
}

/** A queue job written into the outbox: `add` of `@leyyo/queue` once sent. */
export interface OutboxEnqueueOptions {
  /** The queue connection; `main` by default. */
  readonly connection?: string;
  /** Jobs with the same order key are added in the order they were written. */
  readonly orderKey?: string;
}

/** Writes messages into an outbox in one transaction: `outboxes.get().in(tx)`. */
export interface OutboxWriter {
  /**
   * Writes a broker message; it is published once the transaction committed. Answers its outbox
   * id, sent as the `event-id` header.
   */
  publish(topic: string, data: unknown, options?: OutboxPublishOptions): Promise<string>;
  /**
   * Writes a queue job (the input of `add` of `@leyyo/queue`: `data` and its options); it is added
   * once the transaction committed. Answers its outbox id, sent as the `event-id` header.
   */
  enqueue(
    queue: string,
    input: { readonly data: unknown; readonly headers?: Readonly<Record<string, string>> },
    options?: OutboxEnqueueOptions,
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

/** One outbox: a store and the relay that empties it. */
export interface Outbox {
  /** Its name in `outboxes`. */
  readonly name: string;
  /** The name of its store, for logs: `memory`, `sql:main`. */
  readonly storeName: string;
  /** Writes in the caller's transaction; without one, outside any (where the store allows it). */
  in(tx?: OutboxTransaction): OutboxWriter;
  /** Sends one batch of the due messages by hand; answers how many it sent. */
  runOnce(): Promise<number>;
  /**
   * Sends batches until one is not full, for a platform cron; nothing while the relay loop runs.
   * No batch starts after `deadline`.
   */
  tick(deadline?: Date): Promise<number>;
  /** How many messages wait. */
  stats(): Promise<OutboxStats>;
}

/** The outboxes of the process, by name. */
export interface Outboxes {
  /**
   * The outbox of a name (`main` by default). Without an attached `main`, a memory outbox is
   * made for it (design section 3).
   * @throws {DeveloperError} `leyyo.outbox.unknown` for another name never attached;
   * `leyyo.outbox.memory-refused` when the memory `main` is made after the start outside
   * `development` and `test` without a reason, so the write that asked for it fails.
   */
  get(name?: string): Outbox;
  /** The outbox of a name, or `undefined`; makes none. */
  find(name?: string): Outbox | undefined;
  /** The names of the outboxes. */
  readonly names: readonly string[];
  /**
   * Adds an outbox on a store; the setups of the store packages call it
   * (`OutboxSql.create(name).configure({ sql }).attach()`). Started at once when the outboxes run.
   * @throws {DeveloperError} `leyyo.outbox.name-taken` for a name attached before;
   * `leyyo.outbox.invalid-name` for a name that is not kebab-case.
   */
  attach(name: string, store: OutboxStore, options?: OutboxAttachOptions): Outbox;
  /** Adds a memory outbox (design section 3); `outboxes.get()` makes `main` so by itself. */
  attachMemory(name?: string, options?: OutboxAttachOptions): Outbox;
  /**
   * Opens every store not opened yet: its table made first where the schema config says so, a
   * memory outbox checked against the environment. `OutboxHost` calls it in the start.
   * @throws {DeveloperError} `leyyo.outbox.memory-refused` for a memory outbox outside
   * `development` and `test` without a reason.
   */
  open(): Promise<void>;
  /**
   * Opens the stores not opened yet (`open`) and starts the relays. `OutboxHost` calls it once the
   * start of the application succeeded.
   * @throws {DeveloperError} `leyyo.outbox.memory-refused` for a memory outbox outside
   * `development` and `test` without a reason.
   */
  start(): Promise<void>;
  /** Stops the relays, each within `timeoutMs`. `OutboxHost` calls it at drain. */
  stop(timeoutMs?: number): Promise<void>;
  /** What the schema step `outbox` would make, for every store. */
  planSchema(): Promise<readonly string[]>;
  /** Makes the tables of every store. */
  applySchema(): Promise<void>;
  /** Only for tests: stops the relays and forgets every outbox. */
  $testReset(): void;
}

const NAME = /^[a-z][a-z0-9-]{0,62}$/;

const log = logger.named('leyyo.outbox.outboxes');

class OutboxImpl implements Outbox {
  readonly relay: OutboxRelay;

  constructor(
    readonly name: string,
    readonly store: OutboxStore,
    readonly options: OutboxAttachOptions,
    readonly isMemory: boolean,
  ) {
    this.relay = new OutboxRelay(name, store, options);
  }

  get storeName(): string {
    return this.store.name;
  }

  in(tx?: OutboxTransaction): OutboxWriter {
    return new OutboxWriterImpl(this, tx);
  }

  runOnce(): Promise<number> {
    return this.relay.runOnce();
  }

  tick(deadline?: Date): Promise<number> {
    return this.relay.tick(deadline);
  }

  stats(): Promise<OutboxStats> {
    return this.store.stats();
  }
}

class OutboxWriterImpl implements OutboxWriter {
  constructor(
    private readonly _outbox: OutboxImpl,
    private readonly _tx: OutboxTransaction | undefined,
  ) {}

  publish(topic: string, data: unknown, options: OutboxPublishOptions = {}): Promise<string> {
    const { connection, key, dataVersion, headers } = options;
    return this._write(
      'broker',
      topic,
      { key, data, dataVersion, headers },
      { connection, orderKey: key },
    );
  }

  enqueue(
    queue: string,
    input: { readonly data: unknown; readonly headers?: Readonly<Record<string, string>> },
    options: OutboxEnqueueOptions = {},
  ): Promise<string> {
    return this._write('queue', queue, { input }, options);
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
    await this._outbox.store.write(this._tx, [draft]);
    return draft.id;
  }
}

class OutboxesImpl implements Outboxes {
  private readonly _outboxes = new Map<string, OutboxImpl>();
  private _isStarted = false;
  /** Set by the first `open`: a memory outbox made since is checked when it is made. */
  private _isOpened = false;
  private readonly _opened = new WeakSet<OutboxImpl>();

  get names(): readonly string[] {
    return [...this._outboxes.keys()];
  }

  get(name = OUTBOX_DEFAULT_NAME): Outbox {
    const found = this._outboxes.get(name);
    if (found !== undefined) {
      return found;
    }
    if (name !== OUTBOX_DEFAULT_NAME) {
      throw new DeveloperError('leyyo.outbox.unknown', `No outbox ${name}`, {
        name,
        known: this.names,
        fix: `Attach it at start, e.g. OutboxSql.create('${name}').configure({ sql: 'main' }).attach() of @leyyo/outbox-sql.`,
      });
    }
    return this.attachMemory(name);
  }

  find(name = OUTBOX_DEFAULT_NAME): Outbox | undefined {
    return this._outboxes.get(name);
  }

  attach(name: string, store: OutboxStore, options: OutboxAttachOptions = {}): Outbox {
    return this._add(name, store, options, false);
  }

  attachMemory(name = OUTBOX_DEFAULT_NAME, options: OutboxAttachOptions = {}): Outbox {
    const holder: { outbox?: OutboxImpl } = {};
    const store = memoryOutboxStore(() => holder.outbox?.relay.wake());
    holder.outbox = this._add(name, store, options, true);
    return holder.outbox;
  }

  async open(): Promise<void> {
    this._isOpened = true;
    const isOnStart = schemaSteps.isOnStart(config.get(OutboxSchemaConfig).onStart);
    for (const outbox of this._outboxes.values()) {
      if (!this._opened.has(outbox)) {
        await this._open(outbox, isOnStart);
      }
    }
  }

  async start(): Promise<void> {
    if (this._isStarted) {
      return;
    }
    await this.open();
    this._isStarted = true;
    for (const outbox of this._outboxes.values()) {
      outbox.relay.start();
    }
  }

  async stop(timeoutMs?: number): Promise<void> {
    this._isStarted = false;
    await Promise.all([...this._outboxes.values()].map((o) => o.relay.stop(timeoutMs)));
  }

  async planSchema(): Promise<readonly string[]> {
    const lines: string[] = [];
    for (const store of this._stores()) {
      lines.push(...((await store.planSchema?.()) ?? []));
    }
    return lines;
  }

  async applySchema(): Promise<void> {
    for (const store of this._stores()) {
      await store.applySchema?.();
    }
  }

  $testReset(): void {
    for (const outbox of this._outboxes.values()) {
      void outbox.relay.stop(0);
    }
    this._outboxes.clear();
    this._isStarted = false;
    this._isOpened = false;
  }

  private _add(
    name: string,
    store: OutboxStore,
    options: OutboxAttachOptions,
    isMemory: boolean,
  ): OutboxImpl {
    if (!NAME.test(name)) {
      throw new DeveloperError(
        'leyyo.outbox.invalid-name',
        `The outbox name ${name} is not kebab-case`,
        {
          name,
          fix: "Name it in lowercase kebab-case, e.g. 'orders'.",
        },
      );
    }
    if (this._outboxes.has(name)) {
      throw new DeveloperError(
        'leyyo.outbox.name-taken',
        `The outbox ${name} is attached already`,
        {
          name,
          store: store.name,
          fix: 'Attach each outbox once, with a name of its own.',
        },
      );
    }
    const outbox = new OutboxImpl(name, store, options, isMemory);
    if (this._isOpened && isMemory) {
      // Made after the stores opened (a memory `main` made by its first write): checked here, so a
      // refused one fails the write that made it, never keeps a message it would not send.
      this._checkMemory(outbox);
    }
    this._outboxes.set(name, outbox);
    this._registerHealth(outbox);
    if (this._isStarted) {
      // Attached after the start: opened and started now.
      backgroundWork.defer(
        this._open(outbox, false, true)
          .then(() => {
            outbox.relay.start();
          })
          .catch((e: unknown) => {
            log.error('an outbox attached after the start could not start', BaseError.cast(e), {
              outbox: name,
            });
          }),
      );
    }
    return outbox;
  }

  /**
   * Opens the store of an outbox; a memory outbox is checked against the environment first, unless
   * `isChecked` says it was when it was made.
   */
  private async _open(outbox: OutboxImpl, isOnStart: boolean, isChecked = false): Promise<void> {
    if (outbox.isMemory && !isChecked) {
      this._checkMemory(outbox);
    } else if (isOnStart) {
      await outbox.store.applySchema?.();
    }
    await outbox.store.open();
    this._opened.add(outbox);
    log.info('outbox started', { outbox: outbox.name, store: outbox.store.name });
  }

  /** Design section 3: a warning in `development` and `test`, a reason everywhere else. */
  private _checkMemory(outbox: OutboxImpl): void {
    const environment = deployment.environment;
    if (environment === 'development' || environment === 'test') {
      developerWarnings.warn(
        'leyyo.outbox.memory',
        `The outbox ${outbox.name} keeps its messages in memory`,
        {
          outbox: outbox.name,
          hint: 'A memory outbox sends after the commit but loses what it holds when the pod dies; outside development and test it needs a reason.',
          fix: `Attach a store: OutboxSql.create('${outbox.name}').configure({ sql: 'main' }).attach() of @leyyo/outbox-sql.`,
        },
      );
      return;
    }
    const reason = outbox.options.memory?.reason ?? config.get(OutboxMemoryConfig).reason;
    if (reason === undefined || reason.trim() === '') {
      throw new DeveloperError(
        'leyyo.outbox.memory-refused',
        `The outbox ${outbox.name} would keep its messages in memory in ${environment}`,
        {
          outbox: outbox.name,
          environment,
          hint: 'A memory outbox loses the messages it holds when the pod dies, so it runs outside development and test only with a stated reason.',
          fix: `Attach a store (OutboxSql.create('${outbox.name}').configure({ sql: 'main' }).attach()), or state why memory is fine: attachMemory('${outbox.name}', { memory: { reason: '...' } }) or OUTBOX_MEMORY_REASON.`,
        },
      );
    }
    developerWarnings.warn(
      'leyyo.outbox.memory.exception',
      `The outbox ${outbox.name} keeps its messages in memory in ${environment}`,
      { outbox: outbox.name, environment, reason },
    );
  }

  /** A non-critical check per outbox: `DOWN` while messages are parked. */
  private _registerHealth(outbox: OutboxImpl): void {
    const name = `outbox-${outbox.name}`;
    if (healthChecks.has(name)) {
      return;
    }
    healthChecks.register({
      name,
      critical: false,
      check: async () => {
        const current = this._outboxes.get(outbox.name);
        if (current === undefined) {
          return { status: 'UP', details: { outbox: 'detached' } };
        }
        const stats = await current.store.stats();
        outboxMetrics.backlog(current.name, stats.backlog);
        const details = { store: current.store.name, ...stats };
        return { status: stats.parked > 0 ? 'DOWN' : 'UP', details };
      },
    });
  }

  private _stores(): OutboxStore[] {
    return [...this._outboxes.values()].filter((o) => !o.isMemory).map((o) => o.store);
  }
}

/** The outboxes of the process: `outboxes.get('orders').in(tx).publish(...)`. */
export const outboxes: Outboxes = new OutboxesImpl();

// The step `outbox` of `leyyo run core.schema`, the one deploy step of every package's schema.
schemaSteps.add({
  name: 'outbox',
  plan: () => outboxes.planSchema(),
  apply: () => outboxes.applySchema(),
});

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.outbox.outboxes', () => {
  outboxes.$testReset();
});
