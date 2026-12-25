import {
  backgroundWork,
  BaseError,
  config,
  deployment,
  DeveloperError,
  developerWarnings,
  healthChecks,
  type HookAddOptions,
  type HookTransport,
  logger,
  schemaSteps,
  testResets,
} from '@leyyo/core';
import { OutboxMemoryConfig } from './config/outbox-memory.config.ts';
import { OutboxSchemaConfig } from './config/outbox-schema.config.ts';
import { outboxHooks, type OutboxHook } from './hooks.ts';
import { memoryOutboxStore } from './memory-store.ts';
import { outboxMetrics } from './metrics.ts';
import { type OutboxWriter, OutboxWriterImpl } from './outbox-writer.ts';
import { OutboxRelay, type OutboxRelayOptions } from './relay.ts';
import type { OutboxStats, OutboxStore, OutboxTransaction, OutboxUnparkFilter } from './store.ts';

/** The name of the outbox `outboxes.get()` answers without a name. */
export const OUTBOX_DEFAULT_NAME = 'main';

/** What a memory outbox risks on every host. */
const MEMORY_RISK =
  'A memory outbox sends after the commit but loses the messages it holds when the pod dies';

/** The second risk under `isolateBackgroundWorkHost`, where a message waits for a tick. */
const MEMORY_RISK_ON_ISOLATE = `${MEMORY_RISK}, and on this host (isolateBackgroundWorkHost, tick-only) also when the platform ends the isolate before a tick sends them`;

/** How an outbox is attached: the tuning of its relay and the exception of a memory outbox. */
export interface OutboxAttachOptions extends OutboxRelayOptions {
  /**
   * Lets a memory outbox run outside `development` and `test`, with the reason (a text that is not
   * empty; read, never judged); it loses what it holds when the pod dies and, under
   * `isolateBackgroundWorkHost`, when the isolate ends before a tick. `OUTBOX_MEMORY_REASON` does
   * the same for every memory outbox; the one reason covers both risks.
   */
  readonly memory?: { readonly reason: string };
}

/** One outbox: a store and the relay that empties it. */
export interface Outbox {
  /** Its name in `outboxes`. */
  readonly name: string;
  /** The name of its store, for logs: `memory`, `sql:main`. */
  readonly storeName: string;
  /** Writes in the caller's transaction; without one, outside any (where the store allows it). */
  in(tx?: OutboxTransaction): OutboxWriter;
  /**
   * Sends one batch of the due messages by hand; answers how many it sent. The messages of an
   * unavailable target wait and the others of the batch go; its error is thrown at the end.
   */
  runOnce(): Promise<number>;
  /**
   * Sends batches until one is not full, for a platform cron, and resolves when it is done; nothing
   * while the relay loop runs (started on Node.js) or another tick of this outbox runs. Under
   * `isolateBackgroundWorkHost` (`outboxes.isTickOnly`) the relay has no loop, so this is the only
   * place its messages go. No batch starts after `deadline` and the one running ends between two
   * messages when it comes; a send already in progress can finish and be acknowledged.
   */
  tick(deadline?: Date): Promise<number>;
  /**
   * Makes parked messages due again once what parked them is repaired (a partner that was down
   * longer than the tries, a wrong address), with no failure counted: all of them, or those of the
   * filter. Answers how many.
   * @throws {DeveloperError} `leyyo.outbox.unpark-unsupported` for a store that cannot.
   */
  unpark(filter?: OutboxUnparkFilter): Promise<number>;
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
   * Whether the relays run only through `tick`: the host of `backgroundWork` is
   * `isolateBackgroundWorkHost` of `@leyyo/core` (an edge or function host, where nothing may run
   * between two calls). A relay asks it at its start and then runs no loop, plans no wait and
   * listens to no push of its store; the round `leyyo.outbox.relays` sends its messages.
   */
  readonly isTickOnly: boolean;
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
   * start of the application succeeded. Under `isolateBackgroundWorkHost` (`isTickOnly`) a started
   * relay runs no loop: its messages go at `tick`.
   * @throws {DeveloperError} `leyyo.outbox.memory-refused` for a memory outbox outside
   * `development` and `test` without a reason.
   */
  start(): Promise<void>;
  /**
   * Stops the relays and waits for their running rounds and ticks, each within `timeoutMs`.
   * `OutboxHost` calls it at drain.
   */
  stop(timeoutMs?: number): Promise<void>;
  /**
   * Empties every outbox once, for a tick of a platform cron (an edge `scheduled` handler, a
   * CronJob), without a loop of its own: opens the stores not opened yet, then runs `tick(deadline)`
   * of each outbox in the order they were attached, each after the one before, and answers how many
   * messages were sent. An outbox whose relay loop runs (started on Node.js) sends nothing here;
   * under `isolateBackgroundWorkHost` no relay has a loop and every outbox is emptied here. None is
   * ticked once `deadline` passed. A failed outbox is logged and the others still run; it never
   * rejects. The round `leyyo.outbox.relays` of `scheduledRounds` (added by `OutboxHost` at
   * bootstrap) calls it.
   */
  tick(deadline?: Date): Promise<number>;
  /**
   * Attaches a hook (`OutboxHook`: a relay started or stopped, a message parked) or a transport,
   * which sends them on `outbox.started`, `outbox.stopped` and `outbox.parked`. Only the
   * application attaches (`docs/hooks.md` of leyyo/common-mono).
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hook: OutboxHook | HookTransport, options?: HookAddOptions): void;
  /** What the schema step `outbox` would make, for every store. */
  planSchema(): Promise<readonly string[]>;
  /** Makes the tables of every store. */
  applySchema(): Promise<void>;
  /** Only for tests: stops the relays and forgets every outbox. */
  $testReset(): void;
}

/** How long a target may be unavailable before the check of its outbox is `DOWN`. */
const UNAVAILABLE_DOWN_MS = 300_000;

const NAME = /^[a-z][a-z0-9-]{0,62}$/;

const log = logger.named('leyyo.outbox.outboxes');

class OutboxImpl implements Outbox {
  readonly relay: OutboxRelay;
  /** Wakes the relay; one function per outbox, so one commit wakes it once (outbox-64). */
  private readonly _wakeRelay = (): void => {
    this.relay.wake();
  };

  constructor(
    readonly name: string,
    readonly store: OutboxStore,
    readonly options: OutboxAttachOptions,
    /**
     * Given to a memory outbox only: checks it against the environment, once (design section 3).
     */
    private readonly _checkMemory?: (outbox: OutboxImpl) => void,
  ) {
    this.relay = new OutboxRelay(name, store, options);
  }

  get isMemory(): boolean {
    return this._checkMemory !== undefined;
  }

  get storeName(): string {
    return this.store.name;
  }

  in(tx?: OutboxTransaction): OutboxWriter {
    // A process that never opens its outboxes has no start to fail at: the first write checks.
    this._checkMemory?.(this);
    // A memory store wakes the relay itself when it keeps a message.
    return new OutboxWriterImpl(this.store, tx, this.isMemory ? undefined : this._wakeRelay);
  }

  runOnce(): Promise<number> {
    this._checkMemory?.(this);
    return this.relay.runOnce();
  }

  tick(deadline?: Date): Promise<number> {
    return this.relay.tick(deadline);
  }

  async unpark(filter: OutboxUnparkFilter = {}): Promise<number> {
    if (this.store.unpark === undefined) {
      throw new DeveloperError(
        'leyyo.outbox.unpark-unsupported',
        `The store ${this.store.name} of the outbox ${this.name} cannot unpark messages`,
        {
          outbox: this.name,
          store: this.store.name,
          hint: 'A parked message goes again only when its store makes it due; this store has no unpark.',
          fix: 'Add unpark(filter) to the OutboxStore (outboxStoreSuite of @leyyo/outbox-testing checks it), or use a store that has it: OutboxSql, OutboxDocument.',
        },
      );
    }
    const count = await this.store.unpark(filter);
    if (count > 0) {
      log.info('parked messages of an outbox are due again', { outbox: this.name, count });
      this.relay.wake();
    }
    return count;
  }

  stats(): Promise<OutboxStats> {
    return this.store.stats();
  }
}

class OutboxesImpl implements Outboxes {
  private readonly _outboxes = new Map<string, OutboxImpl>();
  private _isStarted = false;
  private _generation = 0;
  /** Set by the first `open`: a memory outbox made since is checked when it is made. */
  private _isOpened = false;
  private readonly _opened = new WeakSet<OutboxImpl>();
  /** The memory outboxes that passed the check: each is checked, and logged, once. */
  private readonly _memoryChecked = new WeakSet<OutboxImpl>();
  private readonly _ensureMemory = (outbox: OutboxImpl): void => {
    this._checkMemory(outbox);
  };

  get names(): readonly string[] {
    return [...this._outboxes.keys()];
  }

  get isTickOnly(): boolean {
    return OutboxRelay.isTickOnly;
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
    const generation = this._generation;
    this._isOpened = true;
    const isOnStart = schemaSteps.isOnStart(config.get(OutboxSchemaConfig).onStart);
    for (const outbox of this._outboxes.values()) {
      if (!this._opened.has(outbox)) {
        await this._open(outbox, isOnStart);
        if (generation !== this._generation) {
          return;
        }
      }
    }
  }

  async start(): Promise<void> {
    if (this._isStarted) {
      return;
    }
    const generation = this._generation;
    await this.open();
    if (generation !== this._generation) {
      return;
    }
    this._isStarted = true;
    for (const outbox of this._outboxes.values()) {
      outbox.relay.start();
    }
  }

  async stop(timeoutMs?: number): Promise<void> {
    this._generation++;
    this._isStarted = false;
    await Promise.all([...this._outboxes.values()].map((o) => o.relay.stop(timeoutMs)));
  }

  async tick(deadline?: Date): Promise<number> {
    try {
      await this.open();
    } catch (e) {
      log.error('the outbox stores could not open for a tick', BaseError.cast(e));
      return 0;
    }
    let sent = 0;
    for (const outbox of [...this._outboxes.values()]) {
      if (deadline !== undefined && Date.now() >= deadline.getTime()) {
        break;
      }
      try {
        sent += await outbox.tick(deadline);
      } catch (e) {
        log.error('an outbox failed its tick', BaseError.cast(e), { outbox: outbox.name });
      }
    }
    return sent;
  }

  hook(hook: OutboxHook | HookTransport, options?: HookAddOptions): void {
    outboxHooks.set.add(hook, options);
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
    this._generation++;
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
    const outbox = new OutboxImpl(name, store, options, isMemory ? this._ensureMemory : undefined);
    if (this._isOpened && isMemory) {
      // Made after the stores opened (a memory `main` made by its first write): checked here, so a
      // refused one fails the write that made it, never keeps a message it would not send.
      this._checkMemory(outbox);
    }
    this._outboxes.set(name, outbox);
    this._registerHealth(outbox);
    if (this._isStarted) {
      const generation = this._generation;
      // Attached after the start: opened and started now, with the checks of the start (its table
      // made where the schema on start says so, record-39).
      backgroundWork.defer(
        Promise.resolve()
          .then(() =>
            this._open(outbox, schemaSteps.isOnStart(config.get(OutboxSchemaConfig).onStart), true),
          )
          .then(() => {
            if (generation === this._generation) {
              outbox.relay.start();
            }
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
    if (!outbox.isMemory && !isOnStart && (await outbox.store.hasSchema?.()) === false) {
      throw new DeveloperError(
        'leyyo.outbox.missing-table',
        `The table of the outbox ${outbox.name} is missing or outdated in its store ${outbox.store.name}`,
        {
          outbox: outbox.name,
          store: outbox.store.name,
          hint: 'The outbox table is made by the schema command, never on connect; without it every write of the outbox fails and the relay fails every round.',
          fix: 'Run leyyo run core.schema (its step outbox) against this database before starting the service, or set SCHEMA_ON_START=true (development and tests make it by default).',
        },
      );
    }
    this._opened.add(outbox);
    log.info('outbox started', { outbox: outbox.name, store: outbox.store.name });
  }

  /**
   * Design section 3 and the rule "not preferred is not forbidden": a warning in `development` and
   * `test`, a reason everywhere else, never a refusal a reason cannot lift. Under
   * `isolateBackgroundWorkHost` (`isTickOnly`) the same one reason covers the second risk of the
   * setup, named in the error and in the line of the log: an isolate ended before a tick.
   */
  private _checkMemory(outbox: OutboxImpl): void {
    if (this._memoryChecked.has(outbox)) {
      return;
    }
    const environment = deployment.environment;
    const isTickOnly = OutboxRelay.isTickOnly;
    const risk = isTickOnly ? MEMORY_RISK_ON_ISOLATE : MEMORY_RISK;
    if (environment === 'development' || environment === 'test') {
      developerWarnings.warn(
        'leyyo.outbox.memory',
        `The outbox ${outbox.name} keeps its messages in memory`,
        {
          outbox: outbox.name,
          hint: `${risk}; outside development and test it needs a reason.`,
          fix: `Attach a store: OutboxSql.create('${outbox.name}').configure({ sql: 'main' }).attach() of @leyyo/outbox-sql.`,
        },
      );
      this._memoryChecked.add(outbox);
      return;
    }
    if (!config.isLoaded) {
      // A write before the config stage: the variable cannot be read yet, so the check waits for
      // the start or for the first write after it.
      return;
    }
    // The option first, the variable second; an empty text of one never hides the other.
    const reason = [outbox.options.memory?.reason, config.get(OutboxMemoryConfig).reason].find(
      (i) => typeof i === 'string' && i.trim() !== '',
    );
    if (reason === undefined) {
      throw new DeveloperError(
        'leyyo.outbox.memory-refused',
        `The outbox ${outbox.name} would keep its messages in memory in ${environment}${isTickOnly ? ' on an isolate host' : ''}`,
        {
          outbox: outbox.name,
          environment,
          isTickOnly,
          hint: `${risk}, so it runs outside development and test only with a stated reason.`,
          fix: isTickOnly
            ? `State why memory is fine on this host; one line is enough:\nOUTBOX_MEMORY_REASON='messages that may be lost'\n(or attachMemory('${outbox.name}', { memory: { reason: 'messages that may be lost' } })). To keep the messages of an isolate that ends, attach a stored outbox: OutboxSql.create('${outbox.name}').configure({ sql: 'main' }).attach() of @leyyo/outbox-sql.`
            : `For an application that runs one pod, state why memory is fine; one line is enough:\nOUTBOX_MEMORY_REASON='one pod'\n(or attachMemory('${outbox.name}', { memory: { reason: 'one pod' } })). With several pods, attach a shared store: OutboxSql.create('${outbox.name}').configure({ sql: 'main' }).attach().`,
        },
      );
    }
    developerWarnings.warn(
      'leyyo.outbox.memory.exception',
      `The outbox ${outbox.name} keeps its messages in memory in ${environment}${isTickOnly ? ' on an isolate host' : ''}`,
      {
        outbox: outbox.name,
        environment,
        reason,
        isTickOnly,
        hint: `The reason is taken as given and cannot be checked. ${risk}.`,
      },
    );
    this._memoryChecked.add(outbox);
  }

  /**
   * A non-critical check per outbox: `DOWN` while messages are parked, or while a target has been
   * unavailable for `UNAVAILABLE_DOWN_MS`; `unavailable` of its details names those targets.
   */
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
        const unavailable = current.relay.unavailable;
        const details = {
          store: current.store.name,
          ...stats,
          ...(unavailable.length === 0 ? {} : { unavailable }),
        };
        const isStuck = unavailable.some((t) => t.sinceMs >= UNAVAILABLE_DOWN_MS);
        return { status: stats.parked > 0 || isStuck ? 'DOWN' : 'UP', details };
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
