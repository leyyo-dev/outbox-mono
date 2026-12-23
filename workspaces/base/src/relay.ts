import { randomUUID } from 'node:crypto';
import {
  asl,
  backgroundWork,
  BaseError,
  DeveloperError,
  isolateBackgroundWorkHost,
  logger,
  ServiceUnavailableError,
  settings,
  timeLimits,
} from '@leyyo/core';
import { retryTool } from '@leyyo/util-retry';
import { outboxHooks, type OutboxParked, type OutboxStarted, type OutboxStopped } from './hooks.ts';
import { outboxMetrics } from './metrics.ts';
import { OutboxSettings } from './outbox.settings.ts';
import type { OutboxRow, OutboxStore } from './store.ts';
import { outboxTargets } from './targets.ts';

/** The tuning of one relay; each value wins over `OutboxSettings`. */
export interface OutboxRelayOptions {
  /** Messages per round. */
  readonly batchSize?: number;
  /** The wait after a round that found less than a batch, in milliseconds. */
  readonly intervalMs?: number;
  /** The failures of a message before it is parked. */
  readonly maxAttempts?: number;
  /** The first wait before a failed message is tried again, in milliseconds. */
  readonly retryMs?: number;
  /** How long a relay holds a message it sends, in milliseconds. */
  readonly leaseMs?: number;
}

/** The longest wait before a failed message is tried again. */
const RETRY_MAX_MS = 300_000;

/**
 * Client statuses that may heal by waiting: a timeout (408), a state that changes (409, 423), too
 * early (425) and too many (429). Every other 4xx answers the same to every try.
 */
const PASSING_CLIENT_STATUSES: ReadonlySet<number> = new Set([408, 409, 423, 425, 429]);

const log = logger.named('leyyo.outbox.OutboxRelay');

/** Takes the outcome of a tick the stop only waits for. */
const ignore = (): void => undefined;

/**
 * Moves the committed messages of one outbox to their targets (design section 5): claims a batch,
 * sends each message in a context of the correlation id that wrote it, deletes it once sent.
 *
 * - A claim may hold several messages of one order key, in order; after one of them fails, the
 *   later ones of its key are given back unsent in that round, so they keep waiting behind it.
 * - An unavailable target (`ServiceUnavailableError`, 503) gives the claim back and stops the
 *   round; nothing is counted. Any other failure counts an attempt and waits, doubling up to
 *   5 minutes; after `maxAttempts` the message is parked and logged as an error. A developer
 *   error or a client status (4xx) other than 408, 409, 423, 425 and 429 parks it at once.
 * - A round attempts to delete a sent message even during shutdown. A message claimed but not
 *   sent is given back on a stop. A replacement claim can outlive a late send or delete.
 * - Delivery is at least once.
 * - Under `isolateBackgroundWorkHost` of `@leyyo/core` (an edge or function host, where nothing may
 *   run between two calls) a started relay has no loop, no wait and no listener of its store: its
 *   messages go only at `tick`, awaited by the platform cron that called it.
 * @internal
 */
export class OutboxRelay {
  private _running: Promise<void> | undefined;
  private _roundAbort: AbortController | undefined;
  private _isStopping = false;
  private _restartRequested = false;
  private _wake: (() => void) | undefined;
  /** A wake that came while no wait ran (during a round): the next wait is skipped. */
  private _isWoken = false;
  /** When the relay started (`start`), for the `stopped` hook. */
  private _startedAtMs: number | undefined;
  /** The running tick, so `stop` waits for it and no second tick joins it. */
  private _ticking: Promise<number> | undefined;
  /** Ends the running tick between two messages (`stop`). */
  private _tickAbort: AbortController | undefined;

  constructor(
    private readonly _outbox: string,
    private readonly _store: OutboxStore,
    private readonly _options: OutboxRelayOptions,
  ) {}

  /**
   * Whether the relays run only through `tick`: the host of `backgroundWork` is
   * `isolateBackgroundWorkHost` (an edge or function host, where nothing may run between two
   * calls). A relay asks it at `start` and then runs no loop and plans no wait of its own.
   */
  static get isTickOnly(): boolean {
    return backgroundWork.host === isolateBackgroundWorkHost;
  }

  /** Whether the relay runs its own loop (`start` on Node.js). */
  get isRunning(): boolean {
    return this._running !== undefined;
  }

  /**
   * Sends one batch of the messages that are due and answers how many it sent. An unavailable
   * target stops the batch and is thrown; the signal stops the round at its next boundary.
   */
  async runOnce(signal?: AbortSignal): Promise<number> {
    return (await this._runRound(signal)).sent;
  }

  /**
   * One round: what it sent, and whether it stopped early on the lease or the deadline with
   * messages left (`isCut`), so the loop runs the next round without waiting for the interval.
   */
  private async _runRound(
    signal?: AbortSignal,
    deadlineMs?: number,
  ): Promise<{ sent: number; isCut: boolean }> {
    signal?.throwIfAborted();
    const owner = randomUUID();
    const leaseMs = Math.floor(this._leaseMs());
    // Start the local budget before claim. A store can acquire the first row before claim returns.
    const leaseDeadline = performance.now() + leaseMs;
    const rows = await this._store.claim(owner, this._batchSize(), leaseMs);
    let sent = 0;
    // Order keys with a message that failed in this round: their later messages are given back
    // unsent, so they wait behind it (a claim may take several messages of one key, outbox-89).
    const failedKeys = new Set<string>();
    for (const [index, row] of rows.entries()) {
      if (
        signal?.aborted === true ||
        performance.now() >= leaseDeadline ||
        (deadlineMs !== undefined && Date.now() >= deadlineMs)
      ) {
        // Give back the unsent claims so another round can take them immediately.
        await this._releaseAll(rows.slice(index), owner);
        signal?.throwIfAborted();
        return { sent, isCut: true };
      }
      if (row.orderKey !== undefined && failedKeys.has(row.orderKey)) {
        await this._releaseAll([row], owner);
        continue;
      }
      // From here on the round finishes this message before it looks at the signal again.
      try {
        await this._send(row);
      } catch (e) {
        if (e instanceof ServiceUnavailableError) {
          await this._releaseAll(rows.slice(index), owner);
          throw e;
        }
        if (row.orderKey !== undefined) {
          failedKeys.add(row.orderKey);
        }
        await this._failed(row, e, owner);
        continue;
      }
      try {
        if (!(await this._store.delete(row.id, owner))) {
          log.warn('an outbox message was sent after its claim was replaced', {
            outbox: this._outbox,
            id: row.id,
          });
        }
      } catch (e) {
        // Leave the uncertain acknowledgement to its lease, but free claims that never sent.
        await this._releaseAll(rows.slice(index + 1), owner);
        throw e;
      }
      outboxMetrics.finished(this._outbox, row.target, 'sent');
      sent++;
    }
    return { sent, isCut: false };
  }

  /**
   * Runs batches until one sends fewer than the batch size, without a loop of its own, and
   * resolves when it is done; for a platform cron. No batch starts after `deadline` and the one
   * running ends between two messages when it comes (the unsent claims are given back); an active
   * send can finish and be acknowledged. Nothing while the relay runs its own loop (`start` on
   * Node.js) or another tick runs; under `isolateBackgroundWorkHost` a started relay has no loop
   * and sends here. A `stop` ends it between two messages; it then answers the messages of the
   * batches it finished.
   */
  async tick(deadline?: Date): Promise<number> {
    if (this._running !== undefined || this._ticking !== undefined) {
      return 0;
    }
    const controller = new AbortController();
    const ticking = this._tick(controller.signal, deadline?.getTime());
    this._tickAbort = controller;
    this._ticking = ticking;
    try {
      return await ticking;
    } finally {
      this._ticking = undefined;
      this._tickAbort = undefined;
    }
  }

  /** The batches of one tick, until one is short, the deadline came or `stop` ended it. */
  private async _tick(signal: AbortSignal, deadlineMs: number | undefined): Promise<number> {
    let sent = 0;
    while (!signal.aborted && (deadlineMs === undefined || Date.now() < deadlineMs)) {
      let round: { sent: number; isCut: boolean };
      try {
        round = await this._runRound(signal, deadlineMs);
      } catch (e) {
        if (e === signal.reason) {
          // `stop`: the round gave its unsent claims back.
          break;
        }
        // A failure of the round itself goes to the caller, also beside a stop.
        throw e;
      }
      sent += round.sent;
      // A round cut by its lease with progress made goes on; one that sent nothing ends the tick.
      if (round.sent < this._batchSize() && !(round.isCut && round.sent > 0)) {
        break;
      }
    }
    return sent;
  }

  /**
   * Runs rounds until `stop`; a failed round is logged and tried again after the interval. Under
   * `isolateBackgroundWorkHost` (`OutboxRelay.isTickOnly`) it starts no loop, no wait and no
   * listener of the store, none of which anyone would await there: the messages go at `tick`.
   */
  start(): void {
    if (this._running !== undefined) {
      this._restartRequested = this._isStopping;
      return;
    }
    this._restartRequested = false;
    this._isStopping = false;
    if (OutboxRelay.isTickOnly) {
      if (this._startedAtMs === undefined) {
        this._startedAtMs = Date.now();
        this._emitStarted();
      }
      return;
    }
    const controller = new AbortController();
    this._roundAbort = controller;
    this._startedAtMs = Date.now();
    this._emitStarted();
    // Ended in the `finally` of the loop, whichever way it ends (outbox-64).
    const unlisten = this._listen();
    this._running = this._loop(controller.signal)
      .catch((e: unknown) => {
        log.error('the outbox relay stopped with an error', BaseError.cast(e), {
          outbox: this._outbox,
        });
      })
      .finally(async () => {
        this._running = undefined;
        this._roundAbort = undefined;
        await unlisten?.().catch((e: unknown) => {
          log.warn('the outbox store could not stop listening', BaseError.cast(e), {
            outbox: this._outbox,
          });
        });
        if (this._restartRequested) {
          this.start();
        }
      });
  }

  /**
   * Stops starting sends at the next message boundary and wakes an idle loop; a running tick ends
   * the same way and is waited for. The active send may settle within `timeoutMs`; claims that
   * cannot be released end with their lease.
   */
  async stop(timeoutMs?: number): Promise<void> {
    this._restartRequested = false;
    this._isStopping = true;
    const reason = new ServiceUnavailableError('The outbox relay is stopping', {
      outbox: this._outbox,
    });
    this._roundAbort?.abort(reason);
    this._tickAbort?.abort(reason);
    this.wake();
    // The failure of a tick goes to its caller, never to the stop.
    const running = this._running ?? this._ticking?.then(ignore, ignore);
    if (this._startedAtMs !== undefined) {
      this._emitStopped();
    }
    if (running === undefined) {
      return;
    }
    if (timeoutMs !== undefined && (await timeLimits.outlasts(running, timeoutMs))) {
      log.warn('an outbox round did not stop in time', { outbox: this._outbox, timeoutMs });
      return;
    }
    await running;
  }

  /** The store's push for this loop (`OutboxStore.listen`); a store that fails to set it up polls. */
  private _listen(): (() => Promise<void>) | undefined {
    try {
      return this._store.listen?.(() => {
        this.wake();
      });
    } catch (e) {
      log.warn('the outbox store could not listen; the relay polls', BaseError.cast(e), {
        outbox: this._outbox,
      });
      return undefined;
    }
  }

  /**
   * Ends the wait between two rounds at once, so a message written now goes without delay. Without
   * a loop (a relay never started, or started under `isolateBackgroundWorkHost`) it starts nothing:
   * the message goes at the next `tick`.
   */
  wake(): void {
    if (this._wake === undefined) {
      this._isWoken = true;
      return;
    }
    this._wake();
  }

  private async _loop(signal: AbortSignal): Promise<void> {
    while (!this._hasStopped()) {
      let sent = 0;
      // A round cut by its lease budget after sending something leaves messages due: the next
      // round runs at once. One that sent nothing waits, so a lease too short for one send does
      // not spin.
      let isCut = false;
      this._isWoken = false;
      try {
        ({ sent, isCut } = await this._runRound(signal));
      } catch (e) {
        if (signal.aborted) {
          return;
        }
        log.warn('outbox round failed', BaseError.cast(e), { outbox: this._outbox });
      }
      if (
        sent < this._batchSize() &&
        !(isCut && sent > 0) &&
        !this._hasStopped() &&
        !this._wasWoken()
      ) {
        const wait = Math.max(0, this._options.intervalMs ?? this._settings().intervalMs);
        // On the timers of `backgroundWork`: unref'd on Node.js, due at the next tick on an isolate.
        await new Promise<void>((resolve) => {
          const stopWait = backgroundWork.retryLater('leyyo.outbox.OutboxRelay.wait', wait, () => {
            resolve();
            return Promise.resolve();
          });
          this._wake = () => {
            stopWait();
            resolve();
          };
        });
        this._wake = undefined;
      }
    }
  }

  /** Read through a method, so a `wake` during a round is seen after it. */
  private _wasWoken(): boolean {
    return this._isWoken;
  }

  /** Read through a method, so a `stop` during a round is seen after it. */
  private _hasStopped(): boolean {
    return this._isStopping;
  }

  /** Sends one message through its target, in a context of the correlation id that wrote it. */
  private async _send(row: OutboxRow): Promise<void> {
    const target = outboxTargets.get(row.target);
    const message = {
      id: row.id,
      connection: row.connection,
      destination: row.destination,
      payload: JSON.parse(row.payload) as unknown,
    };
    const correlationId = row.correlationId;
    if (correlationId === undefined) {
      return target.send(message);
    }
    return asl.run('event', () => target.send(message), { correlationId });
  }

  /** Gives claims back after a stop or an unavailable target. */
  private async _releaseAll(rows: readonly OutboxRow[], owner: string): Promise<void> {
    for (const row of rows) {
      try {
        await this._store.release(row.id, owner);
      } catch (e) {
        // It ends with its lease.
        log.warn('a claim of an outbox message could not be given back', BaseError.cast(e), {
          outbox: this._outbox,
          id: row.id,
        });
      }
    }
  }

  /** Counts a failure: the message waits before its next try, or is parked after the last one. */
  private async _failed(row: OutboxRow, error: unknown, owner: string): Promise<void> {
    const attempts = row.attempts + 1;
    const maxAttempts = Math.max(1, this._options.maxAttempts ?? this._settings().maxAttempts);
    const retryMs = Math.max(0, this._options.retryMs ?? this._settings().retryMs);
    // A mistake in the code or its setup, or a request the target refuses as it is, does not heal
    // by itself: parked at the first failure.
    const isParked =
      attempts >= maxAttempts || error instanceof DeveloperError || this._isRefused(error);
    const name = (error instanceof Error ? error.name : typeof error).slice(0, 255);
    // The wait of `retryTool`: `retryMs` doubled per failure, capped; without jitter, since every
    // message waits on its own retry time already.
    const retryAfterMs = isParked
      ? undefined
      : retryTool.delayOf(
          {
            times: maxAttempts,
            delayMs: Math.round(retryMs),
            maxDelayMs: RETRY_MAX_MS,
            jitter: 'none',
          },
          attempts,
        );
    try {
      await this._store.fail(row.id, owner, {
        attempts,
        name,
        ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
      });
    } catch (e) {
      log.warn('a failure of an outbox message could not be written', BaseError.cast(e), {
        outbox: this._outbox,
        id: row.id,
      });
      return;
    }
    const params = {
      outbox: this._outbox,
      id: row.id,
      target: row.target,
      destination: row.destination,
      attempts,
    };
    if (isParked) {
      this._emitParked(row, attempts, name);
      outboxMetrics.finished(this._outbox, row.target, 'parked');
      log.error('an outbox message failed too often and is parked', BaseError.cast(error), params);
    } else {
      outboxMetrics.finished(this._outbox, row.target, 'failed');
      log.warn('an outbox message failed and waits', BaseError.cast(error), params);
    }
  }

  /** Whether the target refused the message as it is: a client status (4xx) that waiting cannot heal. */
  private _isRefused(error: unknown): boolean {
    if (!(error instanceof BaseError)) {
      return false;
    }
    const status = error.params['$status'];
    return (
      typeof status === 'number' &&
      status >= 400 &&
      status < 500 &&
      !PASSING_CLIENT_STATUSES.has(status)
    );
  }

  private _emitStarted(): void {
    outboxHooks.set.$leyyo.emit('started', (): OutboxStarted => ({
      ...outboxHooks.source(),
      outbox: this._outbox,
      store: this._store.name,
      settings: {
        batchSize: this._batchSize(),
        intervalMs: Math.max(0, this._options.intervalMs ?? this._settings().intervalMs),
        maxAttempts: Math.max(1, this._options.maxAttempts ?? this._settings().maxAttempts),
        retryMs: Math.max(0, this._options.retryMs ?? this._settings().retryMs),
        leaseMs: this._leaseMs(),
      },
      startedAt: new Date(this._startedAtMs ?? Date.now()).toISOString(),
    }));
  }

  private _emitStopped(): void {
    const now = Date.now();
    const startedAtMs = this._startedAtMs ?? now;
    this._startedAtMs = undefined;
    outboxHooks.set.$leyyo.emit('stopped', (): OutboxStopped => ({
      ...outboxHooks.source(),
      outbox: this._outbox,
      stoppedAt: new Date(now).toISOString(),
      runMs: now - startedAtMs,
    }));
  }

  private _emitParked(row: OutboxRow, attempts: number, error: string): void {
    outboxHooks.set.$leyyo.emit('parked', (): OutboxParked => ({
      ...outboxHooks.source(),
      outbox: this._outbox,
      id: row.id,
      target: row.target,
      connection: row.connection,
      destination: row.destination,
      attempts,
      error,
      parkedAt: new Date().toISOString(),
    }));
  }

  private _batchSize(): number {
    return Math.max(1, this._options.batchSize ?? this._settings().batchSize);
  }

  private _leaseMs(): number {
    return Math.max(1, this._options.leaseMs ?? this._settings().leaseMs);
  }

  private _settings(): OutboxSettings {
    return settings.get(OutboxSettings);
  }
}
