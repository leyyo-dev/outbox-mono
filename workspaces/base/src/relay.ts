import { randomUUID } from 'node:crypto';
import {
  asl,
  backgroundWork,
  BaseError,
  DeveloperError,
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

/**
 * Moves the committed messages of one outbox to their targets (design section 5): claims a batch,
 * sends each message in a context of the correlation id that wrote it, deletes it once sent.
 *
 * - An unavailable target (`ServiceUnavailableError`, 503) gives the claim back and stops the
 *   round; nothing is counted. Any other failure counts an attempt and waits, doubling up to
 *   5 minutes; after `maxAttempts` the message is parked and logged as an error. A developer
 *   error or a client status (4xx) other than 408, 409, 423, 425 and 429 parks it at once.
 * - A round never looks at the stop signal between a send and its delete, so a sent message is
 *   never left claimed to be sent again; a message claimed but not sent is given back on a stop.
 * - Delivery is at least once.
 * @internal
 */
export class OutboxRelay {
  private readonly _id = randomUUID();
  private _running: Promise<void> | undefined;
  private _roundAbort: AbortController | undefined;
  private _isStopping = false;
  private _wake: (() => void) | undefined;
  /** A wake that came while no wait ran (during a round): the next wait is skipped. */
  private _isWoken = false;
  /** When the loop started (`start`), for the `stopped` hook. */
  private _startedAtMs: number | undefined;

  constructor(
    private readonly _outbox: string,
    private readonly _store: OutboxStore,
    private readonly _options: OutboxRelayOptions,
  ) {}

  /** Whether the relay runs its own loop (`start`). */
  get isRunning(): boolean {
    return this._running !== undefined;
  }

  /**
   * Sends one batch of the messages that are due and answers how many it sent. An unavailable
   * target stops the batch and is thrown; the signal stops the round at its next boundary.
   */
  async runOnce(signal?: AbortSignal): Promise<number> {
    signal?.throwIfAborted();
    const rows = await this._store.claim(this._id, this._batchSize(), this._leaseMs());
    let sent = 0;
    for (const [index, row] of rows.entries()) {
      if (signal?.aborted === true) {
        // Not sent yet: give the claims back, so another relay takes them at once.
        await this._releaseAll(rows.slice(index));
        signal.throwIfAborted();
      }
      // From here on the round finishes this message before it looks at the signal again.
      try {
        await this._send(row);
      } catch (e) {
        if (e instanceof ServiceUnavailableError) {
          await this._releaseAll(rows.slice(index));
          throw e;
        }
        await this._failed(row, e);
        continue;
      }
      await this._store.delete(row.id, this._id);
      outboxMetrics.finished(this._outbox, row.target, 'sent');
      sent++;
    }
    return sent;
  }

  /**
   * Runs batches until one sends fewer than the batch size, without a loop of its own; for a
   * platform cron. No batch starts after `deadline`. Sends nothing while the loop runs.
   */
  async tick(deadline?: Date): Promise<number> {
    if (this._running !== undefined) {
      return 0;
    }
    let sent = 0;
    while (deadline === undefined || Date.now() < deadline.getTime()) {
      const count = await this.runOnce();
      sent += count;
      if (count < this._batchSize()) {
        break;
      }
    }
    return sent;
  }

  /** Runs rounds until `stop`; a failed round is logged and tried again after the interval. */
  start(): void {
    if (this._running !== undefined) {
      return;
    }
    this._isStopping = false;
    const controller = new AbortController();
    this._roundAbort = controller;
    this._startedAtMs = Date.now();
    this._emitStarted();
    this._running = this._loop(controller.signal)
      .catch((e: unknown) => {
        log.error('the outbox relay stopped with an error', BaseError.cast(e), {
          outbox: this._outbox,
        });
      })
      .finally(() => {
        this._running = undefined;
        this._roundAbort = undefined;
      });
  }

  /**
   * Stops after the running round; a wait between two rounds ends at once. A round that outlasts
   * `timeoutMs` is aborted at its next boundary, and the claims it holds end with their lease.
   */
  async stop(timeoutMs?: number): Promise<void> {
    this._isStopping = true;
    this.wake();
    const running = this._running;
    if (running === undefined) {
      return;
    }
    this._emitStopped();
    if (timeoutMs !== undefined && (await timeLimits.outlasts(running, timeoutMs))) {
      this._roundAbort?.abort();
      log.warn('an outbox round did not stop in time', { outbox: this._outbox, timeoutMs });
      return;
    }
    await running;
  }

  /** Ends the wait between two rounds at once, so a message written now goes without delay. */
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
      this._isWoken = false;
      try {
        sent = await this.runOnce(signal);
      } catch (e) {
        if (signal.aborted) {
          return;
        }
        log.warn('outbox round failed', BaseError.cast(e), { outbox: this._outbox });
      }
      if (sent < this._batchSize() && !this._hasStopped() && !this._wasWoken()) {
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
  private async _releaseAll(rows: readonly OutboxRow[]): Promise<void> {
    for (const row of rows) {
      try {
        await this._store.release(row.id, this._id);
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
  private async _failed(row: OutboxRow, error: unknown): Promise<void> {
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
      await this._store.fail(row.id, this._id, {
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
