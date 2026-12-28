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
import type { OutboxRoute, OutboxRow, OutboxStore } from './store.ts';
import { outboxTargets } from './targets.ts';
import { FQN } from './leyyo/namespace.ts';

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

/**
 * Developer errors that say this pod does not know the target of a message, its client, its
 * connection or its store. In a rolling deploy a pod of the version before claims messages of the
 * new one, which another pod can send, so they wait for their next try like any failure.
 */
const UNKNOWN_HERE: ReadonlySet<string> = new Set([
  'leyyo.outbox.target-unknown',
  'leyyo.http.client.unknown',
  'leyyo.broker.not-found',
  'leyyo.queue.not-found',
  'leyyo.webhook.memory-refused',
]);

const log = logger.named(FQN.of('OutboxRelay'));

/** The longest time an unavailable target is left alone before a message tries it again. */
const UNAVAILABLE_MAX_MS = 60_000;

/**
 * The most targets one claim leaves out, so its query stays small; others are put off. A SQL store
 * binds four parameters each: 400 of the 950 of Spanner and the 2100 of SQL Server.
 */
const CLOSED_MAX = 100;

/** A target and connection that answered `ServiceUnavailableError`, until it takes a message. */
interface Unavailable {
  readonly sinceMs: number;
  failures: number;
  lastMs: number;
  /** A claim leaves its messages out until this time; only set by a full batch. */
  untilMs: number;
}

/** A target that is unavailable, for the health check. */
export interface UnavailableTarget {
  readonly target: string;
  readonly connection: string;
  /** For how long. */
  readonly sinceMs: number;
}

/** What a round did. */
interface OutboxRound {
  /** The messages it sent. */
  readonly sent: number;
  /** The messages it gave back or put off for an unavailable target. */
  readonly held: number;
  /** The targets it found unavailable; the next claim leaves them out. */
  readonly closed: number;
  /** Whether it claimed a full batch, so messages may be left. */
  readonly isFull: boolean;
  /** Whether it stopped early on the lease or the deadline with messages left. */
  readonly isCut: boolean;
  /** How many messages it claimed. */
  readonly claimed: number;
  /** Whether the claim ended before it saw every due message (`OutboxClaim.hasMore`). */
  readonly hasMore: boolean;
  /** The first error of an unavailable target. */
  readonly unavailable: ServiceUnavailableError | undefined;
}

/** The key of a target and connection in the relay's bookkeeping. */
const keyOf = (route: OutboxRoute): string => JSON.stringify([route.target, route.connection]);

/** The target and connection of a key. */
const routeOf = (key: string): OutboxRoute => {
  const [target = '', connection = ''] = JSON.parse(key) as string[];
  return { target, connection };
};

/** Takes the outcome of a tick the stop only waits for. */
const ignore = (): void => undefined;

/**
 * Moves the committed messages of one outbox to their targets (design section 5): claims a batch,
 * sends each message in a context of the correlation id that wrote it, deletes it once sent.
 *
 * - A claim may hold several messages of one order key, in order; after one of them fails, the
 *   later ones of its key are given back unsent in that round, so they keep waiting behind it.
 * - An unavailable target (`ServiceUnavailableError`, 503) holds its own messages only (those of
 *   its target and connection): they are given back uncounted and the others of the batch go. When
 *   the batch was full the next claims leave the target out (the time doubles up to a minute), so
 *   a backlog of one target never fills a batch, however long it is. Any other failure counts an attempt and waits, doubling up to
 *   5 minutes; after `maxAttempts` the message is parked and logged as an error. A developer
 *   error or a client status (4xx) other than 408, 409, 423, 425 and 429 parks it at once, except
 *   the ones of a target this pod does not know (`UNKNOWN_HERE`).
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
  /** The targets that are unavailable, by target and connection. */
  private readonly _unavailable = new Map<string, Unavailable>();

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
   * The targets that are unavailable, longest first. One not tried for a while (another pod sent
   * its messages) is left out.
   */
  get unavailable(): readonly UnavailableTarget[] {
    const now = Date.now();
    const staleMs = 2 * (UNAVAILABLE_MAX_MS + this._intervalMs());
    return [...this._unavailable]
      .filter(([, u]) => now - u.lastMs < staleMs)
      .map(([key, u]) => ({ ...routeOf(key), sinceMs: now - u.sinceMs }))
      .sort((a, b) => b.sinceMs - a.sinceMs);
  }

  /**
   * Sends one batch of the messages that are due and answers how many it sent. The error of an
   * unavailable target is thrown once the others of the batch went; the signal stops the round at
   * its next boundary.
   */
  async runOnce(signal?: AbortSignal): Promise<number> {
    const round = await this._runRound(signal);
    if (round.unavailable !== undefined) {
      throw round.unavailable;
    }
    return round.sent;
  }

  /**
   * One round: what it sent, and whether it stopped early on the lease or the deadline with
   * messages left (`isCut`), so the loop runs the next round without waiting for the interval.
   * `closed` holds the targets a tick found unavailable, to leave them alone until it ends.
   */
  private async _runRound(
    signal?: AbortSignal,
    deadlineMs?: number,
    closed?: Set<string>,
  ): Promise<OutboxRound> {
    signal?.throwIfAborted();
    const owner = randomUUID();
    const leaseMs = Math.floor(this._leaseMs());
    const left = this._leftOut(closed ?? new Set());
    // The local budget starts before the claim, as a store can take the first row before it returns,
    // or where the claim says that it took it.
    const startedAt = performance.now();
    // Half of the lease stays for the sends. The loop gives no time: its next round comes soon.
    const untilMs =
      closed === undefined ? undefined : Math.min(deadlineMs ?? Infinity, Date.now() + leaseMs / 2);
    const rows = await this._store.claim(
      owner,
      this._batchSize(),
      leaseMs,
      left.map(routeOf),
      untilMs,
    );
    const agoMs = rows.claimedAtMs === undefined ? Infinity : Date.now() - rows.claimedAtMs;
    const now = performance.now();
    const leaseDeadline = Math.min(now, Math.max(startedAt, now - agoMs)) + leaseMs;
    let sent = 0;
    let held = 0;
    let unavailable: ServiceUnavailableError | undefined;
    const claim = { claimed: rows.length, hasMore: rows.hasMore === true };
    const isFull = rows.length >= this._batchSize();
    // The targets this round found unavailable.
    const found = new Set<string>();
    const leftOut = new Set(left);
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
        return { sent, held, closed: found.size, isFull, isCut: true, ...claim, unavailable };
      }
      if (row.orderKey !== undefined && failedKeys.has(row.orderKey)) {
        await this._releaseAll([row], owner);
        held++;
        continue;
      }
      const targetKey = keyOf(row);
      const known = this._unavailable.get(targetKey);
      if (found.has(targetKey) || leftOut.has(targetKey) || Date.now() < (known?.untilMs ?? 0)) {
        if (row.orderKey !== undefined) {
          failedKeys.add(row.orderKey);
        }
        held++;
        if (found.has(targetKey)) {
          await this._releaseAll([row], owner);
        } else {
          // The store claimed it although the target is closed.
          await this._putOff(row, known?.untilMs ?? 0, owner);
        }
        continue;
      }
      // From here on the round finishes this message before it looks at the signal again.
      try {
        await this._send(row);
      } catch (e) {
        if (row.orderKey !== undefined) {
          failedKeys.add(row.orderKey);
        }
        if (e instanceof ServiceUnavailableError) {
          unavailable ??= e;
          found.add(targetKey);
          closed?.add(targetKey);
          this._closed(targetKey, row, e, isFull);
          await this._releaseAll([row], owner);
          held++;
          continue;
        }
        await this._failed(row, e, owner);
        continue;
      }
      this._unavailable.delete(targetKey);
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
    return { sent, held, closed: found.size, isFull, isCut: false, ...claim, unavailable };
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
    let unavailable: ServiceUnavailableError | undefined;
    const closed = new Set<string>();
    while (!signal.aborted && (deadlineMs === undefined || Date.now() < deadlineMs)) {
      let round: OutboxRound;
      const closedBefore = closed.size;
      try {
        round = await this._runRound(signal, deadlineMs, closed);
      } catch (e) {
        if (e === signal.reason) {
          // `stop`: the round gave its unsent claims back.
          break;
        }
        // A failure of the round itself goes to the caller, also beside a stop.
        throw e;
      }
      sent += round.sent;
      unavailable ??= round.unavailable;
      // A round cut by its lease with progress made goes on; one that sent nothing ends the tick.
      // So does one whose claim did not reach the end, unless it only gave its messages back; a
      // full batch needs progress as ever, so a tick does not try a whole failing backlog.
      const isOn =
        round.hasMore &&
        !round.isCut &&
        round.claimed < this._batchSize() &&
        (round.claimed === 0 || round.held < round.claimed || closed.size > closedBefore);
      if (!isOn && !this._hasMore(round)) {
        break;
      }
    }
    if (unavailable !== undefined) {
      throw unavailable;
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
      let hasMore = false;
      // A round cut by its lease budget after sending something leaves messages due: the next
      // round runs at once. One that sent nothing waits, so a lease too short for one send does
      // not spin.
      this._isWoken = false;
      try {
        const round = await this._runRound(signal);
        hasMore = this._hasMore(round);
      } catch (e) {
        if (signal.aborted) {
          return;
        }
        log.warn('outbox round failed', BaseError.cast(e), { outbox: this._outbox });
      }
      if (!hasMore && !this._hasStopped() && !this._wasWoken()) {
        const wait = this._intervalMs();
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

  /**
   * Whether a round leaves messages that are due: a full batch, or one cut on the way, that sent
   * something or found a target the next claim leaves out. One that did neither (a store that
   * claims closed targets) made no room, and the next would do the same.
   */
  private _hasMore({ sent, held, closed, isFull, isCut, hasMore }: OutboxRound): boolean {
    const hasProgress = sent > 0 || (isFull && closed > 0);
    return hasProgress && (isCut || hasMore || sent + held >= this._batchSize());
  }

  /** The targets the next claim leaves out: those of the tick, and those left alone for now. */
  private _leftOut(closed: ReadonlySet<string>): string[] {
    const now = Date.now();
    const waiting = [...this._unavailable].filter(([, u]) => now < u.untilMs).map(([key]) => key);
    return [...new Set([...closed, ...waiting])].slice(0, CLOSED_MAX);
  }

  /**
   * Keeps that a target is unavailable. After a full batch the claims leave it out, longer at every
   * try that fails; else the next round tries it again.
   */
  private _closed(
    key: string,
    row: OutboxRow,
    error: ServiceUnavailableError,
    isFull: boolean,
  ): void {
    const now = Date.now();
    const found = this._unavailable.get(key) ?? {
      sinceMs: now,
      failures: 0,
      lastMs: now,
      untilMs: 0,
    };
    found.failures++;
    found.lastMs = now;
    found.untilMs = isFull ? now + this._closedMs(found.failures) : 0;
    this._unavailable.set(key, found);
    log.warn('an outbox target is unavailable; its messages wait uncounted', error, {
      outbox: this._outbox,
      target: row.target,
      connection: row.connection,
      sinceMs: now - found.sinceMs,
    });
  }

  /** How long the claims leave a target out after so many failed tries. */
  private _closedMs(failures: number): number {
    return retryTool.delayOf(
      {
        times: failures,
        // At least the interval, so the next round never tries it again.
        delayMs: Math.max(1, Math.round(this._retryMs()), Math.round(this._intervalMs())),
        maxDelayMs: UNAVAILABLE_MAX_MS,
        jitter: 'none',
      },
      failures,
    );
  }

  /**
   * Puts off a message of a closed target that a store claimed all the same (one that does not know
   * `closed`): a retry time and the attempts as they are, so the next claim takes what is behind it.
   */
  private async _putOff(row: OutboxRow, untilMs: number, owner: string): Promise<void> {
    try {
      await this._store.fail(row.id, owner, {
        attempts: row.attempts,
        name: ServiceUnavailableError.name,
        retryAfterMs: Math.max(1, untilMs - Date.now()),
      });
    } catch (e) {
      // It ends with its lease.
      log.warn('an outbox message could not be put off', BaseError.cast(e), {
        outbox: this._outbox,
        id: row.id,
      });
    }
  }

  /** Gives claims back unsent and uncounted. */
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
    const retryMs = this._retryMs();
    // A mistake in the code or its setup, or a request the target refuses as it is, does not heal
    // by itself: parked at the first failure.
    const isParked = attempts >= maxAttempts || this._isMistake(error) || this._isRefused(error);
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

  /** Whether the error is a mistake of the code or its setup that every pod would make. */
  private _isMistake(error: unknown): boolean {
    return error instanceof DeveloperError && !UNKNOWN_HERE.has(error.code);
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
        intervalMs: this._intervalMs(),
        maxAttempts: Math.max(1, this._options.maxAttempts ?? this._settings().maxAttempts),
        retryMs: this._retryMs(),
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

  private _intervalMs(): number {
    return Math.max(0, this._options.intervalMs ?? this._settings().intervalMs);
  }

  private _retryMs(): number {
    return Math.max(0, this._options.retryMs ?? this._settings().retryMs);
  }

  private _leaseMs(): number {
    return Math.max(1, this._options.leaseMs ?? this._settings().leaseMs);
  }

  private _settings(): OutboxSettings {
    return settings.get(OutboxSettings);
  }
}
