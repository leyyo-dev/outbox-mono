import {
  backgroundWork,
  BaseError,
  type HookCall,
  Injectable,
  logger,
  OnDrain,
  OnServe,
  OnVerify,
} from '@leyyo/core';
import { outboxes } from './outboxes.ts';

/** The longest the drain waits for the relays' running rounds. */
const DRAIN_MS = 30_000;

const log = logger.named('leyyo.outbox.OutboxHost');

/**
 * Puts the outboxes into the lifecycle: their relays start once the start of the application
 * succeeded (the serve hook's `activationOutcome`; never awaited inside the hook, which would block
 * the start that settles it), so nothing is sent by a process that fails to start; they stop at
 * drain, each round within the drain's budget. The stores open with the checks of the start
 * (`@OnVerify`), before any port is opened (`@OnServe` of the HTTP server): a store that cannot
 * open, or a missing table, fails the start before the process takes a call.
 */
@Injectable()
export class OutboxHost {
  private _generation = 0;
  /** Opens the stores (and checks their tables) with the checks of the start. */
  @OnVerify()
  async open(): Promise<void> {
    await outboxes.open();
  }

  /** Opens the stores attached since, starts the relays after the activation. */
  @OnServe()
  async start(call?: HookCall): Promise<void> {
    const generation = ++this._generation;
    const outcome = call?.activationOutcome;
    if (outcome === undefined) {
      await outboxes.start();
      return;
    }
    // The stores open inside the start, so a store that cannot open fails it; only the relays wait.
    await outboxes.open();
    if (generation !== this._generation) {
      return;
    }
    backgroundWork.defer(
      outcome
        .then(async (isActive) => {
          if (isActive && generation === this._generation && !call?.signal.aborted) {
            await outboxes.start();
          }
        })
        .catch((e: unknown) => {
          log.error('the outbox relays could not start', BaseError.cast(e));
        }),
    );
  }

  /** Stops the relays. */
  @OnDrain({ timeoutMs: DRAIN_MS })
  async stop(call?: HookCall): Promise<void> {
    this._generation++;
    const timeoutMs =
      call === undefined
        ? DRAIN_MS
        : Math.max(1, Math.min(DRAIN_MS, Math.floor(call.timeoutMs / 2)));
    await outboxes.stop(timeoutMs);
  }
}
