import {
  backgroundWork,
  BaseError,
  type HookCall,
  Injectable,
  logger,
  OnDrain,
  OnServe,
} from '@leyyo/core';
import { outboxes } from './outboxes.ts';

/** The longest the drain waits for the relays' running rounds. */
const DRAIN_MS = 30_000;

const log = logger.named('leyyo.outbox.OutboxHost');

/**
 * Puts the outboxes into the lifecycle: their relays start once the start of the application
 * succeeded (the serve hook's `activationOutcome`; never awaited inside the hook, which would block
 * the start that settles it), so nothing is sent by a process that fails to start; they stop at
 * drain, each round within the drain's budget. A store that cannot open fails the start.
 */
@Injectable()
export class OutboxHost {
  /** Opens the stores now, starts the relays after the activation. */
  @OnServe()
  async start(call?: HookCall): Promise<void> {
    const outcome = call?.activationOutcome;
    if (outcome === undefined) {
      await outboxes.start();
      return;
    }
    // The stores open inside the start, so a store that cannot open fails it; only the relays wait.
    await outboxes.open();
    backgroundWork.defer(
      outcome
        .then(async (isActive) => {
          if (isActive) {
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
  async stop(): Promise<void> {
    await outboxes.stop(DRAIN_MS);
  }
}
