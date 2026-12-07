import { HookSet, systemInfo, testResets } from '@leyyo/core';

/** Who reports: the service and the pod (`docs/hooks.md` of leyyo/common-mono, section 2). */
interface OutboxEventSource {
  /** The application's package name without its scope; `unknown` without one. */
  readonly service: string;
  /** The host name: the pod in Kubernetes. */
  readonly pod: string;
}

/** The relay of an outbox started: which store it empties and how it is tuned. */
export interface OutboxStarted extends OutboxEventSource {
  /** The outbox's name in `outboxes`. */
  readonly outbox: string;
  /** Its store, as `Outbox.storeName` gives it: `memory`, `sql:main`. */
  readonly store: string;
  /** The tuning of the relay when it started: its options over `OutboxSettings`. */
  readonly settings: {
    readonly batchSize: number;
    readonly intervalMs: number;
    readonly maxAttempts: number;
    readonly retryMs: number;
    readonly leaseMs: number;
  };
  /** ISO 8601, UTC. */
  readonly startedAt: string;
}

/** The relay of an outbox stopped (at drain). */
export interface OutboxStopped extends OutboxEventSource {
  readonly outbox: string;
  /** ISO 8601, UTC. */
  readonly stoppedAt: string;
  /** How long it ran. */
  readonly runMs: number;
}

/**
 * A message was parked: it waits for a person, as the health check `outbox-<name>` says too. Its
 * payload is never in the event, only what names it.
 */
export interface OutboxParked extends OutboxEventSource {
  readonly outbox: string;
  /** The outbox id of the message. */
  readonly id: string;
  /** Its target: `broker`, `queue`, `webhook`, `http` or one of `outboxTargets.define`. */
  readonly target: string;
  /** The connection of the target. */
  readonly connection: string;
  /** Where it was going: a topic, a queue, a webhook type, a path. */
  readonly destination: string;
  /** The failures it had. */
  readonly attempts: number;
  /** The name of the last error's class. */
  readonly error: string;
  /** ISO 8601, UTC. */
  readonly parkedAt: string;
}

/**
 * The hook of the outboxes, attached with `outboxes.hook(...)` (`docs/hooks.md` of
 * leyyo/common-mono): told when a relay starts and stops and when a message is parked. Never per
 * message written or sent: that is traffic, counted by `outbox_messages_total`.
 */
export interface OutboxHook {
  started?(event: OutboxStarted): void | Promise<void>;
  stopped?(event: OutboxStopped): void | Promise<void>;
  parked?(event: OutboxParked): void | Promise<void>;
}

/**
 * The hooks of the outboxes and the source fields of their events.
 * @internal
 */
class OutboxHooksImpl {
  readonly set = new HookSet<OutboxHook>('outbox', '@leyyo/outbox');

  /** The service and the pod, for an event. */
  source(): OutboxEventSource {
    return {
      service: systemInfo.serviceName ?? 'unknown',
      pod: systemInfo.hostname ?? systemInfo.instance,
    };
  }
}

/** @internal */
export const outboxHooks = new OutboxHooksImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.outbox.hooks', () => {
  outboxHooks.set.$testReset();
});
