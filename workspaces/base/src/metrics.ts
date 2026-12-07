import { metricFactory, testResets, type MetricCounter, type MetricGauge } from '@leyyo/core';

/** How a relay's try of a message ended. */
type OutboxOutcome = 'sent' | 'failed' | 'parked';

/**
 * The Prometheus metrics of the outboxes, created through `metricFactory` of `@leyyo/core` at
 * their first use. Nothing is measured until the application plugs a metrics package into the core.
 */
export interface OutboxMetrics {
  /** Counts a try of a message that ended. */
  finished(outbox: string, target: string, outcome: OutboxOutcome): void;
  /** Sets the messages that wait in an outbox, read at its health check. */
  backlog(outbox: string, count: number): void;
  /** Only for tests: forgets the metrics; they are created again at their first use. */
  $testReset(): void;
}

/** The metrics, once created. */
interface OutboxMetricSet {
  readonly messages: MetricCounter;
  readonly backlog: MetricGauge;
}

class OutboxMetricsImpl implements OutboxMetrics {
  private _metrics: OutboxMetricSet | undefined;
  /** The last backlog set per outbox; the gauge has no `set`, so it moves by the difference. */
  private readonly _backlogs = new Map<string, number>();

  finished(outbox: string, target: string, outcome: OutboxOutcome): void {
    this._create().messages.inc({ outbox, target, outcome });
  }

  backlog(outbox: string, count: number): void {
    const change = count - (this._backlogs.get(outbox) ?? 0);
    this._backlogs.set(outbox, count);
    if (change > 0) {
      this._create().backlog.inc({ outbox }, change);
    } else if (change < 0) {
      this._create().backlog.dec({ outbox }, -change);
    }
  }

  $testReset(): void {
    this._metrics = undefined;
    this._backlogs.clear();
  }

  /** Creates the metrics in `metricFactory` once. */
  private _create(): OutboxMetricSet {
    this._metrics ??= {
      messages: metricFactory.createCounter({
        name: 'outbox_messages_total',
        help: 'Tries of outbox messages, by how they ended',
        labelNames: ['outbox', 'target', 'outcome'],
      }),
      backlog: metricFactory.createGauge({
        name: 'outbox_backlog',
        help: 'Messages that wait in an outbox, read at its health check',
        labelNames: ['outbox'],
      }),
    };
    return this._metrics;
  }
}

/** The metrics of the outboxes. */
export const outboxMetrics: OutboxMetrics = new OutboxMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.outbox.metrics', () => {
  outboxMetrics.$testReset();
});
