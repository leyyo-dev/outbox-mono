import { DeveloperError } from '@leyyo/core';
import type {
  OutboxDraft,
  OutboxRoute,
  OutboxRow,
  OutboxStats,
  OutboxStore,
  OutboxTransaction,
  OutboxUnparkFilter,
} from './store.ts';

/** A transaction that runs work after its commit (`afterCommit` of a `@leyyo/sql` transaction). */
interface CommitHooks {
  afterCommit(work: () => void): void;
}

/** A message in memory with the relay's bookkeeping. */
interface MemoryEntry {
  readonly draft: OutboxDraft;
  readonly seq: number;
  attempts: number;
  retryAt: number | undefined;
  isParked: boolean;
  claimedBy: string | undefined;
  claimedUntil: number | undefined;
}

/**
 * The store of an outbox without one of its own (design section 3): messages wait in the memory
 * of the pod and are kept only after the commit of the caller's transaction (`afterCommit`), at
 * once outside a transaction. A pod that dies loses them, so `outboxes` warns about it in
 * `development` and `test` and refuses it elsewhere without a reason.
 */
class OutboxMemoryStore implements OutboxStore {
  readonly name = 'memory';
  private readonly _entries = new Map<string, MemoryEntry>();
  private _seq = 0;

  constructor(private readonly _onWrite: () => void = () => undefined) {}

  open(): Promise<void> {
    return Promise.resolve();
  }

  write(tx: OutboxTransaction | undefined, drafts: readonly OutboxDraft[]): Promise<void> {
    const keep = (): void => {
      for (const draft of drafts) {
        this._entries.set(draft.id, {
          draft,
          seq: this._seq++,
          attempts: 0,
          retryAt: undefined,
          isParked: false,
          claimedBy: undefined,
          claimedUntil: undefined,
        });
      }
      this._onWrite();
    };
    if (tx === undefined) {
      keep();
      return Promise.resolve();
    }
    if (!this._hasCommitHooks(tx)) {
      return Promise.reject(
        new DeveloperError(
          'leyyo.outbox.memory-without-commit',
          'A memory outbox cannot see the commit of this transaction',
          {
            hint: 'A memory outbox keeps a message only after the commit; this transaction has no afterCommit, so a rollback could not drop the message.',
            fix: 'Attach a store that writes in the transaction (OutboxSql of @leyyo/outbox-sql), or pass a transaction of @leyyo/sql, which has afterCommit.',
          },
        ),
      );
    }
    tx.afterCommit(keep);
    return Promise.resolve();
  }

  claim(
    owner: string,
    limit: number,
    leaseMs: number,
    closed: readonly OutboxRoute[] = [],
  ): Promise<readonly OutboxRow[]> {
    const now = Date.now();
    const ordered = [...this._entries.values()].sort((a, b) => a.seq - b.seq);
    const blocked = new Set<string>();
    const claimed: OutboxRow[] = [];
    for (const entry of ordered) {
      const key = entry.draft.orderKey;
      const isDue =
        claimed.length < limit &&
        (key === undefined || !blocked.has(key)) &&
        !entry.isParked &&
        !closed.some((c) => this._isOf(entry.draft, c)) &&
        (entry.retryAt === undefined || entry.retryAt <= now) &&
        (entry.claimedUntil === undefined || entry.claimedUntil <= now);
      if (!isDue) {
        if (key !== undefined) {
          // An unsent message not claimed now holds the later ones of its key, parked ones too;
          // one claimed now lets them follow in the same claim (outbox-89).
          blocked.add(key);
        }
        continue;
      }
      entry.claimedBy = owner;
      entry.claimedUntil = now + leaseMs;
      claimed.push({ ...entry.draft, attempts: entry.attempts });
    }
    return Promise.resolve(claimed);
  }

  delete(id: string, owner: string): Promise<boolean> {
    const entry = this._held(id, owner);
    if (entry === undefined) {
      return Promise.resolve(false);
    }
    this._entries.delete(id);
    return Promise.resolve(true);
  }

  release(id: string, owner: string): Promise<void> {
    const entry = this._held(id, owner);
    if (entry !== undefined) {
      entry.claimedBy = undefined;
      entry.claimedUntil = undefined;
    }
    return Promise.resolve();
  }

  fail(
    id: string,
    owner: string,
    failure: { readonly attempts: number; readonly name: string; readonly retryAfterMs?: number },
  ): Promise<void> {
    const entry = this._held(id, owner);
    if (entry !== undefined) {
      entry.attempts = failure.attempts;
      entry.isParked = failure.retryAfterMs === undefined;
      entry.retryAt =
        failure.retryAfterMs === undefined ? undefined : Date.now() + failure.retryAfterMs;
      entry.claimedBy = undefined;
      entry.claimedUntil = undefined;
    }
    return Promise.resolve();
  }

  unpark(filter: OutboxUnparkFilter): Promise<number> {
    let count = 0;
    for (const [id, entry] of this._entries) {
      if (
        entry.isParked &&
        (filter.ids === undefined || filter.ids.includes(id)) &&
        (filter.target === undefined || filter.target === entry.draft.target)
      ) {
        entry.isParked = false;
        entry.attempts = 0;
        count++;
      }
    }
    return Promise.resolve(count);
  }

  stats(): Promise<OutboxStats> {
    let parked = 0;
    for (const entry of this._entries.values()) {
      if (entry.isParked) {
        parked++;
      }
    }
    return Promise.resolve({ backlog: this._entries.size - parked, parked });
  }

  private _isOf(draft: OutboxDraft, route: OutboxRoute): boolean {
    return draft.target === route.target && draft.connection === route.connection;
  }

  private _held(id: string, owner: string): MemoryEntry | undefined {
    const entry = this._entries.get(id);
    return entry?.claimedBy === owner ? entry : undefined;
  }

  private _hasCommitHooks(tx: OutboxTransaction): tx is CommitHooks {
    return typeof (tx as Partial<CommitHooks>).afterCommit === 'function';
  }
}

/**
 * A memory store (design section 3), for `outboxes.attachMemory` and for tests of the relay; an
 * application of several pods never runs on it.
 * @param onWrite Called after messages were kept, so the relay sends them without waiting.
 */
export function memoryOutboxStore(onWrite?: () => void): OutboxStore {
  return new OutboxMemoryStore(onWrite);
}
