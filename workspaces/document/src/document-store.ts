import { BaseError, DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  DocumentChangedError,
  DocumentMissingError,
  type DocumentBase,
  type DocumentCollection,
  type DocumentRecord,
  type DocumentTransaction,
  type DocumentValue,
  type DocumentWhere,
} from '@leyyo/document';
import type {
  OutboxDraft,
  OutboxRow,
  OutboxStats,
  OutboxStore,
  OutboxTransaction,
} from '@leyyo/outbox';

const log = logger.named('leyyo.outbox.DocumentStore');

/** The collection of an outbox when its options name none. */
export const OUTBOX_DOCUMENT_COLLECTION = 'leyyo_outbox';

const COLLECTION = /^[a-z_][a-z0-9_]{0,47}$/;

/**
 * The key of the counter that numbers the messages of a collection, so "oldest first" never
 * depends on the clocks of the pods. A counter document has none of the fields of a message, so
 * no query of the store finds it.
 */
const SEQ_KEY = 'leyyo-outbox-seq';

/** `dueAt` of a parked message: never due. */
const NEVER = Number.MAX_SAFE_INTEGER;

/** How many candidates a claim reads per query, at least. */
const MIN_PAGE = 50;

/** How many pages of candidates one claim reads at most, so a blocked backlog costs a bound. */
const MAX_PAGES = 4;

/** A message as a document of the collection. */
interface OutboxDocumentValue extends DocumentValue {
  readonly outbox: string;
  readonly service: string;
  readonly seq: number;
  readonly target: string;
  readonly connection: string;
  readonly destination: string;
  readonly payload: string;
  readonly orderKey: string | null;
  readonly correlationId: string | null;
  readonly createdAt: number;
  readonly attempts: number;
  /** When the message may be claimed next: 0 at once, a lease's or a retry's end, `NEVER` parked. */
  readonly dueAt: number;
  readonly isParked: boolean;
  readonly failure: string | null;
  readonly claimedBy: string | null;
}

/** What the store needs of a document store of `@leyyo/document`, found by its name. */
type DocumentSource = () => DocumentBase;

/** The application's name in the documents: `systemInfo.serviceName` of `@leyyo/core` by default. */
type ServiceSource = () => string;

const SERVICE_OF_PROCESS: ServiceSource = () => systemInfo.serviceName ?? '';

/**
 * The store of an outbox on a document store of `@leyyo/document` (outbox-5): a message is a
 * document written in the caller's transaction (`DocumentTransaction`), so it is committed or
 * rolled back with the caller's documents. Several outboxes and several applications may share one
 * collection; each document carries its outbox and the application that wrote it (`service`), and
 * a relay claims only its own application's. A counter of the collection numbers the messages
 * (`seq`), so the order never depends on the clocks of the pods, and a claim takes the due messages
 * of a key in order while each older one is taken by it (outbox-89); leases and retry times use the
 * pod's clock, as a document store has no clock to ask. A claim is a replace with the CAS of the
 * document it read, so of two relays one wins; a driver that gives no CAS claims in a transaction.
 * @internal
 */
export class OutboxDocumentStore implements OutboxStore {
  private _collectionName: string | undefined;
  private readonly _collectionSource: () => string;

  /**
   * @param _outbox The name of the outbox.
   * @param _documentName The name of the document store in `documents`.
   * @param collection The collection, or a function that gives it on first use (read from the
   * config, which is not loaded yet when the outbox is attached).
   * @param _source Gives the document store.
   * @param _service The name of the application in the documents, asked at every write and claim.
   * @throws {DeveloperError} `leyyo.outbox.document.invalid-collection` for a collection given as
   * a string that is not lowercase snake_case; one of a function is checked at its first use.
   */
  constructor(
    private readonly _outbox: string,
    private readonly _documentName: string,
    collection: string | (() => string),
    private readonly _source: DocumentSource,
    private readonly _service: ServiceSource = SERVICE_OF_PROCESS,
  ) {
    if (typeof collection === 'string') {
      this._collectionName = this._checked(collection);
      this._collectionSource = () => collection;
    } else {
      this._collectionSource = collection;
    }
  }

  /** The collection's name, checked once on its first use. */
  private get _name(): string {
    this._collectionName ??= this._checked(this._collectionSource());
    return this._collectionName;
  }

  private _checked(collection: string): string {
    if (!COLLECTION.test(collection)) {
      throw new DeveloperError(
        'leyyo.outbox.document.invalid-collection',
        `The outbox collection ${collection} is not lowercase snake_case`,
        {
          outbox: this._outbox,
          collection,
          hint: 'Database objects are lowercase snake_case; the collection names the indexes of the outbox too, so at most 48 characters.',
          fix: `Name a plain collection: .configure({ document: '${this._documentName}', collection: '${OUTBOX_DOCUMENT_COLLECTION}' }) or OUTBOX_DOCUMENT_COLLECTION=${OUTBOX_DOCUMENT_COLLECTION}.`,
        },
      );
    }
    return collection;
  }

  /**
   *
   */
  get name(): string {
    return `document:${this._documentName}`;
  }

  /**
   * Checks the document store: it must run transactions, since the messages are written in the
   * caller's.
   * @throws {DeveloperError} `leyyo.outbox.document.no-transactions`.
   */
  open(): Promise<void> {
    try {
      this.checkTransactions();
      return Promise.resolve();
    } catch (e) {
      return Promise.reject(BaseError.cast(e));
    }
  }

  /**
   * Refuses a document store whose driver runs no transactions; `OutboxDocument.attach` calls it
   * when the store is attached already, `open` at the start otherwise.
   * @throws {DeveloperError} `leyyo.outbox.document.no-transactions`.
   */
  checkTransactions(): void {
    this._resolve();
  }

  /**
   *
   */
  planSchema(): Promise<readonly string[]> {
    const c = this._name;
    return Promise.resolve([
      `collection ${c}`,
      `index ix_${c}_due on ${c} (outbox, service, dueAt, seq)`,
      `index ix_${c}_order_key on ${c} (outbox, service, orderKey, seq)`,
    ]);
  }

  /**
   * Makes the collection and the indexes of a claim when they are missing: the due messages of an
   * outbox of an application, and the older ones of an order key.
   */
  async applySchema(): Promise<void> {
    const collection = this._collection();
    const c = this._name;
    await collection.ensureCollection();
    // Together where the store takes that (DynamoDB waits for each new index to settle).
    await collection.ensureIndexes([
      { name: `ix_${c}_due`, fields: ['outbox', 'service', 'dueAt', 'seq'] },
      { name: `ix_${c}_order_key`, fields: ['outbox', 'service', 'orderKey', 'seq'] },
    ]);
  }

  /**
   * Writes the messages in the caller's transaction, numbered by the counter of the collection
   * first (outside the transaction: a rollback leaves a gap, never a duplicate).
   * @throws {DeveloperError} `leyyo.outbox.document.invalid-transaction` for a `tx` that is not a
   * transaction of `@leyyo/document`.
   */
  async write(tx: OutboxTransaction | undefined, drafts: readonly OutboxDraft[]): Promise<void> {
    if (drafts.length === 0) {
      return;
    }
    const transaction = tx === undefined ? undefined : this._transactionOf(tx);
    const collection = this._collection();
    const last = await collection.increment(SEQ_KEY, {
      delta: drafts.length,
      initial: drafts.length,
    });
    const first = last - drafts.length + 1;
    const service = this._service();
    const now = Date.now();
    for (const [index, draft] of drafts.entries()) {
      const value: OutboxDocumentValue = {
        outbox: this._outbox,
        service,
        seq: first + index,
        target: draft.target,
        connection: draft.connection,
        destination: draft.destination,
        payload: draft.payload,
        orderKey: draft.orderKey ?? null,
        correlationId: draft.correlationId ?? null,
        createdAt: now,
        attempts: 0,
        dueAt: 0,
        isParked: false,
        failure: null,
        claimedBy: null,
      };
      if (transaction === undefined) {
        await collection.insert(draft.id, value);
      } else {
        await transaction.insert(collection, draft.id, value);
      }
    }
  }

  /**
   *
   */
  async claim(owner: string, limit: number, leaseMs: number): Promise<readonly OutboxRow[]> {
    const collection = this._collection();
    const wanted = Math.max(1, Math.floor(limit));
    const lease = Math.max(1, Math.floor(leaseMs));
    const page = Math.max(MIN_PAGE, wanted);
    // Keys whose messages this claim took, with how many; a key with an older message not taken
    // here is blocked, and every later one of it waits behind that message (outbox-89).
    const takenOfKey = new Map<string, number>();
    const blocked = new Set<string>();
    const claimed: OutboxRow[] = [];
    try {
      // The next page starts after the last message read: a claimed one leaves the due ones, so
      // an offset would skip messages.
      let after = -1;
      for (let index = 0; index < MAX_PAGES && claimed.length < wanted; index++) {
        const found = await collection.find({
          where: [
            ...this._own(),
            { path: 'dueAt', op: 'lte', values: [Date.now()] },
            { path: 'seq', op: 'gt', values: [after] },
          ],
          orderBy: [{ path: 'seq', direction: 'asc' }],
          limit: page,
          isConsistent: true,
        });
        for (const record of found) {
          if (claimed.length >= wanted) {
            break;
          }
          const value = record.value as OutboxDocumentValue;
          after = value.seq;
          const key = value.orderKey;
          if (key !== null) {
            if (blocked.has(key)) {
              continue;
            }
            // Every older message of the key still in the collection must be one taken here.
            const taken = takenOfKey.get(key) ?? 0;
            if ((await this._countOlder(collection, key, value.seq)) !== taken) {
              blocked.add(key);
              continue;
            }
          }
          const row = await this._take(collection, record, owner, lease);
          if (row !== undefined) {
            claimed.push(row);
            if (key !== null) {
              takenOfKey.set(key, (takenOfKey.get(key) ?? 0) + 1);
            }
          } else if (key !== null) {
            blocked.add(key);
          }
        }
        if (found.length < page) {
          break;
        }
      }
    } catch (e) {
      // A claim that may have been written is given back, so the message goes at once, not
      // after its lease.
      await this._releasePartialClaim(
        owner,
        claimed.map((row) => row.id),
      );
      throw e;
    }
    return claimed;
  }

  /** How many older messages of the same key and application are still in the collection. */
  private async _countOlder(
    collection: DocumentCollection,
    orderKey: string,
    seq: number,
  ): Promise<number> {
    return collection.count(
      [
        ...this._own(),
        { path: 'orderKey', op: 'eq', values: [orderKey] },
        { path: 'seq', op: 'lt', values: [seq] },
      ],
      { isConsistent: true },
    );
  }

  /**
   * Claims one message read by the query, unless another relay changed it since: a replace with
   * the CAS of the read, or in a transaction when the driver gives no CAS.
   */
  private async _take(
    collection: DocumentCollection,
    record: DocumentRecord,
    owner: string,
    leaseMs: number,
  ): Promise<OutboxRow | undefined> {
    const value = record.value as OutboxDocumentValue;
    const claimedValue = (): OutboxDocumentValue => ({
      ...value,
      claimedBy: owner,
      dueAt: Date.now() + leaseMs,
    });
    const isTaken = await this._replaceIf(collection, record, (current) =>
      current.dueAt <= Date.now() && current.attempts === value.attempts && !current.isParked
        ? claimedValue()
        : undefined,
    );
    if (!isTaken) {
      return undefined;
    }
    return {
      id: record.key,
      target: value.target,
      connection: value.connection,
      destination: value.destination,
      payload: value.payload,
      orderKey: value.orderKey ?? undefined,
      correlationId: value.correlationId ?? undefined,
      attempts: value.attempts,
    };
  }

  private async _releasePartialClaim(owner: string, ids: readonly string[]): Promise<void> {
    for (const id of ids) {
      try {
        await this.release(id, owner);
      } catch (e) {
        // If the store is still unavailable, these claims are recovered after their lease.
        log.warn('a partial document outbox claim could not be released', BaseError.cast(e), {
          outbox: this._outbox,
          claims: ids.length,
        });
        return;
      }
    }
  }

  /**
   *
   */
  async delete(id: string, owner: string): Promise<boolean> {
    const collection = this._collection();
    const record = await this._held(collection, id, owner);
    if (record === undefined) {
      return false;
    }
    try {
      await collection.remove(id, record.cas === undefined ? {} : { cas: record.cas });
      return true;
    } catch (e) {
      if (e instanceof DocumentChangedError || e instanceof DocumentMissingError) {
        return false;
      }
      throw e;
    }
  }

  /**
   *
   */
  async release(id: string, owner: string): Promise<void> {
    await this._change(id, owner, (value) => ({ ...value, claimedBy: null, dueAt: 0 }));
  }

  /**
   *
   */
  async fail(
    id: string,
    owner: string,
    failure: { readonly attempts: number; readonly name: string; readonly retryAfterMs?: number },
  ): Promise<void> {
    const isParked = failure.retryAfterMs === undefined;
    await this._change(id, owner, (value) => ({
      ...value,
      attempts: failure.attempts,
      failure: failure.name.slice(0, 255),
      isParked,
      dueAt: isParked ? NEVER : Date.now() + Math.max(0, Math.floor(failure.retryAfterMs ?? 0)),
      claimedBy: null,
    }));
  }

  /**
   *
   */
  async stats(): Promise<OutboxStats> {
    const collection = this._collection();
    const total = await collection.count(this._own(), { isConsistent: true });
    const parked = await collection.count([...this._own(), { path: 'isParked', op: 'true' }], {
      isConsistent: true,
    });
    return { backlog: total - parked, parked };
  }

  /** Changes a message while `owner` holds it; nothing when it no longer does. */
  private async _change(
    id: string,
    owner: string,
    next: (value: OutboxDocumentValue) => OutboxDocumentValue,
  ): Promise<void> {
    const collection = this._collection();
    const record = await this._held(collection, id, owner);
    if (record !== undefined) {
      await this._replaceIf(collection, record, (current) =>
        current.claimedBy === owner ? next(current) : undefined,
      );
    }
  }

  /** The message of the id, of this outbox and application, while `owner` holds it. */
  private async _held(
    collection: DocumentCollection,
    id: string,
    owner: string,
  ): Promise<DocumentRecord | undefined> {
    const record = await collection.get(id);
    const value = record?.value as OutboxDocumentValue | undefined;
    return value?.outbox === this._outbox &&
      value.service === this._service() &&
      value.claimedBy === owner
      ? record
      : undefined;
  }

  /**
   * Replaces a document unless it changed since `record` was read; `next` says what it becomes,
   * or `undefined` to leave it. Answers whether it was replaced.
   */
  private async _replaceIf(
    collection: DocumentCollection,
    record: DocumentRecord,
    next: (current: OutboxDocumentValue) => OutboxDocumentValue | undefined,
  ): Promise<boolean> {
    if (record.cas === undefined) {
      return this._resolve().transaction(async (tx) => {
        const current = await tx.get(collection, record.key);
        const value =
          current === undefined ? undefined : next(current.value as OutboxDocumentValue);
        if (current === undefined || value === undefined) {
          return false;
        }
        await tx.replace(collection, current, value);
        return true;
      });
    }
    const value = next(record.value as OutboxDocumentValue);
    if (value === undefined) {
      return false;
    }
    try {
      await collection.replace(record.key, value, { cas: record.cas });
      return true;
    } catch (e) {
      // Another relay changed it after the read, or it was sent meanwhile.
      if (e instanceof DocumentChangedError || e instanceof DocumentMissingError) {
        return false;
      }
      throw e;
    }
  }

  /** The conditions of the messages of this outbox and application. */
  private _own(): DocumentWhere[] {
    return [
      { path: 'outbox', op: 'eq', values: [this._outbox] },
      { path: 'service', op: 'eq', values: [this._service()] },
    ];
  }

  private _collection(): DocumentCollection {
    return this._resolve().collection(this._name);
  }

  /** The document store, checked for transactions. */
  private _resolve(): DocumentBase {
    const store = this._source();
    if (!store.capabilities.hasTransactions) {
      throw new DeveloperError(
        'leyyo.outbox.document.no-transactions',
        `The document store ${this._documentName} (${store.tech}) runs no transactions`,
        {
          outbox: this._outbox,
          document: this._documentName,
          tech: store.tech,
          hint: 'The outbox writes its messages in the transaction of the caller, so they are committed or rolled back with the business documents; without transactions a message could go for a write that failed.',
          fix: 'Name a document store whose driver has transactions (capabilities.hasTransactions), or attach the outbox on SQL (OutboxSql of @leyyo/outbox-sql).',
        },
      );
    }
    return store;
  }

  /**
   * The caller's transaction of `@leyyo/document` (the `tx` of `documents.get(name).transaction`).
   * Only its shape can be checked: a transaction of another document store is not told apart.
   */
  private _transactionOf(tx: OutboxTransaction): DocumentTransaction {
    const candidate = tx as Partial<DocumentTransaction>;
    if (
      typeof candidate.insert === 'function' &&
      typeof candidate.get === 'function' &&
      typeof candidate.replace === 'function' &&
      typeof candidate.remove === 'function'
    ) {
      return candidate as DocumentTransaction;
    }
    throw new DeveloperError(
      'leyyo.outbox.document.invalid-transaction',
      `The outbox ${this._outbox} needs a transaction of document store ${this._documentName}`,
      {
        outbox: this._outbox,
        document: this._documentName,
        fix: `Pass the tx of documents.get('${this._documentName}').transaction(async (tx) => ...).`,
      },
    );
  }
}
