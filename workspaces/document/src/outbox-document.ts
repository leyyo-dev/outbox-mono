import { config, DeveloperError, systemInfo } from '@leyyo/core';
import { documents } from '@leyyo/document';
import { outboxes, type Outbox, type OutboxAttachOptions } from '@leyyo/outbox';
import { OutboxDocumentConfig } from './config/outbox-document.config.ts';
import { OUTBOX_DOCUMENT_COLLECTION, OutboxDocumentStore } from './document-store.ts';

/** Where an outbox keeps its messages on `@leyyo/document`, and the tuning of its relay. */
export interface OutboxDocumentOptions extends Omit<OutboxAttachOptions, 'memory'> {
  /** The document store of `@leyyo/document` whose transactions carry the messages. */
  readonly document: string;
  /**
   * The collection; `OUTBOX_DOCUMENT_COLLECTION`, else `leyyo_outbox`. Lowercase snake_case;
   * several outboxes and several applications may share it (each relay claims only its own
   * application's messages).
   */
  readonly collection?: string;
  /**
   * The application's name in the documents; `OUTBOX_DOCUMENT_SERVICE`, else
   * `systemInfo.serviceName` of `@leyyo/core`. A relay claims only the messages of this name.
   */
  readonly service?: string;
}

/**
 * The setup of an outbox on `@leyyo/document`:
 * `OutboxDocument.create('orders').configure({ document: 'main' }).attach()`; then
 * `outboxes.get('orders').in(tx).publish(...)` writes in a transaction of that store
 * (`documents.get('main').transaction(async (tx) => ...)`).
 */
export class OutboxDocument {
  private _options: OutboxDocumentOptions | undefined;

  private constructor(private readonly _name: string) {}

  /** Starts the setup of the outbox of a name (`main` by default). */
  static create(name = 'main'): OutboxDocument {
    return new OutboxDocument(name);
  }

  /**
   * Names the document store, the collection and the tuning of the relay.
   * @throws {DeveloperError} `leyyo.outbox.document.configured` when called twice.
   */
  configure(options: OutboxDocumentOptions): this {
    if (this._options !== undefined) {
      throw new DeveloperError(
        'leyyo.outbox.document.configured',
        `The outbox ${this._name} is configured`,
        {
          outbox: this._name,
          fix: 'Call configure once per setup.',
        },
      );
    }
    this._options = options;
    return this;
  }

  /**
   * Adds the outbox to `outboxes`; its store opens with the application. A document store that is
   * attached already and runs no transactions is refused here; one attached later is checked
   * when the outbox opens, at the start.
   * @throws {DeveloperError} `leyyo.outbox.document.not-configured` without `configure`,
   * `leyyo.outbox.document.no-transactions`, and the errors of `outboxes.attach`.
   */
  attach(): Outbox {
    const options = this._options;
    if (options === undefined) {
      throw new DeveloperError(
        'leyyo.outbox.document.not-configured',
        `The outbox ${this._name} names no document store`,
        {
          outbox: this._name,
          fix: `OutboxDocument.create('${this._name}').configure({ document: 'main' }).attach()`,
        },
      );
    }
    const { document, collection, service, ...relay } = options;
    let resolvedService: string | undefined;
    const store = new OutboxDocumentStore(
      this._name,
      document,
      // Checked at once when the code names it; the config is read at the store's first use,
      // since it is not loaded yet when the outbox is attached.
      collection ??
        (() => config.get(OutboxDocumentConfig).collection ?? OUTBOX_DOCUMENT_COLLECTION),
      () => documents.get(document),
      // Read once, on the first write or claim.
      () =>
        (resolvedService ??=
          service ?? config.get(OutboxDocumentConfig).service ?? systemInfo.serviceName ?? ''),
    );
    if (documents.find(document) !== undefined) {
      // The store is attached already: its driver is known, so the check needs no start.
      store.checkTransactions();
    }
    return outboxes.attach(this._name, store, relay);
  }
}
