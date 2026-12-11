import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { DeveloperError, provider, testResets } from '@leyyo/core';
import { HttpClient } from '@leyyo/http';
import { FakeHttpClientProvider } from '@leyyo/http/testing';
import { webhooks } from '@leyyo/webhook';
import { memoryWebhookStore } from '@leyyo/webhook/testing';
import { OUTBOX_EVENT_ID_HEADER, OUTBOX_IDEMPOTENCY_HEADER, outboxes } from '@leyyo/outbox';

/** An HTTP client `crm` on a fake provider that records the requests. */
function crm(): FakeHttpClientProvider {
  const fake = FakeHttpClientProvider.create().client({ timeoutMs: 1000 }).attach();
  new HttpClient({ name: 'crm', baseUrl: 'https://crm.example.com/api' }).attach();
  return fake;
}

afterEach(async () => {
  provider.$testClear('http-client');
  await testResets.$testRun();
});

describe('outbox targets', () => {
  test('[outbox-t40] an emitted webhook is kept once in the webhook store, keyed by its outbox id', async () => {
    webhooks.attach('main', memoryWebhookStore());
    const outbox = outboxes.get();
    const id = await outbox
      .in()
      .emit('invoices.invoice-paid', { invoiceId: 'i-1' }, { owner: 'org-1' });
    assert.equal(await outbox.runOnce(), 1);
    // The relay may send a message twice; the second emit of the same key adds nothing.
    const again = await webhooks.emit({
      owner: 'org-1',
      type: 'invoices.invoice-paid',
      data: { invoiceId: 'i-1' },
      key: `outbox:${id}`,
    });
    assert.equal(again.outcome, 'kept');
    const message = await webhooks.findMessage(again.messageId);
    testMatch.like(message, { owner: 'org-1', type: 'invoices.invoice-paid' });
    testMatch.like(JSON.parse(message?.body ?? '{}'), { data: { invoiceId: 'i-1' } });
  });

  test('[outbox-t41] a webhook with a key of its own is emitted under that key', async () => {
    webhooks.attach('main', memoryWebhookStore());
    const outbox = outboxes.get();
    await outbox
      .in()
      .emit('invoices.invoice-paid', { invoiceId: 'i-2' }, { owner: 'org-1', key: 'paid:i-2:3' });
    assert.equal(await outbox.runOnce(), 1);
    const again = await webhooks.emit({
      owner: 'org-1',
      type: 'invoices.invoice-paid',
      data: {},
      key: 'paid:i-2:3',
    });
    assert.equal(again.outcome, 'kept');
  });

  test('[outbox-t42] a call goes through the named client with the event id and an idempotency key', async () => {
    const fake = crm();
    const outbox = outboxes.get();
    const id = await outbox.in().call('crm', 'POST', '/contacts', {
      body: { email: 'a@example.com' },
      query: { notify: true },
      headers: { 'x-source': 'orders' },
    });
    assert.equal(await outbox.runOnce(), 1);
    const [request] = fake.sent;
    testMatch.like(request, {
      method: 'POST',
      url: 'https://crm.example.com/api/contacts?notify=true',
    });
    const headers = Object.fromEntries(
      Object.entries(request?.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v]),
    );
    testMatch.like(headers, {
      [OUTBOX_EVENT_ID_HEADER]: id,
      [OUTBOX_IDEMPOTENCY_HEADER.toLowerCase()]: id,
      'x-source': 'orders',
    });
    testMatch.same(JSON.parse(FakeHttpClientProvider.textOf(request)), { email: 'a@example.com' });
  });

  test('[outbox-t43] a call keeps an idempotency key of its own', async () => {
    const fake = crm();
    const outbox = outboxes.get();
    await outbox
      .in()
      .call('crm', 'PUT', '/contacts/c-1', { headers: { 'idempotency-key': 'contact:c-1:7' } });
    assert.equal(await outbox.runOnce(), 1);
    const values = Object.entries(fake.sent[0]?.headers ?? {})
      .filter(([k]) => k.toLowerCase() === 'idempotency-key')
      .map(([, v]) => v);
    testMatch.same(values, ['contact:c-1:7']);
  });

  test('[outbox-t44] a refused call parks at once; a 429 waits for its next try', async () => {
    const fake = crm();
    const outbox = outboxes.attachMemory('calls', { maxAttempts: 10 });
    fake.replies = [FakeHttpClientProvider.reply(422), FakeHttpClientProvider.reply(429)];
    await outbox.in().call('crm', 'POST', '/contacts', { orderKey: 'a' });
    await outbox.in().call('crm', 'POST', '/contacts', { orderKey: 'b' });
    assert.equal(await outbox.runOnce(), 0);
    testMatch.same(await outbox.stats(), { backlog: 1, parked: 1 });
  });

  test('[outbox-t45] a call that changes nothing and a webhook without an owner are refused when written', async () => {
    const outbox = outboxes.get();
    await assert.rejects(
      outbox.in().call('crm', 'GET' as 'POST', '/contacts'),
      (e: unknown) => e instanceof DeveloperError,
    );
    await assert.rejects(
      outbox.in().emit('invoices.invoice-paid', {}, { owner: '' }),
      (e: unknown) => e instanceof DeveloperError,
    );
    testMatch.same(await outbox.stats(), { backlog: 0, parked: 0 });
  });
});
