import { afterEach } from 'vitest';
import { connections } from '@leyyo/core';
import { outboxStoreSuite } from '@leyyo/outbox-testing/suite';
import { sqls, type SqlTransaction } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { OutboxSqlStore } from '../src/sql-store.ts';

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.close();
  }
  connections.$testReset();
  sqls.$testReset();
});

outboxStoreSuite('sql (sqlite)', async () => {
  const db = SqlSqlite.create('main').configure({ file: ':memory:' }).attach();
  await db.connect();
  const store = new OutboxSqlStore('main', 'main', 'leyyo_outbox', () => Promise.resolve(db));
  await store.applySchema();
  return {
    store,
    inTransaction: (work) => db.transaction((tx: SqlTransaction) => work(tx)),
  };
});
