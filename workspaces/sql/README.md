<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                       ░██   ░██
                       ░██   ░██
 ░███████ ░██    ░██░████████░████████  ░███████░██    ░██
░██    ░██░██    ░██   ░██   ░██    ░██░██    ░██░██  ░██
░██    ░██░██    ░██   ░██   ░██    ░██░██    ░██ ░█████
░██    ░██░██   ░███   ░██   ░███   ░██░██    ░██░██  ░██
 ░███████  ░█████░██    ░████░██░█████  ░███████░██    ░██

                    ░██
                    ░██
 ░███████  ░████████░██
░██       ░██    ░██░██
 ░███████ ░██    ░██░██
       ░██░██   ░███░██
 ░███████  ░█████░██░██
                 ░██
                 ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 outbox
🟩 sql
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental — 0.x, no stability promise yet.

# @leyyo/outbox-sql

The store of `@leyyo/outbox` on a connection of `@leyyo/sql`: PostgreSQL, MySQL and SQLite. The
messages are rows of one table, written in the caller's transaction, so they are committed or rolled
back with the business data.

```bash
npm install @leyyo/core @leyyo/outbox @leyyo/outbox-sql @leyyo/sql @leyyo/sql-postgres
```

## Use

```ts
import { OutboxSql } from '@leyyo/outbox-sql';

OutboxSql.create().configure({ sql: 'main' }).attach(); // the outbox `main` on `sqls.get('main')`
OutboxSql.create('billing').configure({ sql: 'billing', table: 'billing_outbox' }).attach();
```

| Option                          | Default        | What it does                                                     |
| ------------------------------- | -------------- | ---------------------------------------------------------------- |
| `sql`                           |                | the connection of `@leyyo/sql` whose transactions carry the rows |
| `table`                         | `leyyo_outbox` | the table; lowercase snake_case, several outboxes may share it   |
| `batchSize`, `maxAttempts`, ... | the settings   | the relay of this outbox (see `@leyyo/outbox`)                   |

Write with `outboxes.get(name).in(tx)`, `tx` being the transaction of `sqls.get(sql).transaction`;
without a transaction the row is written on its own. `tx` is a live transaction of that
connection, or the connection itself inside its current transaction (`@Transactional`); anything
else (another connection's transaction, an ended one, an object that runs no statements) is refused
(`leyyo.outbox.sql.invalid-transaction`). The check asks `activeTransaction` of `@leyyo/sql`
(2.0.39 or later), so it never opens a transaction or borrows a connection (outbox-t66).

## The table

The schema step `outbox` (`leyyo run core.schema`) makes the table and its indexes, or the start
does when `OUTBOX_SCHEMA_ON_START` (or `SCHEMA_ON_START`) says so. When the start does not make
it (`staging`, `production`), it asks the database's catalog, and a missing table stops the start
with `leyyo.outbox.missing-table`, which names `leyyo run core.schema`, instead of failing every
write and every round of the relay (outbox-t68). Each row has a sequence number
(an identity column, `AUTOINCREMENT`, `AUTO_INCREMENT`), so "oldest first" never depends on the
clocks of the pods; leases and retry times use the database's clock.

| Database   | Claims                                                          |
| ---------- | --------------------------------------------------------------- |
| PostgreSQL | a conditional `UPDATE` per message                              |
| MySQL      | a conditional `UPDATE` per message                              |
| SQLite     | a conditional `UPDATE` per message (one writer per file anyway) |

Developer errors: `leyyo.outbox.sql.invalid-table`, `leyyo.outbox.sql.invalid-transaction`,
`leyyo.outbox.sql.unsupported` (a dialect other than the three), `leyyo.outbox.sql.configured`,
`leyyo.outbox.sql.not-configured`.
