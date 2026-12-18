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

The store of `@leyyo/outbox` on a connection of `@leyyo/sql`: PostgreSQL, MySQL, SQLite, SQL Server,
Oracle and Spanner. The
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
| `service`                       | the app's name | the application's name in the rows; its relay claims only those  |
| `batchSize`, `maxAttempts`, ... | the settings   | the relay of this outbox (see `@leyyo/outbox`)                   |

The config `OUTBOX_SQL_*` (`OutboxSqlConfig`), read at the first use of a store, gives what the
setup leaves out; the options in code win:

| Key                  | Default                                   | What it does                                  |
| -------------------- | ----------------------------------------- | --------------------------------------------- |
| `OUTBOX_SQL_TABLE`   | `leyyo_outbox`                            | the table of every SQL outbox that names none |
| `OUTBOX_SQL_SERVICE` | `systemInfo.serviceName` of `@leyyo/core` | the application's name in the rows it writes  |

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

### Waking the relays of other pods

The pod that writes wakes its own relay after the commit. On PostgreSQL the write also sends a
`NOTIFY` on a channel named after the table, in the same statement, so it arrives at the commit
and never on a rollback; every relay `LISTEN`s on it and wakes for its own outbox and service.
A lost `LISTEN` is tried again (1 s, doubling up to 30 s). MySQL, SQL Server, Oracle and SQLite
keep polling; `intervalMs` stays the fallback everywhere. The listener holds one connection of
the pool.

### Two applications on one database

Each row keeps the application that wrote it (the column `service`), and a relay claims and counts
only the rows of its own application: two services whose outbox `main` writes to the same
`leyyo_outbox` never send each other's messages, and an order key holds back only the messages of
its own application (queue-291). The name is `systemInfo.serviceName` of `@leyyo/core` (the package
name without its scope), the same on every pod of the service. Rows wait under the name that wrote
them: when a service is renamed while rows wait, set `OUTBOX_SQL_SERVICE` (or `service`) to the
old name until they are sent. A deploy that wants a table per application sets `OUTBOX_SQL_TABLE`.

A table made before the column has it added by the schema step (`ALTER TABLE ... ADD COLUMN
service ... DEFAULT ''`); until then the start stops with `leyyo.outbox.missing-table`. Rows that
were in it then carry an empty name, which only an outbox set up with `service: ''` claims.

| Database   | Claims                                                                                          |
| ---------- | ----------------------------------------------------------------------------------------------- |
| PostgreSQL | one `UPDATE ... RETURNING` over a `FOR UPDATE SKIP LOCKED` select                               |
| MySQL      | a `FOR UPDATE SKIP LOCKED` select and one `UPDATE`, in a `READ COMMITTED` transaction (MySQL 8) |
| SQLite     | a conditional `UPDATE` per message (one writer per file anyway)                                 |
| SQL Server | a conditional `UPDATE` per message                                                              |
| Oracle     | a conditional `UPDATE` per message                                                              |
| Spanner    | a conditional `UPDATE` per message                                                              |

With `SKIP LOCKED` (outbox-3) relays that claim at once pass each other's rows instead of racing
for the same ones, and a claim of 100 messages is one round trip (PostgreSQL) or three (MySQL)
instead of 101. A message of an order key is taken only when every older message of its key that
is still in the table was locked by the same claim: an older one that another relay holds keeps
the later ones waiting, as before. MySQL needs 8.0.1 or later (MariaDB 10.6 or later). Measured
on ly-postgres (PostgreSQL 16) and ly-mysql (MySQL 8), claims of 100 with sends left out:

| Pending, relays | PostgreSQL before | PostgreSQL after | MySQL before | MySQL after |
| --------------- | ----------------- | ---------------- | ------------ | ----------- |
| 1 000, 1        | 27 ms a claim     | 2.5 ms           | 66 ms        | 3.1 ms      |
| 10 000, 1       | 40 ms             | 2.5 ms           | 76 ms        | 3.3 ms      |
| 10 000, 4       | 36 ms, 224 claims | 3.0 ms, 108      | 88 ms, 310   | 5.2 ms, 108 |

With order keys (50 keys) a MySQL claim takes 5 to 8 ms with one relay and 8 to 20 ms with four
(79 to 104 ms before). Its check of the older messages of a key reads the index of the order
(`ix_<table>_outbox_seq`): on the primary key it walked every deleted row not purged yet and took
20 ms of a claim. What is left with four relays is the select's own check of each key, which walks
the deleted rows of the key until MySQL purges them. Draining 10 000
messages with 4 relays, deletes included, took 1.2 s instead of 3.8 s on PostgreSQL and 3.3 s
instead of 9.4 s on MySQL; the per-message delete is now most of a round.

On Oracle the payload is a `CLOB`, the messages of one write go as a batch of single-row inserts,
and an application without a name is stored as one space, since Oracle keeps an empty string as
`NULL`.

On Spanner (`@leyyo/newsql-spanner`, the GoogleSQL dialect; queue-289) the order is the commit
timestamp: its identity columns are bit-reversed and keep no order, so a row has no identity but a
`committed_at` written as `PENDING_COMMIT_TIMESTAMP()` and a `seq`, the place of the row in the
writes of its pod, which orders the rows of one transaction. The key is `id`. The table and its
indexes are made through `updateSchema` (the driver runs every `CREATE` so), and parameters are
named (`@p1`). Spanner allows no read of the table in the transaction after the write of a commit
timestamp, so a transaction that writes a message does not read the outbox table afterwards.

Developer errors: `leyyo.outbox.sql.invalid-table`, `leyyo.outbox.sql.invalid-transaction`,
`leyyo.outbox.sql.unsupported` (a dialect other than the six), `leyyo.outbox.sql.configured`,
`leyyo.outbox.sql.not-configured`.
