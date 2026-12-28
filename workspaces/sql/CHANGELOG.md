# Changelog

## 0.1.15 (2026-12-28)

OutboxCallMethod is a defined literal with texts

## 0.1.14 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 0.1.13 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 0.1.12 (2026-12-25)

raise the ranges of packages whose newer names are imported

## 0.1.11 (2026-12-25)

outbox: claims, parked events and handlers hold on failures

## 0.1.10 (2026-12-24)

tests: the tick-only relay on PostgreSQL and MySQL (outbox-t122)

## 0.1.9 (2026-12-23)

tests: suites against real servers record their run with vitestKit.useRealRun (site-33)

## 0.1.8 (2026-12-18)

outbox-sql: SKIP LOCKED claims on PostgreSQL and MySQL (outbox-3), Spanner by commit timestamp (queue-289)

## 0.1.7 (2026-12-17)

SQL outbox on SQL Server and Oracle (queue-289)

## 0.1.6 (2026-12-11)

outbox: changelogs say how to upgrade a 0.1.4 table and that the writer wakes its relay at commit

## 0.1.5 (2026-12-11)

outbox: document store, service column, postgres wake-up, several rows per key

Upgrading from 0.1.4: a table made by 0.1.4 has no `service` column, and a start that does not
make the schema (`staging`, `production`) stops with `leyyo.outbox.missing-table` until
`leyyo run core.schema` adds it (`ALTER TABLE ... ADD COLUMN service ... DEFAULT ''`). Run the
schema step before the new version starts.

## 0.1.4 (2026-12-10)

outbox: a missing SQL table stops the start (outbox-63)

## 0.1.3 (2026-12-10)

outbox: run in the caller's active transaction, ServiceUnavailableError on stop, a cut round that sent continues at once

## 0.1.2 (2026-12-10)

Outbox: an owner per relay round, the lease budget, release of unsent tails, drain fences

## 0.1.1 (2026-12-07)

Make the outbox stable, fail a write that makes a refused memory outbox

## 0.1.0 (2026-12-07)

Add the outbox: relay, broker and queue targets, the SQL store and the store suite
