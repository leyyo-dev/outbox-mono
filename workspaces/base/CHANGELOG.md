# Changelog

## 2.0.19 (2026-12-28)

OutboxCallMethod is a defined literal with texts

## 2.0.18 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.17 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.16 (2026-12-25)

outbox: claims, parked events and handlers hold on failures

## 2.0.15 (2026-12-24)

a store attached after the start is opened as it is attached (record-39)

## 2.0.14 (2026-12-23)

a memory outbox is checked at its first write too, so a process that never opens its outboxes is covered (prd.12)

## 2.0.13 (2026-12-23)

a memory outbox on an isolate host runs by the one reason and names its risk; an empty reason option no longer hides OUTBOX_MEMORY_REASON (prd.12)

## 2.0.12 (2026-12-23)

the relay runs at the ticks only on an isolate host; a second tick never joins a running one (entity-648)

## 2.0.11 (2026-12-23)

outbox: publish and enqueue take a deadline, kept as a point in time and handed on by the relay (server-441)

## 2.0.10 (2026-12-17)

Edge ticks: the round leyyo.outbox.relays of scheduledRounds empties the outboxes (queue-290)

## 2.0.9 (2026-12-11)

memory refusal: the fix leads with the one-line reason for a single-pod application, the shared store second (common-1872)

## 2.0.8 (2026-12-11)

outbox: changelogs say how to upgrade a 0.1.4 table and that the writer wakes its relay at commit

## 2.0.7 (2026-12-11)

outbox: document store, service column, postgres wake-up, several rows per key

The pod that writes now wakes its own relay at the commit, so a message leaves without waiting
for the next poll (`intervalMs`).

## 2.0.6 (2026-12-10)

outbox: stores open with the start checks (OnVerify), before any port is opened

## 2.0.5 (2026-12-10)

outbox: a missing SQL table stops the start (outbox-63)

## 2.0.4 (2026-12-10)

outbox: run in the caller's active transaction, ServiceUnavailableError on stop, a cut round that sent continues at once

## 2.0.3 (2026-12-10)

Outbox: an owner per relay round, the lease budget, release of unsent tails, drain fences

## 2.0.2 (2026-12-07)

Add the outbox hooks: a relay started or stopped, a message parked

## 2.0.1 (2026-12-07)

Add the webhook and HTTP targets of the outbox and park messages a target refuses

## 2.0.0 (2026-12-07)

Make the outbox stable, fail a write that makes a refused memory outbox

## 0.1.0 (2026-12-07)

Add the outbox: relay, broker and queue targets, the SQL store and the store suite
