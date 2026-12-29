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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_An outbox that stores messages in a transaction and delivers them after it commits._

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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/outbox-mono

The outbox of the Leyyo platform: a message written in the transaction of the business data, sent to a broker, a queue or another target after the commit

Workspaces (each versions on its own; base and testing stable, the SQL and document stores experimental drivers):

| Workspace                                                                          | Package                                                                          | What it is                                                                                                                                   |
| ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| [base](https://github.com/leyyo-dev/outbox-mono/tree/main/workspaces/base)         | [`@leyyo/outbox`](https://www.npmjs.com/package/@leyyo/outbox)                   | the base package: `outboxes`, the relay, the targets (broker, queue), the memory outbox and the store contract (`x-be-component`).           |
| [testing](https://github.com/leyyo-dev/outbox-mono/tree/main/workspaces/testing)   | [`@leyyo/outbox-testing`](https://www.npmjs.com/package/@leyyo/outbox-testing)   | the shared store tests on Vitest (`outboxStoreSuite`), a dev dependency of tests only (`x-be-component`).                                    |
| [sql](https://github.com/leyyo-dev/outbox-mono/tree/main/workspaces/sql)           | [`@leyyo/outbox-sql`](https://www.npmjs.com/package/@leyyo/outbox-sql)           | the store on a connection of `@leyyo/sql`: PostgreSQL, MySQL, SQLite, SQL Server, Oracle, Spanner (`x-be-component`).                        |
| [document](https://github.com/leyyo-dev/outbox-mono/tree/main/workspaces/document) | [`@leyyo/outbox-document`](https://www.npmjs.com/package/@leyyo/outbox-document) | the store on a document store of `@leyyo/document` with transactions: MongoDB, Couchbase, Cosmos DB, DynamoDB, Firestore (`x-be-component`). |

The design is in [docs/design.md](docs/design.md).

## Commands

- `npm run check`: types, lint, format, unused code (knip) and tests; it must pass before a commit.
- `npm run fix`: formats and fixes what lint can.
- `leyyo commit "<message>"`, `leyyo publish`: the global leyyo CLI (`npm i -g @leyyo/cli-runner`).
- `leyyo generate <kind> <Name>` (`leyyo g`): new files of the leyyo kinds; `leyyo generate help`.
