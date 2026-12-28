# Contributing

A Leyyo monorepo (the leyyo `mon` rules). Its packages live in `workspaces/<folder>` and each has its
own version; the root `workspaces` field lists them in build order. The developer tools (bump, commit,
publish, banner, generate) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing
a CI runs needs it.

## Dependencies

- `@leyyo/core` comes from the registry; it is a peer dependency of every package, and a dev
  dependency for its own tests.
- Inside this repository packages resolve to their source through the `@leyyo/outbox-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.
  Every Leyyo monorepo has its own condition, so packages of another one resolve to their `dist/`.

## Code

English, JSDoc on every export, `.ts` extensions in relative imports, `import type`, full
strictness, no `any`, standard TC39 decorators, `@leyyo/core` imported first. FQNs come from each
package's `src/leyyo/namespace.ts` (prefix `leyyo.outbox`, made with `leyyo g fqn leyyo.outbox -w base`), never
typed by hand: `@Fqn(FQN)`, `@ErrorDef(FQN, { ... })` and `@Config(FQN, ...)` add the class name,
`FQN.of('X')` names anything else.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`. Every test name starts with its
  id, `[outbox-t12] ...`, taken with `node commands/next-id.cjs outbox N --kind t` in leyyo/common-mono.
- The shared store suite (`outboxStoreSuite` of `@leyyo/outbox-testing/suite`) runs on memory, SQLite and the memory document store
  of `@leyyo/document/testing` always, on PostgreSQL and MySQL when their keys are set (`SQL_POSTGRES_*`, `SQL_MYSQL_*`;
  the `ly-postgres` and `ly-mysql` containers of leyyo/docker-compose).
- Test runs are quiet: test workers write nothing to stdout (`vitest.setup.ts`).
- A run against the real servers is recorded in `docs/real-runs.json`: every suite gated on a
  server's keys says what it runs against (`vitestKit.useRealRun(...)` of `@leyyo/test/vitest`,
  first in its `describe`). Record with a full run, the server keys set and `LEYYO_REAL_RUNS=1`
  (`LEYYO_REAL_RUNS=1 npm test`), never with a filter (`-t`, one file): the line counts the tests
  that ran. Without the switch nothing is written.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of
each package it changes and leaves the others as they are. Stage the files (`git add`), then
`leyyo commit "<message>"` raises the build number of the changed packages when needed
(`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook
(`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves
the version of a package that did not change.
