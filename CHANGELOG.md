# Changelog

All notable changes to this package are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package uses
[Semantic Versioning](https://semver.org/) (before 1.0 a breaking change bumps the minor version).

## 0.5.5 — 2026-12-14

### Documentation

- `SECURITY.md`: how to report a vulnerability privately (a GitHub private security advisory), what to
  expect and which versions get fixes; both READMEs link it.
- README: the signatures of `SagaOrchestrator`, `SagaAdmin` and `SagaStallWatch` are `text` blocks (they
  are notation, not code).
- The README examples check (`scripts/check-readme-examples.cjs`, part of `pnpm typecheck`) refuses a
  TypeScript or JavaScript block without an `<!-- example: examples/<file> -->` marker; it used to skip
  such blocks, so they were checked by nobody.

## 0.5.4 — 2026-12-08

### Changed
- PostgreSQL 19 is supported: the full suite (both drizzle-orm lines) passes on 19.0, and CI adds 19 to its matrix.
  The README now says what the PgBouncer run covers: checked on 17.12 and 19.0 with 8 server connections per pool
  on the drizzle-orm 0.45 line, everything passes except the two specs of the test helper
  `src/testing/drop-database.ts`, which need a direct server connection. Documentation only, no code change.

## 0.5.3 — 2026-12-08

### Changed
- Peer `@hoshinotatsuya/pg-runtime` also accepts ^0.13.0 (tested on 0.13.0, now the devDependency).

## 0.5.2 — 2026-12-07

### Changed
- Peer `@hoshinotatsuya/pg-runtime` also accepts ^0.12.0 (tested on 0.12.0).

## 0.5.1 — 2026-12-07

- The `@hoshinotatsuya/pg-runtime` peer range adds `^0.11.0`; the devDependency is 0.11.0. No code change.
  pg-runtime 0.11.0 throws its own query refusals (`PoolerIncompatibleError`, `TransactionClientMisuseError`) from
  its functions as themselves instead of as the `cause` of drizzle's `DrizzleQueryError`. Nothing here depended on
  the wrapped form: the orchestrator catches a step's error inside the transaction, before pg-runtime sees it, so
  a step's `SagaStepFailure` carries what the step threw, as before; the failure text (`last_error`, `failure`,
  journal) walks the `cause` chain and skips drizzle's wrapper, so it is the same for both forms and has no
  statement or parameters; the outbox write classification reads codes along the chain. A spec in
  `saga-error-text.spec.ts` pins the text for both forms with the real error classes.
- The consumer matrix installs pg-runtime 0.11.0 in the pnpm cases (and checks that it is the installed version)
  and adds an npm family case with outbox 0.9.0 and pg-runtime 0.11.0 next to the 0.10.0 and 0.9.1 ones.
- README and README.ru: the peer range.

## 0.5.0 — 2026-11-29

- **Breaking for anyone matching message text:** all error messages, journal and failure texts written by the
  package (`last_error`, `failure`, journal `detail`, e.g. `cancelled: <reason>`, `context patched: <keys>`,
  late-reply notes), log lines, `saga-stuck` CLI output and usage, code comments and test names are now in
  English (they used to be in Russian). Match on error classes (`SagaConfigError`, `SagaPayloadError`,
  `SagaStateError`, `SagaDefinitionUnavailableError`, …), statuses and journal events instead of text.
  Behaviour and the API are unchanged.
- **drizzle-orm 1.0 support** next to 0.45: the peer range is `>=0.45.2 <0.46 || >=1.0.0-rc.6 <2`; the peer ranges
  add `@hoshinotatsuya/outbox` `^0.9.0` and `@hoshinotatsuya/pg-runtime` `^0.10.0` (their releases with drizzle-orm
  1.0 and English messages; the devDependencies are outbox 0.9.0 and pg-runtime 0.10.0).
- `defineSagaTables` is typed from the consumer's own drizzle functions (`SagaInstanceColumns`,
  `SagaJournalColumns`) instead of the inferred 0.45 builder types: its published declarations did not compile
  against drizzle-orm 1.0. Column names are `string` in the type; the journal `id` column is named by its key (the
  database name is `id`, as before).
- outbox 0.9 types `execute` as one result or a list; every saga query now goes through one internal helper that
  refuses a list (several statements in one text) instead of reading it as "no rows". A step's `tx` is outbox's
  `OutboxTransaction`, so with outbox 0.9 its `execute` answer is that union too (see `examples/quick-start.ts`).
- `pnpm test` runs the suite twice, one run after the other, each through jest-groups: against drizzle-orm 0.45.2
  and against 1.0.0-rc.6 (workspace package `test-deps/drizzle-1`, `jest.drizzle-1.config.js`); a spec in each run
  proves the loaded line, including inside outbox and pg-runtime. `pnpm typecheck` also compiles sources, specs and
  examples against 1.0 and the published declarations against both lines (`scripts/check-public-types.sh`).
- Specs, examples, the README and the `SagaConfigError` text of `sagaTransactionRunner` use
  `drizzle({ client: pool })`: in drizzle-orm 1.0 `drizzle(pool)` builds a separate pool from default settings.
- README and README.ru: a requirements table for both drizzle-orm lines.

### Migration

- On drizzle-orm 1.0, build the database with `drizzle({ client: pool })`, and install outbox 0.9.0+ and
  pg-runtime 0.10.0+.
- With outbox 0.9, read `tx.execute(...)` in steps as one result or a list (`'rows' in result`).

## 0.4.1 — 2026-11-21

First public release as `@hoshinotatsuya/pg-saga`, MIT; documentation in English and Russian; no functional
changes.

- The cross-copy mark of `SagaStepRejectedError` is now `Symbol.for('@hoshinotatsuya/pg-saga:step-rejected')`
  (it carries the package name). Copies of this package published under an earlier name do not recognise each
  other's rejections by the mark; `instanceof` within one copy is unaffected.
- README examples live in `examples/` and are type-checked against the sources (`pnpm typecheck`).
- CI moved to GitHub Actions; development dependencies bumped (arch-gates 0.12.2, jest-groups 0.7.2,
  fault-kit 0.3.1).

## 0.4.0 — 2026-11-21

Fixes from a verified external review. API and behavior change in several places — see *Migration*.

### Changed

- **The SQL ceiling of a local step is the remaining step budget.** Before each statement of the step
  transaction `statement_timeout` is set to what is left of `timeoutMs` (a smaller ceiling set by the step is
  kept). Previously a late statement ran the whole step ceiling, the ROLLBACK queued behind it and the failure
  record missed the instance row, so the step re-ran on every redelivery until DEAD. `pg_cancel_backend` is not
  used (unsafe behind a transaction-mode pooler).
- **The delivery budget in `register` is `timeoutMs + lockTimeoutMs + rollbackTimeoutMs`, taken from the
  runner.** `sagaTransactionRunner` registers its own ceilings (new option `rollbackTimeoutMs`, default 2 s).
  `deps.lockTimeoutMs` and the runner options must be integers ≥ 1.
- The stall watch walks idle instances in a circle (cursor), and an episode counts as reported only when the
  hook did not throw.
- Saga and step names with lone surrogates are rejected at definition time.

### Added

- **`blocked` status and `SagaStallWatch`**: an instance whose expected message went DEAD in the outbox is moved
  to `blocked` with a `delivery-dead` journal entry and the `blocked` hook; `stalled` hook for idle instances.
  `SagaAdmin.retry`/`resolve` work on `blocked` without an idle threshold; `stuckReport` shows `stuck` and
  `blocked`; `stats` has `blocked`; `manualRetry` has `from`; `SagaAdmin.eligible`.
- **Schema**: CHECK constraints on instances (status, `step_index >= 0`, `attempt >= 1`, `generation >= 0`) and
  journal (phase), index `(status, last move, id)` for stalled lookups (`SagaIndexNames`: `instancesMoveIdx`,
  `instancesStateCheck`, `journalPhaseCheck`). `sagaUpgradeSql` upgrades existing tables (`NOT VALID` +
  `VALIDATE`, `CREATE INDEX CONCURRENTLY IF NOT EXISTS`); its `journal` option is now required.

### Fixed

- Failure text never throws (null-prototype objects, broken `toString`, Proxy, cross-realm errors) and is valid
  for jsonb (lone surrogates → U+FFFD); a step output with a lone surrogate is a final step failure.
- A remote step failing after an attempt with an unknown outcome compensates the step itself.
- Input checks: `cancel(at)`, `start` id/input/`now`, `prune(before)`, `list({ updatedBefore })`, prune batch
  ≤ 10 000, duplicate step names outside the builder, NaN from `random()`, more non-JSON types rejected in step
  outputs, empty context patches.
- CLI: an empty `--id` and invalid table/schema/type names exit with code 2 before connecting; a dry run on an
  ineligible instance exits with code 1 and the reason.

### Migration

1. Run the statements of `sagaUpgradeSql({ instances, journal, outbox, … })` **one by one, outside a
   transaction**; a row with an invalid status or numbers fails `VALIDATE` (23514) — fix it and rerun. The
   drizzle schema (`defineSagaTables`) got two CHECKs and an index.
2. A local step with `timeoutMs` ≥ 13 000 and the default outbox (20 s) is now rejected by `register`: shorten
   the step or raise the outbox `deliveryTimeoutMs`. With your own `deps.transaction`, set `deps.lockTimeoutMs`.
3. A step that sets a `statement_timeout` larger than the remaining budget no longer gets it.
4. Exhaustive `switch` over `SagaStatus` must handle `blocked`.
5. `start` with `null` input and `retry` with an empty patch are now rejected.
6. Schedule `SagaStallWatch.runOnce` if you want `blocked` and `stalled`.

## 0.3.0 — 2026-11-17

### Changed

- **A local step's `tx` is closed together with the step.** A step abandoned by timeout (deaf to `signal`) could
  still write through `tx`, and with a custom `deps.transaction` without connection fencing the write landed in a
  pooled connection next to the retry's effect. Now any call after the step ended fails before the connection.
- `sagaUpgradeSql` derives `wake_at` only from the deadline the message carries.
- `stuckForMs` and `oldestActiveAgeMs` are never negative.
- Peer ranges: outbox `^0.6.0 || ^0.7.0`, pg-runtime `^0.7.1 || ^0.8.0`.

### Added

- CLI `saga-stuck retry --context-patch <json>` / `--context-patch-file <path>`.
- `SagaTablesOptions.indexNames` (`SagaIndexNames`) — custom index and constraint names.

### Migration

Step code that uses `tx` after the step ended (a promise without `await`, work after a timeout) now gets an
error; such a query never reached the step transaction before either.

## 0.2.1 — 2026-11-17

### Changed

- Peer `pg-runtime` is `^0.7.1` (was `^0.6.0`), so the package installs with npm next to siblings that require
  pg-runtime 0.7 without `--legacy-peer-deps`. No API change.

## 0.2.0 — 2026-11-17

Breaking changes relative to 0.1.0.

### Rollout from 0.1.0

1. Add the column first: `ALTER TABLE saga_instances ADD COLUMN wake_at timestamp with time zone;`.
2. Upgrade remote-step participants **before** the orchestrator (`parseSagaCommand` ≥ 0.2.0 understands the step
   key with the incarnation). Instances started by 0.1.0 keep receiving keys and ids in the 0.1.0 format.
3. Upgrade all orchestrator replicas; keep the outbox `deadAfterMs` longer than the rollout.
4. Use only admin/CLI ≥ 0.2.0, also during the rollout.
5. When no 0.1.0 replica is left, run `sagaUpgradeSql` statement by statement, each in its own transaction.

### Changed

- `deps.outbox` must be the store with `config`; `register` checks local steps against
  `config.deliveryTimeoutMs`; saga event types are ≤ 64 chars and not coalesced.
- `sagaTransactionRunner` sets `idle_in_transaction_session_timeout` (default 20 s).
- `SagaAdmin.retry` requires `commandEventType`, CLI `retry` requires `--command-type`.
- A local step without `timeoutMs` gets 12 s, and `timeoutMs` also bounds the step's SQL.
- Random incarnation per instance, part of message ids and step keys (`<sagaId>#<incarnation>:<phase>:<index>`).
- Outbox aggregates: participant commands go to `saga-remote:<step index>`, replies to `saga-reply`, timers and
  deferred commands to their own (`SAGA_AGGREGATE_TYPE`).
- `SagaNotFoundError` removed: a message for a missing instance is `stale` with a warning.
- A step output whose JSON is not an object, or that contains Map/Set/WeakMap/WeakSet/Promise/Error, is a final
  step failure.
- Types: input, output and context accept any object type; `SagaContextMerge` and `SagaUncertainMerge`.
- Default `lockTimeoutMs` 10 → 5 s.

### Added

- `cancel`, `stalledReport`, `retry`/`resolve` with `stalledForMs`, `contextPatch`, `sagaUpgradeSql`,
  `SAGA_AGGREGATE_TYPE`, journal entries `uncompensated-uncertain` and `saga-cancelled`,
  `SagaStats.longestIdleActiveMs` and `resolved`.

### Fixed

- Deterministic failures (swallowed SQL error `25P02`, unwritable commands, unstorable reply data, slow steps,
  definitions built outside the builder) no longer freeze an instance forever; a participant that is down no
  longer holds FIFO for the saga or other participants; the same id after `prune` works; transition time is
  taken after the row lock; a frozen replica network no longer holds the instance row longer than the delivery
  ceiling; failure text without query parameters; time parsing independent of global driver parsers.

## 0.1.0 — 2026-11-15

First version: saga definitions with a typed context, local and remote steps, retries and timeouts,
compensations, `stuck` and manual repair (API and CLI), definition versions, metrics hooks and snapshots.
