# durable 2.0 — raw migration notes

Exhaustive, unpolished list of what 2.0 (branch `perf/durable-next-major`) changes relative to 1.7.0
(`4c02bebe`), and how to move an existing deployment. Source for the eventual `migrating-to-2-0.mdx`.
Nothing here is released or versioned.

## 1. Breaking changes

### 1.1 `StateStore` interface (custom stores, wrappers, test doubles)

- **New, required: `beginTurn(runId, owner, leaseUntilMs, nowMs, opts?) → Promise<TurnStart | null>`.**
  Takes the run lease (same compare-and-set as `tryLockRun`), optionally flips `pending → running`
  for runs of the workflows listed in `opts.startWorkflows` (encoded with the new exported
  `turnStartKey(workflow, version)`), optionally reads the history (`opts.history`: checkpoints in seq
  order, `input` omitted on `completed` rows) and the history **frontier** (max seq over checkpoints
  AND signal waiters, `-1` when none). `opts.skipStatuses` / `opts.namespaces` filter which runs may
  be leased. Returns `null` (and writes nothing) when not leased.
  - Contract: everything returned must be read *after* the lease is taken, in one atomic step where
    possible (one statement on Postgres; one `BEGIN IMMEDIATE` transaction on SQLite).
  - `started: true` only when this call did the `pending → running` flip.
- **New, required: `settleTurn(runId, owner, expectedStatuses, patch, opts) → Promise<TurnSettle>`.**
  `updateRunIf` + lease release in one write: `opts.release: 'always'` (terminal outcome) or
  `'unlessWakeRequested'` (suspend; keeps the lease when `wake_requested_at` is set). Returns
  `{ applied, released, settledSeqs, woken? }`; `settledSeqs` = which of `opts.waitSeqs` are
  `completed`/`failed`, read after the release in the same step. A terminal settle drops the
  singleton admission markers from tags (like `updateRunIf`); `opts.slotFree: true` lets the store
  skip reading the tags first. Optional `opts.waiterProbe: { token, prefix }` asks the store to
  report whether a signal waiter exists on `token` / under `prefix` (`TurnSettle.waiters`): in the
  same statement on Postgres/SQLite, with one `SELECT` after the terminal `UPDATE` on MySQL. A store
  may leave it `undefined`, and the engine then looks the waiters up as in 1.x.
- **Removed: `tryLockRunAndGet`** (optional in 1.x). Replaced by `beginTurn`.
- `listCheckpointsForReplay` stays optional, but the engine only uses it on the rare path where a
  turn must re-read its history after clearing a wake request; the history normally comes from
  `beginTurn`.
- New exported types: `BeginTurnOptions`, `TurnStart`, `SettleTurnOptions`, `TurnSettle`,
  `TrackStepStart`; new exported helpers: `turnStartKey`, `migrateDurableTo2`,
  `DurableMigrationReport`, `DEFAULT_TRACK_STEP_START`.
- `CodecStateStore` forwards `beginTurn`/`settleTurn` (decoding the run and history, encoding the
  patch); it no longer exposes `tryLockRunAndGet`.
- `InMemoryStateStore.settleTurn` is deliberately *composed* from its own overridable
  `updateRunIf` + `releaseRunLock*` (not atomic), so test subclasses that hook those keep staging
  the same races; its `beginTurn` is atomic. A test double that overrode `tryLockRunAndGet` must
  override `beginTurn` instead.
- Conformance kit (`@adonis-agora/durable/testing` → `runStateStoreConformance`): new required cases
  for `beginTurn` (lease/start/skip/namespace/history/frontier) and `settleTurn` (release, foreign
  lease, wake-request keep, settled seqs, singleton markers). Third-party stores must pass them.
- Run-dispatch contract (`testing-kit/run-dispatch-contract`): the proxies now route `settleTurn`
  through their own `updateRunIf`/release hooks, and a refused wake is detected at its stamp.

### 1.2 Configuration / engine options

- **`trackStepStart` default changed: `true` → `{ afterMs: 1000 }`.** A local step's `running`
  checkpoint is written only if the body is still running after `afterMs` (insert-if-absent, so a
  late marker can never overwrite the settled row). `true` restores 1.x (marker before every step),
  `false` disables it. The `step.started` event still fires immediately in every mode.
  - Visible effect: in the dashboard / REST / CLI, a step faster than 1 s no longer shows a transient
    `running` row; steps slower than `afterMs` appear as `running` after `afterMs`.
  - Type of the option widened from `boolean` to `boolean | { afterMs: number }` (both in
    `WorkflowEngineDeps` and `config/durable.ts`). `afterMs: 0` is the same as `true`.

### 1.3 Behaviour

- **Namespaces are authoritative.** 1.x treated a run with an `undefined`/`''` namespace as
  "belongs to every namespace" (back-compat for un-migrated stores): a namespaced engine would run
  it (both in the lease filter and in `resumeLoadedRun`'s guard). 2.0 treats it as a `default` run:
  an engine with `namespace: 'x'` leaves it alone. The 2.0 migration backfills such rows to
  `'default'`.
- A run started in-process is flipped to `running` by the turn's lease (`beginTurn`), so `getRun`
  right after `engine.start()` may already read `running` (1.x: `pending` for a few more awaits).
  `start()`'s own return value is still `{ status: 'pending' }`.
- `createRun` no longer deletes search-attribute rows left behind by a deleted run with the same id
  (every delete path removes them; the migration removes historical orphans). A store that deletes
  runs by hand with raw SQL must delete `durable_run_attributes` rows too.
- A suspend's "settle-versus-delivery" re-check (1.x: a separate `COUNT` one macrotask after the
  release) is now read in the suspend's own write (`settleTurn.settledSeqs`).
- The terminal write releases the lease in the same statement, so the lease is free *before*
  `run.completed` is emitted / the parent is notified (1.x released in the turn's `finally`).
  Anything that relied on "the lease is still held while `run.completed` handlers run" must not.
- `execute()` now re-reads the run under the lease it takes on the non-reentered path (through
  `beginTurn`); a run another instance finished since it was read is reported, not run again. (Fix;
  1.x had the same window, narrower.)
- A refused wake is stamped durably (`wake_requested_at`) even while the refusing engine is
  draining. (Fix; 1.x skipped the stamp when draining, losing the wake to the reconcile timer.)
- A run whose terminal write left its lifecycle owed set unresolved (no fleet read yet) is always
  resolved by its live publish. (Fix for a race that faster turns exposed.)
- After a terminal settle, the parent-delivery take (`child:<id>`) and the `ctx.waitForRun` listing
  are skipped when the terminal write's waiter probe found none (every bundled store). A
  waiter registering after that write is covered as before: `signal` takes a waiter before it
  buffers, and `sweepRunWaits` re-checks `waitForRun` waiters.
- The live lifecycle publish is now tracked by `drain()` (1.x fired it and forgot it; it could write
  the run's tags after `drain` returned).
- `execute()` takes `allowFailed` from the resume that drives it: an explicit retry (`resume`) whose
  earlier read predates the run's failure still runs the run, instead of reporting `failed`.
- `lockRunPastLifecyclePublish` (the lease a turn takes past a lifecycle publish) retries when the
  publish let go between its refused take and its read. 1.x gave up and reported the turn as refused
  (an explicit `resume` right after a failure could come back `failed`). The race was pre-existing;
  2.0's extra lifecycle publishes for unresolved settles made it frequent enough to show up as a
  ~25% flake of the "runs the engine end-to-end durably" conformance case on Postgres with prepared
  statements (0 failures in 25 runs after the fix).
- An in-process pickup (`runOne`/run queue) whose `beginTurn` is refused because a lifecycle publish
  holds the settled run's lease (a retry landing right after the settle) waits for that publish, as a
  turn does, instead of dropping the pickup.
- The wake-reason scan (`durable_buffered_events` by `wake-request:<run>`) after a terminal settle is
  skipped when the terminal write saw no `wake_requested_at` and the turn served no reason. Reasons
  buffered by a wake that found the run already terminal (`gone`) are left to the buffered-event
  retention prune instead of the terminal turn.
- The history frontier: a primitive at a position past every checkpoint/waiter seq known to the turn
  reads nothing from the store. Requires that *only a primitive that claimed a position writes at
  it* — true for every engine path; a custom integration that writes checkpoints for arbitrary new
  seqs of a live run while a turn runs (unsupported in 1.x too) would be missed by that turn.

### 1.3b Push wakeups (new defaults, new infra)

- **Extra Postgres connection per process (default on).** On a Postgres store with no control plane,
  every long-running process (web, worker) opens one dedicated connection that holds `LISTEN
  durable_wake[_<schema>]`, outside the pool. Size `max_connections` and poolers for it. It does not
  work through PgBouncer in transaction or statement mode (`LISTEN` needs session mode or a direct
  connection); in that case set `wakeups: 'poll'` or point the store at a direct connection. One-off
  `ace` processes only publish (no listening connection).
- **New config option `wakeups: 'push' | 'poll'`** (default `'push'`). `'poll'` restores 1.x: no
  `LISTEN` connection, and other instances find cross-process starts on their next poll.
- **New engine options:** `wakeBus` (a `WakeBus`; the provider builds it) and `timerWakeHorizonMs`
  (default 5 min; `0` turns the in-process timer wakes off). New exported `WakeBus` interface,
  `createPgWakeBus`, `wakeChannel`, `LucidStateStore.createWakeBus()`, `DEFAULT_TIMER_WAKE_HORIZON_MS`.
- **Worker loop idle default.** `maxIdleIntervalMs` defaults to 30 s (was 5 s). It only applies
  when the engine can be woken (a run queue, a control plane, or now a wake bus). Without push the
  loop still ticks at `intervalMs`. Consequence: a run whose timer was armed by an instance that then
  crashed, or a start whose hint was lost, is found by the poll within 30 s at worst (was 5 s).
  Lower `worker.maxIdleIntervalMs` to trade idle queries for that worst case.
- **Behaviour:** a turn that suspends on a timer due within the horizon arms an in-process wake on
  the writing instance. With a run queue the wake is handed to the queue; otherwise the run is
  resumed in-process. Not armed when the engine has a custom `clock`. `drain()` disarms all.
- Rollback: 1.7 does not read `wakeups` (its config type rejects the key at compile time, so remove
  it), and drops the extra connection.

### 1.4 Database / dialects

- **Required columns.** 2.0's `beginTurn` names every 2.0 runs/checkpoints column without probing
  (`origin`, `awaiting_decision_task_id`, `wake_requested_at`, `tenant_id`, `tenant_kind`, `queue`,
  `parallel_group`, `last_heartbeat_at`, `heartbeat_progress`, `transport`). An install on
  `autoSchema: false` with an old migration must run the 2.0 migration (it runs the additive repair).
- **MySQL**: needs `JSON_OBJECT`/`JSON_ARRAYAGG` (MySQL ≥ 8.0 / 5.7.22, MariaDB ≥ 10.5) for
  `beginTurn`'s history read, and uses `LAST_INSERT_ID(expr)` to report the start. The checkpoint
  upsert uses `ON DUPLICATE KEY UPDATE col = VALUES(col)` (deprecated-but-supported on MySQL 8.x,
  native on MariaDB). Tested on MySQL 8.4.
- **SQLite**: needs `RETURNING` (SQLite ≥ 3.35; `better-sqlite3` bundles a newer one). Only the
  `better-sqlite3` driver takes the constant-SQL path; `sqlite3` and `libsql` keep the Knex builder
  (correct, slower) — untested in this branch.
- No table, column or index is added, dropped or retyped by 2.0. `DURABLE_SCHEMA_REVISION` is
  unchanged (9).

### 1.5 Wire protocol / Redis keys / transports

- **Unchanged.** BullMQ/queue/db transport messages, Redis key layout, worker protocol and handshake
  are byte-for-byte what 1.7 sends. New, additive: the Postgres `NOTIFY` channel
  `durable_wake[_<schema>]` (payload: a run id); 1.7 engines neither send nor listen to it, so a mixed
  cluster just loses the hint for 1.7-created starts (the poll picks them up). (Measured Redis commands per dispatched step are unchanged,
  ~94–100 including BullMQ's Lua-internal calls.)

### 1.6 Removed / deprecated options

- `tryLockRunAndGet` (store) — removed.
- Nothing else removed in this branch. (Candidates looked at and *not* removed because they buy no
  measured win: the 1.x column probes in `hotReads` are one cached read per process; the
  `undefined`-namespace compatibility is replaced as described in 1.3.)

## 1.7 The 1.x optimization branch, folded into 2.0

2.0 includes every gain of `perf/durable-max-optimization` (the non-breaking 1.x release line) that
2.0 did not already supersede, so 2.0 is a superset of what that 1.x release ships:

- Taken as is (cherry-picked):
  - The db transport's worker settles a task in one statement on Postgres, and skips re-stamping a
    claim younger than half a lease (`228cca4f`).
  - BullMQ reuses its merged worker-registry read for 250 ms across dispatches (`ba68be5d`).
  - A single dispatched `ctx.step` gets the lazy pickup heartbeat, so no Redis `PUBLISH` is sent at
    pickup for a sub-second step (`d39e2eb9`).
  - Step results settle in fewer statements on SQLite and MySQL (`89674f30`).
  - The store's hot statements are constant SQL on SQLite and MySQL too (`aa46e38e`). The hot path
    now reports its dialect, and 2.0's Postgres-only statements are guarded.
  - The benches run on every dialect (`a09a8901`).
- Ported onto 2.0's contract:
  - The batched pending-run claim on SQLite is one `UPDATE … RETURNING` (the claim part of
    `3b410712`).
- Ported, measured, and dropped:
  - The run-queue pickup leasing, starting and reading the run in one `beginTurn` instead of a read
    plus a lease (from `3f23abaa`). On the BullMQ dispatched bench (Postgres, 5 alternating rounds
    against its parent) it saved 0.2 SQL statements per step but raised the step-to-step p50 from
    324–350 to 352–383 ms and lowered throughput in most rounds, so 2.0 keeps its read-then-
    `beginTurn` pickup.
  - Dropping the per-column schema probe that A's hot path runs once per process on MySQL/SQLite
    (10 statements at boot): tried, but it breaks the pre-revision-schema compatibility tests, and
    the saving is one-off, so the probe stays.
- Superseded by 2.0, so not taken:
  - The one-UPDATE terminal settle (`5966f780`) and the terminal release (`cfcda2a5`): replaced by
    `settleTurn`.
  - The suspend-release-recheck (`aae8290f`): replaced by `settleTurn` with `waitSeqs`.
  - The in-process pickup lease-and-read (`966fe6e4`): replaced by `beginTurn`.
  - The fresh-local-step read skip (`a71f93e3`): replaced by the history frontier. The branch's
    `local-step-reads.spec.ts` is kept and passes on 2.0.
  - The run-create CTE with its attribute `DELETE` (`d9157cdc`): 2.0 drops the `DELETE`.
  - The Postgres checkpoint upsert (`9e399db7`): 2.0 already has one on every dialect.
  - The MySQL/SQLite one-statement terminal, suspend and lease-and-read of `3b410712`: 2.0's
    `beginTurn`/`settleTurn` per dialect.
  - The lifecycle-pending marker fix: 2.0 carries its own equivalent fix (the live publish resolves
    an unresolved marker and is tracked by `drain`).
  - The style commit `58658422` only touched superseded code.
- **The 1.x branch's optional store methods `suspendRunReleasingLease` and
  `settleRunReleasingLease` do not exist in 2.0.** A custom store that implemented them for that 1.x
  release implements the required `settleTurn` instead (same semantics plus the waiter probe).
  `tryLockRunAndGet` likewise becomes `beginTurn`.
- Behaviour the 1.x branch introduced, and that 2.0 now also has:
  - The lazy pickup heartbeat for a single dispatched step: a sub-second step no longer stamps
    `lastHeartbeatAt` at pickup or emits a pickup `step.heartbeat` event. It is kept at pickup when
    `remoteRedispatchMs` is under 10 s.
  - The db transport's fresh-claim re-stamp skip.
  - The 250 ms BullMQ registry memo.
  - Lucid's `db:query` events and the query reporter no longer see the hot statements on MySQL and
    SQLite unless `debug` is on, as was already the case on Postgres.

## 2. Data migration (1.x → 2.0)

`migrateDurableTo2(db, connectionName?, { schema?, dryRun?, batchSize? = 5000 })`, also shipped as
the `upgrade_durable_to_2` migration stub (copy it from
`node_modules/@adonis-agora/durable/dist/stubs/database/migrations/upgrade_durable_to_2.stub`, or
call the function from your own migration):

1. `createDurableTables(...)` — the additive schema repair (missing later-wave columns/indexes).
   Skipped with `dryRun`.
2. `UPDATE durable_workflow_runs SET namespace = 'default' WHERE namespace IS NULL OR namespace = ''`
   — in batches of `batchSize` ids.
3. `DELETE FROM durable_run_attributes WHERE run_id IN (<batch of run_ids with no run>)` — orphan
   attribute rows.
4. Returns `{ namespacesBackfilled, orphanAttributesDeleted, schemaRepaired }` (counts what it would
   do with `dryRun: true`).

Properties: idempotent (a second run reports zeros), additive, never touches run history
(checkpoints, waiters, buffered signals/events, schedules), safe to run while 1.x engines are live
(1.x already treats `''` as `default` and never reads orphan attribute rows). Covered by
`test/engine/stores/migrate-2.spec.ts` on SQLite, Postgres and MySQL.

### In-flight runs

- **Migrate in place; no drain needed.** The persisted run/history layout and its semantics are the
  same in 1.x and 2.0: a 2.0 engine replays a run 1.x suspended, and vice versa. `running`
  checkpoints written by 1.x's eager `trackStepStart` are overwritten by the step's outcome as
  before (they never short-circuit replay).
- Sticky continuations are per-process memory; restarting a process (any upgrade) drops them and
  the next turn replays, exactly as on any 1.x restart.

## 3. Rollout / cutover

**Mixed 1.x/2.0 clusters are supported during a rolling deploy**, because nothing persisted or on
the wire changed and both versions take the same run lease on the same columns:

1. On 1.7.x, run the `upgrade_durable_to_2` migration (or `migrateDurableTo2`). Optionally
   `dryRun: true` first to see the counts.
2. Roll the engines/workers to 2.0 in any order. A run may be advanced by a 1.x engine and then a
   2.0 engine; the lease makes them take turns, never run concurrently.
3. Custom `StateStore` implementations must implement `beginTurn`/`settleTurn` before their 2.0
   engines start (they are called on the first turn).
4. During the mixed window, 1.x engines still write eager `running` markers and run
   `undefined`-namespace runs anywhere (there are none after step 1).

If a mixed cluster is undesirable (e.g. a custom store whose 2.0 implementation changes data),
cutover is: stop 1.x engines (`drain`), run the migration, start 2.0 engines. In-flight runs resume
on 2.0 from where 1.x left them.

## 4. Rollback

- 2.0 → 1.7.x: redeploy 1.7.x engines. No data change needed: 2.0 writes nothing 1.7 cannot read
  (same columns, same values; `'default'` namespaces and removed orphans are valid 1.x data). The
  migration's `down()` is a no-op on purpose.
- Config: `trackStepStart: { afterMs }` is not a valid 1.x value — revert it to a boolean (or remove
  it) before rolling back.
- Custom stores: keep `tryLockRunAndGet` (or not; it was optional in 1.x).

## 5. Known risks

- `InMemoryStateStore.settleTurn` is non-atomic by design (see 1.1); tests that relied on the
  in-memory store to prove *atomic* end-of-turn behaviour must use a SQL store.
- The lease is released before `run.completed` is emitted (1.3). Lifecycle publish takes its own
  lifecycle lease and was adjusted; any custom code hooking `run.completed` and assuming the run is
  still leased would need the same care.
- Faster turns change interleavings: two engine tests asserting *exact* turn counts under simulated
  latency were relaxed (`fan-result-throughput`: ≤ 2 turns per wave instead of exactly 1); extra
  turns are conservative re-drives, never lost wakes.
- MySQL `affectedRows` counts *changed* rows: `beginTurn`/`settleTurn` rely on the lease/stamp values
  changing (they always do: new owner/until/updated_at), same assumption as 1.x's `updateRunIf`.
- The frontier optimisation assumes the "only a claimant writes a position" invariant (1.3).
- `libsql`/`sqlite3` drivers are not exercised by the suite in this branch.

## 6. Not done / follow-ups (measured candidates)

- MySQL: fold the terminal waiter-probe `SELECT` into the `UPDATE` round trip (needs a
  `multipleStatements` connection or a stored procedure).
- Insert the dispatched step's `pending` row in the suspend's write (one statement fewer per
  dispatched step; needs the dispatch deferred to quiescence).
- Group commit of checkpoint upserts across concurrent runs.
- BullMQ: ~95 Redis commands per dispatched step (mostly inside BullMQ's Lua scripts); a leaner
  step-result path (e.g. a stream consumer instead of a results queue) is a separate, wire-breaking
  project.
