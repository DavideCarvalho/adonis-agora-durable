# 1.x optimization results

Branch `perf/durable-max-optimization` against `origin/master` (4c02bebe, v1.7.0). No architecture
change, no public API break, no persisted-format change, no migration: see [Upgrade notes](#upgrade-notes).

## Setup

- Postgres 17.12, MySQL 8.4.13 (containers), SQLite 3.54.1 (`better-sqlite3` 13.2, a WAL file),
  Redis 7, Node 24.22. Each bench builds `dist/` (`tsc -p tsconfig.build.json`); the baseline is
  `origin/master` built the same way and run with the same script through `BENCH_ROOT`.
- The box is shared (8 cores, other projects' containers and another agent benching on CPUs 4–7). The
  bench processes and the bench containers are pinned to CPUs 0–3 (`taskset -c 0-3`,
  `docker update --cpuset-cpus 0-3`). Baseline and branch runs are **interleaved**, 5 rounds each
  (`/tmp/perfa-tools/matrix.sh`), and reported as **median [min–max]**. Wall-clock numbers still move a
  lot between rounds; statement counts are deterministic, and CPU time per workflow
  (`process.cpuUsage`) is far less noise-sensitive.
- Statements are counted on Knex's `query` event (every dialect emits it, the hot path too, BEGIN and
  COMMIT included), on the engine processes only unless noted; the benches' own polls run on a
  separate, uncounted connection.
- Latency: per workflow, created → completed (`updated_at`) under the bench's load (32 starters for
  the dispatched benches, all runs started at once for the scenarios: queueing included); per step,
  the time between consecutive steps' `enqueued_at` (the last one to the run's end). Event-loop delay
  is `monitorEventLoopDelay` p99 in the engine process (SQLite's synchronous driver blocks the loop by
  design: its p99 is high on both builds). Heap is the engine's peak `heapUsed`.

Benches (all in `bench/`, all take `BENCH_DB=postgres|mysql|sqlite`):

| Bench | What |
| --- | --- |
| `dispatched-steps.mjs 1 4` | 500 five-step workflows, every step a dispatched `ctx.step`, 1 engine + 4 BullMQ step workers (`BENCH_TRANSPORT=db`: 300 workflows on the db transport, 2 workers, no Redis) |
| `claim-pending.mjs 1` | a backlog of 1,000 pending five-`localStep` workflows drained by one `runPending` poller |
| `scenarios.mjs` | in-process dispatcher, 100 runs each: `signal` (wait on a signal), `sleep` (three 1 ms sleeps), `child` (two child runs in turn), `fan` (`ctx.all` over ten child runs); statements and CPU are per parent workflow, children included |

## End to end, per dialect (5 interleaved rounds, median [min–max])

### Postgres

| Bench | Metric | master | branch | Δ |
| --- | --- | --- | --- | --- |
| dispatched, BullMQ | wf/s | 84.9 [48.5–97.3] | 104.1 [73.8–108.9] | +23% |
| | steps/s | 424 [242–487] | 520 [369–545] | +23% |
| | SQL / step | 9.02 | 5.61 | −38% |
| | engine CPU / wf | 8.08 [7.55–9.46] ms | 6.28 [6.01–6.87] ms | −22% |
| | workflow p50 / p99 | 3922 / 4894 ms | 3371 / 4248 ms | −14% / −13% |
| | step p50 / p99 | 353 / 570 ms | 367 / 625 ms | within noise |
| | loop p99 | 16.2 ms | 18.1 ms | within noise |
| | heap peak | 147 MB | 128 MB | −13% |
| | Redis commands (server, whole bench) | 259.5k–268.1k | 220.9k–240.2k | −11% |
| | Redis PUBLISH (worker pickup beats) | 2,500 | 0 | −100% |
| dispatched, db transport | wf/s | 59.5 [36.4–70.3] | 77.7 [69.0–80.7] | +31% |
| | SQL / step (engine + workers) | 10.75 + 6.48 | 7.37 + 2.39 | −31% / −63% |
| | engine CPU / wf | 7.88 ms | 6.01 ms | −24% |
| | workflow p50 / p99 | 3936 / 4890 ms | 3472 / 3746 ms | −12% / −23% |
| claim-pending | wf/s | 216 [148–272] | 311 [218–320] | +44% |
| | SQL / wf | 24.9 | 16.4 | −34% |
| | CPU / wf | 2.62 ms | 1.58 ms | −40% |
| signal | wf/s · SQL/wf · CPU/wf | 58.8 · 26.0 · 6.61 ms | 97.9 · 18.1 · 3.96 ms | +67% · −30% · −40% |
| | workflow p50 / p99 | 1003 / 1489 ms | 602 / 923 ms | −40% / −38% |
| sleep | wf/s · SQL/wf · CPU/wf | 117 · 35.1 · 5.76 ms | 189 · 26.2 · 3.78 ms | +62% · −25% · −34% |
| | workflow p50 / p99 | 685 / 762 ms | 439 / 500 ms | −36% / −34% |
| child | wf/s · SQL/wf · CPU/wf | 82.5 · 75.8 · 9.45 ms | 92.7 · 56.0 · 6.89 ms | +12% · −26% · −27% |
| | heap peak | 76 MB | 57 MB | −25% |
| fan (10 children) | wf/s · SQL/wf · CPU/wf | 26.9 · 225.9 · 20.9 ms | 32.0 · 164.0 · 16.2 ms | +19% · −27% · −23% |
| | workflow p50 / p99 | 2219 / 3594 ms | 2157 / 3053 ms | −3% / −15% |

### MySQL

| Bench | Metric | master | branch | Δ |
| --- | --- | --- | --- | --- |
| dispatched, BullMQ | wf/s | 27.8 [20.5–33.2] | 41.0 [29.2–46.8] | +48% |
| | SQL / step | 12.01 | 9.11 | −24% |
| | engine CPU / wf | 13.73 ms | 9.84 ms | −28% |
| | workflow p50 / p99 | 13504 / 15141 ms | 9208 / 10777 ms | −32% / −29% |
| | step p50 / p99 | 1534 / 2238 ms | 1112 / 1840 ms | −28% / −18% |
| dispatched, db transport | wf/s | 24.4 [17.4–27.2] | 30.4 [23.3–33.6] | +25% |
| | SQL / step (engine + workers) | 13.61 + 6.48 | 10.66 + 5.43 | −22% / −16% |
| | engine CPU / wf | 12.82 ms | 9.38 ms | −27% |
| | step p50 / p99 | 1868 / 2570 ms | 1366 / 1902 ms | −27% / −26% |
| claim-pending | wf/s · SQL/wf · CPU/wf | 75.2 · 25.0 · 3.32 ms | 80.1 · 16.5 · 1.99 ms | +7% · −34% · −40% |
| signal | wf/s · SQL/wf · CPU/wf | 28.3 · 27.0 · 8.26 ms | 30.8 · 22.2 · 6.83 ms | +9% · −18% · −17% |
| sleep | wf/s · SQL/wf · CPU/wf | 48.3 · 35.1 · 7.14 ms | 59.3 · 31.3 · 6.24 ms | +23% · −11% · −13% |
| child | wf/s · SQL/wf · CPU/wf | 29.9 · 78.0 · 14.2 ms | 34.1 · 67.4 · 9.11 ms | +14% · −14% · −36% |
| fan (10 children) | wf/s · SQL/wf · CPU/wf | 10.8 · 229.6 · 29.1 ms | 9.4 · 188.6 · 23.3 ms | see note · −18% · −20% |

MySQL fan wall-clock: the matrix's median is lower on the branch (9.4 vs 10.8 wf/s, ranges 6.9–12.0 vs
7.8–11.6), but three more interleaved rounds gave the branch the edge (master 11.8 / 9.1 / 8.5, branch
11.4 / 9.8 / 10.4 wf/s): it is within noise. That run is bound by the MySQL server's latency under
the box's load; its statements and CPU are down.

### SQLite (`better-sqlite3`)

| Bench | Metric | master | branch | Δ |
| --- | --- | --- | --- | --- |
| dispatched, BullMQ | wf/s | 162 [153–197] | 247 [181–293] | +53% |
| | SQL / step | 13.00 | 5.81 | −55% |
| | engine CPU / wf | 7.00 ms | 4.31 ms | −38% |
| | workflow p50 / p99 | 2824 / 2974 ms | 1886 / 1943 ms | −33% / −35% |
| | step p50 / p99 | 410 / 817 ms | 254 / 579 ms | −38% / −29% |
| | loop p99 | 429 ms | 241 ms | −44% |
| | heap peak | 153 MB | 111 MB | −28% |
| dispatched, db transport ¹ | wf/s | 107 | 125 [101–158] | +17% |
| | SQL / step (engine + workers) | 14.79 + 6.38 | 8.98 + 5.38 | −39% / −16% |
| | engine CPU / wf | 7.66 ms | 5.43 ms | −29% |
| claim-pending | wf/s | 508 [482–540] | 1605 [1132–1839] | +216% |
| | SQL / wf · CPU / wf | 25.9 · 2.27 ms | 16.5 · 0.78 ms | −36% · −66% |
| signal | wf/s · SQL/wf · CPU/wf | 285 · 30.1 · 4.40 ms | 598 · 19.2 · 2.09 ms | +110% · −36% · −53% |
| sleep | wf/s · SQL/wf · CPU/wf | 318 · 35.1 · 3.60 ms | 498 · 27.6 · 2.17 ms | +57% · −21% · −40% |
| child | wf/s · SQL/wf · CPU/wf | 133 · 77.9 · 9.50 ms | 336 · 61.9 · 3.73 ms | +153% · −21% · −61% |
| | workflow p50 / p99 | 651 / 668 ms | 267 / 274 ms | −59% / −59% |
| fan (10 children) | wf/s · SQL/wf · CPU/wf | 53.9 · 228.7 · 20.1 ms | 114 · 175.2 · 10.4 ms | +112% · −23% · −48% |
| | heap peak | 112 MB | 48 MB | −58% |

¹ One master round only: the four others failed some runs on master (several processes on one SQLite
file) and the bench stopped; the branch passed all five.

## Per optimization

Each row measured against the commit before it (or master), same machine, same script.

| Commit | What | Measured |
| --- | --- | --- |
| `5966f780` perf(store-lucid): terminal settle is one UPDATE (Postgres) | BEGIN + SELECT tags FOR UPDATE + UPDATE + COMMIT → one guarded UPDATE for a run holding no singleton slot | −3 statements per run (from the statement log; measured together with the next one) |
| `a71f93e3` perf(engine): a fresh local step reads no checkpoint | the turn snapshot is complete for local-step positions | −1 statement per local step (claim-pending: −5 per workflow); with the previous one 24.9 → 17.0 SQL/wf |
| `d9157cdc` perf(store-lucid): create a run in one statement (Postgres) | insert + attribute-row clear as a data-modifying CTE | −1 statement per run |
| `9e399db7` perf(store-lucid): save a checkpoint as constant SQL (Postgres) | the last Knex-built per-step write | claim-pending poller CPU 2.07–2.12 → 1.20 ms/wf (with the three above) |
| `aae8290f` perf(engine): suspend + lease release + wait re-check in one statement | new optional `StateStore.suspendRunReleasingLease` | dispatched BullMQ (Postgres): 8.44 → 6.22 SQL/step, engine CPU 7.79 → 5.89 ms/wf |
| `3f23abaa` perf(engine): run-queue pickup leases and reads in one statement | `tryLockRunAndGet` + `claimedRuns` hand-off in `runEnqueued` | 6.22 → 5.81 SQL/step (−2 per run) |
| `d39e2eb9` perf(engine): a single dispatched step's pickup beat is lazy | as fan steps already were | worker Redis PUBLISH 2,510 → 0 per 2,500 steps (and one heartbeat less for every engine to handle) |
| `966fe6e4` perf(engine): in-process pickup leases and reads in one statement | `leaseAndResume` | −1 statement per run started (signal 20.05 → 19.05 SQL/wf) |
| `cfcda2a5` perf(engine): the terminal write lets go of the lease | new optional `StateStore.settleRunReleasingLease`; lifecycle publish fix | claim-pending 17 → 16 SQL/wf; signal 19.05 → 18.05; sleep 26.66 → 25.63 |
| `3b410712` perf(store-lucid): one-statement run writes on MySQL and SQLite | terminal settle/release, suspend (SQLite 1, MySQL 2), lease-and-read and claims via RETURNING on SQLite | claim-pending: MySQL 24.9 → 16.9, SQLite 25.8 → 17.0 SQL/wf (with the engine-side commits above) |
| `89674f30` perf(store-lucid): settle step results in fewer statements on SQLite and MySQL | joined read + write (MySQL), one UPDATE … RETURNING (SQLite) | dispatched BullMQ: MySQL 10.11 → 9.15, SQLite 7.80 → 5.80 SQL/step |
| `aa46e38e` perf(store-lucid): constant-SQL hot path on SQLite and MySQL | `LucidPgHotPath` for better-sqlite3 (prepared-statement cache) and mysql2 | SQLite dispatched: engine CPU 5.46–5.79 → 3.84–4.03 ms/wf, 183–196 → 292–297 wf/s, loop p99 325–329 → 166–187 ms; MySQL within noise |
| `ba68be5d` perf(bullmq): reuse the merged worker-registry read | 250 ms memo of the merged registry | engine profile: registry merge 2.5% → 0.2% (wall-clock within noise) |
| `228cca4f` perf(db-transport): one-statement settle (Postgres), no re-stamp of a fresh claim | worker side | worker SQL/step: Postgres 6.46 → 2.40, MySQL 6.48 → 5.43, SQLite 6.38 → 5.38 |
| `a09a8901` chore(bench) | benches on every dialect, latency/loop/heap metrics, uncounted polls | — |

## Per-dialect status of each win

| Win | Postgres | MySQL | SQLite |
| --- | --- | --- | --- |
| Terminal settle (+ lease release) in one UPDATE | yes | yes | yes |
| Fresh local step reads nothing | yes (engine) | yes | yes |
| Run create in one statement | yes (CTE) | **no**: no data-modifying CTE; insert + attribute clear stay 2 statements | **no**: same reason |
| Suspend + release + re-check | 1 statement | 2 (no RETURNING: UPDATE, then one read) | 1 (UPDATE … RETURNING with subqueries) |
| Lease-and-read (pickups) | 1 | **2**: no RETURNING (lock, then read) | 1 |
| Batched pending-run claim | 1 | unchanged: one transaction per batch (lock, lease, read back) | 1 (was 1 + 1 per run) |
| Step-result settle | 1 | 2 (was 3) | 1 per result (was 3) |
| Constant-SQL hot path | yes | yes (backquoted texts) | yes, with prepared statements kept per connection |
| db-transport worker settle | 1 statement | 4 (transaction kept: no DML in CTEs) | 4 (same) |
| Fresh-claim re-stamp skipped (db transport) | yes | yes | yes |

The lazy pickup beat is per transport, not per dialect: the BullMQ and queue transports carry the
task's `lazyPickupBeat` field to the worker; the **db transport does not** (its task rows have no
column for it, and adding one is a migration), so its workers still beat at pickup.

## What was looked at and left

- Run waiters and wake reasons at completion (`takeSignalWaiter`, the `waitForRun` waiter listing,
  `dropWakeReasons`): one statement each per run; folding them needs either a read of state the turn
  does not have or a race against a concurrent wake's two writes. Left as is.
- BullMQ's own Redis traffic per job (Lua scripts, events stream): outside this package; the only lever
  is fewer jobs per step, which is the architecture.
- `pg`'s per-result field parsing (`addFields`, ~2% of engine CPU): named prepared statements
  (`preparedStatements: true`) help; they stay opt-in because PgBouncer in transaction mode before 1.21
  does not support them.

## Upgrade notes

- **Rolling deploy**: safe. No persisted format changes (rows, tags, checkpoints, queue payloads), no
  migration, no new index. 1.7 and branch instances can share a database, Redis and queues: every new
  statement writes what the old statements wrote, lease and wake-request semantics are unchanged at the
  row level. The `lazyPickupBeat` task field is already known to 1.7 workers; an older worker ignores
  it and beats at pickup, as before.
- **New config knobs**: none.
- **New optional `StateStore` methods** (additive): `suspendRunReleasingLease` and
  `settleRunReleasingLease`. A custom store without them keeps working; the engine makes the separate
  calls, as before. `CodecStateStore` forwards both.
- **Lucid store, MySQL and SQLite**: the store's hot statements now go straight to the driver as
  constant SQL on `better-sqlite3` and `mysql2` connections too (Postgres already did). As on Postgres:
  a connection with Lucid's `debug: true`, and any transaction, keeps the query builder; listeners on
  the Knex client's `query` event still see every statement, but **Lucid's `db:query` events and the
  query reporter do not see the hot statements** unless `debug` is on (a query watcher on those events
  sees fewer durable-store queries than before on MySQL/SQLite). On SQLite each connection keeps up to
  256 prepared statements. Other SQLite drivers (`sqlite3`, `libsql`) keep the builder path; SQLite
  `UPDATE … RETURNING` was already required by the store (`insertIfAbsent`), so no minimum version
  moves.
- **Behaviour changes** (none affects durability or replay):
  - A single dispatched `ctx.step` without `timeoutMs` asks its worker for the lazy pickup heartbeat
    (sent after the step has run 1 s, none for a step that settles sooner), as `ctx.all` fan steps
    already did. Consequences: a sub-second step no longer stamps `lastHeartbeatAt` at pickup, and
    emits no pickup `step.heartbeat` event. Kept at pickup when `remoteRedispatchMs` is under 10 s.
  - A turn's terminal write and its suspend release the run lease in the same statement (before, right
    after). A terminal write that marked the run's lifecycle owed set unresolved is now always
    published (the pending marker used to wait for the lifecycle sweep when the fleet's subscriptions
    were read in between), and `drain()` now waits for that live publish's writes.
  - The suspend's re-check of the positions it waits on reads at the release, not a macrotask after
    it (equivalent: a settle committing after the read finds the lease free).
  - db transport: a worker runs a task whose claim is younger than half of `leaseMs` without first
    re-stamping the claim (the renewal timer keeps extending it); an older claim is checked as before.
  - BullMQ transport: the merged worker-registry read behind each dispatch's capability check is
    reused for up to 250 ms; an entry expiring in that window can stay listed that much longer.
