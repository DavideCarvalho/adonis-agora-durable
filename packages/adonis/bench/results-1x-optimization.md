# 1.x optimization results

Branch `perf/durable-max-optimization` against `origin/master` (4c02bebe, v1.7.0). No architecture
change, no public API break, no persisted-format change, no migration: see [Upgrade notes](#upgrade-notes).
The non-breaking parts of 2.0 were then backported on `perf/durable-1x-backport`, measured against both:
see [2.0 backport](#20-backport-perfdurable-1x-backport).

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
- **New config knobs** (all optional, defaults unchanged; from the 2.0 backport): `wakeups: 'push' |
  'poll'` (default `'poll'`), `trackStepStart: { afterMs }` (default still `true`), and
  `timerWakeHorizonMs` (default 5 min, `0` turns the in-process timer wakes off; also an engine dep).
  `durable:work --max-idle-interval` no longer has a flag default, so the loop picks 5 s, or 30 s
  with `wakeups: 'push'` (an explicit value still wins). User-facing docs: `docs/performance.mdx`
  and the pages it links.
- **New optional `StateStore` methods** (additive): `settleTurn` and `beginTurn` (on the 1.x
  optimization branch alone these were `suspendRunReleasingLease` and `settleRunReleasingLease`, which
  the backport folds into `settleTurn`; neither was released). A custom store without them keeps
  working; the engine makes the separate calls, as before. `CodecStateStore` forwards both.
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

## 2.0 backport (`perf/durable-1x-backport`)

The non-breaking parts of 2.0 (`perf/durable-next-major`), on top of the 1.x optimization branch
(`58658422`). Nothing here requires a migration, a new store method or a config change, and no default
changes: see [What was backported](#what-was-backported), [What stayed 2.0-only](#what-stayed-20-only)
and [Observable behaviour changes](#observable-behaviour-changes-of-the-backport).

### Method

- Four builds, each built with `tsc -p tsconfig.build.json` and run by the same bench script through
  `BENCH_ROOT`: **master** (`origin/master` 4c02bebe, v1.7.0), **1.x opt** (`58658422`), **backport
  w/o step 5** (`908953d8`: bug fixes, timer wakes, push opt-in, `trackStepStart { afterMs }`) and
  **backport** (head: plus the optional `beginTurn` / `settleTurn`). Step 5 is therefore measured on
  its own, as the difference between the last two columns.
- `bench/compare3.mjs` runs the builds **interleaved** (rotating the order every round), **5 rounds**,
  bench processes pinned with `taskset -c 0-3` and the Postgres / MySQL / Redis containers with
  `docker update --cpuset-cpus 0-3`. Cells are the **median** with the (min–max) range in small type.
  The box is shared (another agent benches on CPUs 4–7), so **CPU time per workflow**
  (`process.cpuUsage` of the engine process) is the main metric; wall-clock moves more between rounds.
- `bench/primitives.mjs` (in-process dispatcher, no broker): `start` = an empty workflow, `local` = 10
  sequential `ctx.localStep`s, `parallel` = 10 in `Promise.all`, `sleep` = 3 × `ctx.sleep(1 ms)` (the
  timer poll pumped every 2 ms), `signal` = 3 × `waitForSignal`, `child` = 3 × `ctx.child`.
  Throughput: 200 runs, 16 concurrent starters. Serial: 60 runs, one at a time (`BENCH_MODE=serial`).
- `bench/dispatched-steps.mjs 1 4`: 300 five-step workflows, every step a dispatched `ctx.step`, one
  engine and 4 BullMQ step workers (the bench Redis is its own container).
- `bench/wakeups.mjs`: a real worker loop (`runWorkerLoop`, the embedded worker's 1 s tick) on a real
  database, one process with a producer engine and a worker engine. `sleep`: wake latency of a
  `ctx.sleep(50 ms)` (completion − due time). `pickup`: a run started every 150 ms by the producer,
  latency start → completed on the worker. `idle`: the worker loop idling 20 s, SQL statements and CPU
  per minute. `BENCH_PUSH=1` gives both engines the store's push channel when the build has one (1.x:
  the opt-in `wakeups: 'push'`, Postgres only), so on master and 1.x opt those rows are the poll.

### Results (5 interleaved rounds, median (min–max), CPUs 0–3)

Columns are always master → 1.x opt → backport w/o step 5 → backport. Δ is backport against 1.x opt.

#### In-process primitives, throughput (200 runs, 16 starters)

| Case | CPU ms/wf: master → 1.x opt → backport w/o step 5 → backport | Δ vs 1.x opt | wf/s (same order) | SQL/wf (same order) | wf p50 ms (same order) |
| --- | --- | --- | --- | --- | --- |
| pg start | 2.44 <sub>(2.10–2.47)</sub> → 1.40 <sub>(1.30–1.55)</sub> → 1.52 <sub>(1.36–1.79)</sub> → 1.00 <sub>(0.91–1.07)</sub> | −29% | 504 → 708 → 672 → 820 | 13.9 → 7.93 → 7.92 → 3.00 | 99.7 → 92.0 → 91.4 → 52.1 |
| pg local | 6.24 <sub>(6.12–6.43)</sub> → 3.43 <sub>(3.25–4.14)</sub> → 3.90 <sub>(3.52–4.02)</sub> → 3.06 <sub>(2.82–3.59)</sub> | −11% | 140 → 180 → 173 → 170 | 44.0 → 28.0 → 27.9 → 23.0 | 1063 → 882 → 912 → 950 |
| pg parallel | 6.45 <sub>(6.00–6.73)</sub> → 4.10 <sub>(3.67–4.46)</sub> → 4.00 <sub>(3.56–4.18)</sub> → 3.19 <sub>(2.80–3.39)</sub> | −22% | 135 → 150 → 150 → 166 | 43.9 → 27.9 → 27.9 → 23.0 | 546 → 645 → 656 → 438 |
| pg sleep | 4.86 <sub>(4.32–4.92)</sub> → 3.80 <sub>(3.49–4.14)</sub> → 3.44 <sub>(3.34–3.81)</sub> → 2.94 <sub>(2.48–3.48)</sub> | −23% | 181 → 205 → 250 → 252 | 35.0 → 26.1 → 23.7 → 12.6 | 805 → 788 → 608 → 531 |
| pg signal | 4.81 <sub>(4.28–5.08)</sub> → 3.87 <sub>(3.26–4.09)</sub> → 3.82 <sub>(3.60–4.14)</sub> → 3.16 <sub>(2.97–3.34)</sub> | −18% | 214 → 246 → 242 → 250 | 35.0 → 29.0 → 29.0 → 22.3 | 127 → 108 → 109 → 81.3 |
| pg child | 12.2 <sub>(10.8–13.2)</sub> → 9.43 <sub>(8.85–9.82)</sub> → 9.54 <sub>(9.33–10.2)</sub> → 8.25 <sub>(7.59–8.97)</sub> | −13% | 71.1 → 97.2 → 97.8 → 105 | 97.9 → 71.0 → 71.0 → 48.0 | 2365 → 1843 → 1851 → 1656 |
| mysql start | 3.13 <sub>(2.78–3.29)</sub> → 2.55 <sub>(2.30–2.81)</sub> → 2.52 <sub>(2.33–2.71)</sub> → 1.90 <sub>(1.82–2.02)</sub> | −25% | 217 → 249 → 259 → 340 | 13.9 → 9.98 → 9.98 → 7.00 | 235 → 210 → 206 → 151 |
| mysql local | 7.81 <sub>(7.15–8.51)</sub> → 5.31 <sub>(4.92–5.56)</sub> → 5.01 <sub>(4.80–5.63)</sub> → 4.54 <sub>(4.21–4.97)</sub> | −15% | 48.5 → 51.7 → 52.7 → 53.8 | 44.0 → 30.0 → 30.0 → 27.0 | 3151 → 2774 → 2712 → 2709 |
| mysql parallel | 7.25 <sub>(7.12–8.38)</sub> → 5.14 <sub>(4.79–7.03)</sub> → 5.45 <sub>(5.19–5.60)</sub> → 4.71 <sub>(4.50–4.89)</sub> | −8% | 45.5 → 49.1 → 49.1 → 54.0 | 44.0 → 30.0 → 30.0 → 27.0 | 1573 → 1377 → 1434 → 1286 |
| mysql sleep | 6.71 <sub>(6.30–7.09)</sub> → 5.13 <sub>(4.93–5.41)</sub> → 5.44 <sub>(5.18–5.97)</sub> → 4.87 <sub>(4.59–5.24)</sub> | −5% | 61.2 → 79.5 → 86.9 → 93.6 | 35.1 → 31.1 → 32.0 → 26.0 | 2591 → 1946 → 1606 → 1457 |
| mysql signal | 6.11 <sub>(5.96–6.28)</sub> → 4.97 <sub>(4.80–5.26)</sub> → 5.02 <sub>(4.45–5.11)</sub> → 4.14 <sub>(3.62–4.49)</sub> | −17% | 79.7 → 86.6 → 84.3 → 92.1 | 35.0 → 31.0 → 31.0 → 25.0 | 338 → 323 → 326 → 276 |
| mysql child | 15.8 <sub>(13.8–16.2)</sub> → 12.6 <sub>(11.7–13.6)</sub> → 12.8 <sub>(11.0–14.8)</sub> → 11.7 <sub>(11.1–12.9)</sub> | −7% | 30.6 → 34.8 → 34.6 → 40.8 | 101 → 85.0 → 85.0 → 73.0 | 5583 → 4913 → 4959 → 4204 |
| sqlite start | 1.89 <sub>(1.72–2.18)</sub> → 1.04 <sub>(1.02–1.07)</sub> → 1.04 <sub>(1.02–1.09)</sub> → 0.79 <sub>(0.75–0.87)</sub> | −24% | 603 → 977 → 913 → 1004 | 13.8 → 8.91 → 8.91 → 7.00 | 89.3 → 48.1 → 48.2 → 45.5 |
| sqlite local | 5.62 <sub>(5.20–6.25)</sub> → 2.31 <sub>(2.24–2.46)</sub> → 2.29 <sub>(2.21–2.46)</sub> → 2.05 <sub>(1.91–2.20)</sub> | −11% | 153 → 299 → 294 → 306 | 43.8 → 28.9 → 28.9 → 27.0 | 1008 → 448 → 476 → 450 |
| sqlite parallel | 5.79 <sub>(5.33–6.04)</sub> → 2.37 <sub>(2.25–2.57)</sub> → 2.35 <sub>(2.24–2.54)</sub> → 2.05 <sub>(1.68–2.18)</sub> | −14% | 151 → 276 → 293 → 313 | 43.8 → 28.9 → 28.9 → 27.0 | 480 → 203 → 196 → 217 |
| sqlite sleep | 3.79 <sub>(3.42–4.29)</sub> → 2.61 <sub>(2.32–2.69)</sub> → 2.55 <sub>(2.45–2.62)</sub> → 2.47 <sub>(2.26–2.60)</sub> | −5% | 252 → 305 → 358 → 336 | 34.9 → 26.9 → 26.0 → 23.0 | 621 → 495 → 434 → 483 |
| sqlite signal | 3.50 <sub>(3.13–3.67)</sub> → 2.13 <sub>(1.96–2.23)</sub> → 1.99 <sub>(1.88–2.16)</sub> → 1.75 <sub>(1.62–1.76)</sub> | −18% | 293 → 456 → 455 → 499 | 34.8 → 29.9 → 29.9 → 25.0 | 84.7 → 54.7 → 53.5 → 52.0 |
| sqlite child | 12.5 <sub>(12.4–13.3)</sub> → 7.99 <sub>(7.86–8.45)</sub> → 7.92 <sub>(7.86–8.38)</sub> → 7.46 <sub>(7.34–8.12)</sub> | −7% | 75.8 → 109 → 107 → 115 | 101 → 74.9 → 74.9 → 70.0 | 2258 → 1582 → 1601 → 1499 |

#### In-process primitives, serial (60 runs, one at a time)

| Case | CPU ms/wf: master → 1.x opt → backport w/o step 5 → backport | Δ vs 1.x opt | wf/s (same order) | SQL/wf (same order) | wf p50 ms (same order) |
| --- | --- | --- | --- | --- | --- |
| pg start | 5.03 <sub>(4.56–5.87)</sub> → 3.73 <sub>(3.23–5.25)</sub> → 3.56 <sub>(2.88–4.29)</sub> → 2.38 <sub>(1.83–2.51)</sub> | −36% | 81.7 → 105 → 123 → 142 | 16.0 → 10.0 → 10.0 → 5.00 | 10.0 → 7.70 → 6.79 → 5.96 |
| pg local | 12.7 <sub>(12.2–13.5)</sub> → 8.28 <sub>(7.89–8.83)</sub> → 8.17 <sub>(6.79–8.42)</sub> → 6.95 <sub>(6.16–7.55)</sub> | −16% | 19.8 → 23.2 → 26.1 → 24.9 | 46.0 → 30.0 → 30.0 → 25.0 | 46.2 → 38.3 → 35.4 → 36.5 |
| pg parallel | 10.5 <sub>(9.71–10.8)</sub> → 5.80 <sub>(5.60–6.59)</sub> → 5.90 <sub>(5.56–6.46)</sub> → 5.33 <sub>(5.25–5.53)</sub> | −8% | 48.0 → 59.5 → 64.5 → 62.5 | 46.0 → 30.0 → 30.0 → 25.0 | 18.6 → 14.5 → 13.6 → 14.3 |
| pg sleep | 8.16 <sub>(7.40–8.69)</sub> → 6.23 <sub>(5.64–7.12)</sub> → 6.87 <sub>(5.99–7.40)</sub> → 5.54 <sub>(5.15–6.20)</sub> | −11% | 69.5 → 77.4 → 83.9 → 87.7 | 38.9 → 29.9 → 31.6 → 20.2 | 61.8 → 48.6 → 34.1 → 34.9 |
| pg signal | 8.57 <sub>(7.50–9.72)</sub> → 7.34 <sub>(6.01–8.01)</sub> → 7.50 <sub>(6.59–8.22)</sub> → 6.82 <sub>(6.34–7.11)</sub> | −7% | 47.9 → 49.0 → 48.3 → 49.4 | 37.0 → 31.1 → 31.0 → 25.1 | 18.9 → 18.3 → 18.2 → 18.6 |
| pg child | 14.8 <sub>(14.4–15.9)</sub> → 12.6 <sub>(11.7–12.9)</sub> → 12.4 <sub>(11.7–13.5)</sub> → 11.2 <sub>(10.9–12.2)</sub> | −11% | 55.5 → 61.7 → 59.2 → 66.1 | 100.0 → 73.0 → 73.0 → 50.0 | 79.6 → 70.5 → 68.6 → 71.4 |
| mysql start | 6.24 <sub>(5.98–7.43)</sub> → 4.80 <sub>(4.00–5.14)</sub> → 5.07 <sub>(4.36–5.31)</sub> → 3.67 <sub>(3.42–3.91)</sub> | −24% | 43.8 → 51.2 → 50.4 → 64.9 | 16.0 → 12.0 → 12.0 → 9.00 | 20.8 → 17.6 → 18.1 → 14.3 |
| mysql local | 14.8 <sub>(14.2–18.5)</sub> → 9.61 <sub>(9.46–10.6)</sub> → 10.4 <sub>(9.98–10.7)</sub> → 9.19 <sub>(8.74–10.4)</sub> | −4% | 9.90 → 10.4 → 10.4 → 10.6 | 46.0 → 32.0 → 32.0 → 29.0 | 99.7 → 92.9 → 93.4 → 90.7 |
| mysql parallel | 11.3 <sub>(11.1–12.5)</sub> → 7.89 <sub>(7.61–8.55)</sub> → 7.79 <sub>(6.72–9.03)</sub> → 7.08 <sub>(6.83–7.76)</sub> | −10% | 24.9 → 27.6 → 28.0 → 31.2 | 46.0 → 32.0 → 32.0 → 29.0 | 36.8 → 33.0 → 31.9 → 29.5 |
| mysql sleep | 10.2 <sub>(10.0–10.3)</sub> → 8.68 <sub>(7.63–9.53)</sub> → 10.1 <sub>(9.68–11.9)</sub> → 9.32 <sub>(8.25–9.50)</sub> | +7% | 29.2 → 32.2 → 28.8 → 35.3 | 39.3 → 35.8 → 41.6 → 35.9 | 129 → 102 → 87.7 → 80.8 |
| mysql signal | 10.7 <sub>(10.2–12.0)</sub> → 8.22 <sub>(8.07–10.8)</sub> → 8.54 <sub>(8.25–9.27)</sub> → 8.32 <sub>(7.03–11.3)</sub> | +1% | 20.0 → 22.4 → 22.8 → 21.2 | 37.0 → 33.0 → 33.0 → 29.5 | 47.4 → 42.1 → 42.4 → 46.2 |
| mysql child | 20.5 <sub>(18.7–22.0)</sub> → 17.2 <sub>(16.5–18.9)</sub> → 18.1 <sub>(15.2–19.5)</sub> → 14.8 <sub>(14.7–17.7)</sub> | −14% | 21.5 → 23.1 → 22.5 → 28.3 | 103 → 87.0 → 87.0 → 75.0 | 229 → 212 → 220 → 182 |
| sqlite start | 2.72 <sub>(2.63–2.95)</sub> → 1.43 <sub>(1.27–1.55)</sub> → 1.56 <sub>(1.15–1.74)</sub> → 1.27 <sub>(1.12–1.43)</sub> | −11% | 394 → 804 → 682 → 899 | 15.9 → 11.0 → 11.0 → 9.00 | 1.61 → 0.79 → 0.90 → 0.80 |
| sqlite local | 6.89 <sub>(6.25–7.49)</sub> → 2.64 <sub>(2.28–2.89)</sub> → 2.41 <sub>(2.35–2.45)</sub> → 2.40 <sub>(2.19–2.62)</sub> | −9% | 152 → 282 → 340 → 302 | 46.0 → 31.0 → 31.0 → 29.0 | 4.79 → 1.61 → 1.51 → 1.72 |
| sqlite parallel | 6.89 <sub>(6.45–7.24)</sub> → 2.55 <sub>(2.45–2.72)</sub> → 2.71 <sub>(2.23–2.79)</sub> → 2.56 <sub>(2.15–2.86)</sub> | +0% | 139 → 308 → 296 → 302 | 46.0 → 31.0 → 31.0 → 29.0 | 4.94 → 1.67 → 1.45 → 1.64 |
| sqlite sleep | 5.01 <sub>(4.49–5.91)</sub> → 2.83 <sub>(2.77–2.91)</sub> → 2.68 <sub>(2.54–2.85)</sub> → 2.86 <sub>(2.46–2.97)</sub> | +1% | 212 → 330 → 346 → 294 | 36.8 → 28.9 → 27.9 → 25.1 | 203 → 134 → 127 → 163 |
| sqlite signal | 4.81 <sub>(4.62–5.33)</sub> → 2.95 <sub>(2.82–3.11)</sub> → 2.94 <sub>(2.56–3.54)</sub> → 2.71 <sub>(2.56–2.92)</sub> | −8% | 230 → 309 → 321 → 296 | 37.0 → 32.0 → 32.0 → 27.0 | 3.10 → 1.84 → 1.83 → 1.74 |
| sqlite child | 12.9 <sub>(11.2–13.2)</sub> → 8.35 <sub>(7.20–9.00)</sub> → 8.63 <sub>(8.30–8.72)</sub> → 8.08 <sub>(7.65–8.75)</sub> | −3% | 72.9 → 111 → 106 → 114 | 103 → 77.0 → 77.0 → 72.0 | 58.4 → 40.9 → 40.7 → 39.7 |

#### Dispatched (BullMQ, 300 five-step workflows, 1 engine + 4 workers)

| Dialect | engine CPU ms/wf: master → 1.x opt → w/o step 5 → backport | Δ vs 1.x opt | wf/s | SQL/step | wf p50 / p99 ms | step p50 ms |
| --- | --- | --- | --- | --- | --- | --- |
| pg | 8.54 <sub>(8.26–10.7)</sub> → 6.86 <sub>(6.52–7.43)</sub> → 6.76 <sub>(6.29–7.00)</sub> → 6.37 <sub>(5.95–6.72)</sub> | −7% | 98.5 → 116 → 121 → 118 | 9.03 → 5.61 → 5.61 → 4.61 | 2479/2788 → 2189/2407 → 2073/2310 → 2225/2326 | 293 → 294 → 273 → 376 |
| mysql | 14.3 <sub>(12.9–14.9)</sub> → 11.5 <sub>(11.0–12.1)</sub> → 11.3 <sub>(10.6–11.7)</sub> → 10.7 <sub>(9.84–11.6)</sub> | −7% | 34.0 → 38.0 → 39.3 → 45.2 | 12.0 → 9.18 → 9.18 → 8.58 | 7451/7981 → 6776/7448 → 6499/7104 → 5726/6184 | 1088 → 899 → 943 → 924 |
| sqlite | 8.42 <sub>(7.67–9.15)</sub> → 4.87 <sub>(4.72–5.38)</sub> → 4.72 <sub>(4.65–6.15)</sub> → 4.89 <sub>(4.75–5.46)</sub> | +0% | 118 → 165 → 179 → 157 | 13.0 → 5.81 → 5.81 → 5.41 | 2345/2426 → 1622/1726 → 1559/1605 → 1780/1827 | 360 → 255 → 233 → 280 |

The 1.x `dispatched-steps.mjs` does not count Redis commands. The backport does not touch the BullMQ path; the 1.x opt section above has the Redis numbers.

#### Wake latency and idle cost (real worker loop, 1 s tick)

| Case | master | 1.x opt | backport w/o step 5 | backport |
| --- | --- | --- | --- | --- |
| pg sleep: latency p50 / p99 ms | 967 / 977 | 962 / 992 | 13.4 / 30.1 | 13.1 / 34.4 |
| pg pickup: latency p50 / p99 ms | 869 / 894 | 862 / 877 | 863 / 882 | 863 / 879 |
| pg idle: SQL/min · CPU ms/min | 318 · 314 | 318 · 313 | 318 · 318 | 318 · 296 |
| mysql sleep: latency p50 / p99 ms | 972 / 991 | 966 / 977 | 23.7 / 55.0 | 21.2 / 43.5 |
| mysql pickup: latency p50 / p99 ms | 877 / 895 | 871 / 918 | 870 / 885 | 871 / 898 |
| mysql idle: SQL/min · CPU ms/min | 438 · 341 | 438 · 321 | 438 · 336 | 438 · 336 |
| sqlite sleep: latency p50 / p99 ms | 953 / 972 | 953 / 955 | 2.90 / 14.9 | 3.70 / 13.2 |
| sqlite pickup: latency p50 / p99 ms | 853 / 854 | 852 / 853 | 852 / 853 | 852 / 854 |
| sqlite idle: SQL/min · CPU ms/min | 318 · 211 | 318 · 230 | 318 · 233 | 318 · 221 |
| pg pickup (BENCH_PUSH=1): latency p50 / p99 ms | 864 / 872 | 861 / 868 | 10.9 / 20.0 | 10.9 / 21.1 |
| pg idle (BENCH_PUSH=1): SQL/min · CPU ms/min | 318 · 333 | 318 · 315 | 93.0 · 98.1 | 93.0 · 95.5 |

Only the push rows (BENCH_PUSH=1) use the bus, and only on the backport builds. On master and 1.x opt the same rows are the poll. Without push, cross-process pickup latency is the poll's (about 860 ms) on every build, as intended: push is opt-in.

### Step 5 measured on its own

Step 5 against the build before it (`908953d8`), CPU ms per workflow, from the tables above:

| Bench | Postgres | MySQL | SQLite |
| --- | --- | --- | --- |
| throughput (6 scenarios) | −14% to −34% | −9% to −25% | −3% to −24% |
| serial (6 scenarios) | −9% to −33% | −3% to −28% | −19% to +7% (sleep, within the ranges) |
| dispatched, BullMQ | −6% (−11% in a second run, 6.93 → 6.17) | −5% | +4% (within the ranges; a tie in another run, 5.03 vs 5.02) |
| statements per workflow (`start`) | 7.9 → 3.0 | 10.0 → 7.0 | 8.9 → 7.0 |

Two things were changed after measuring step 5, before the final run above:

- **SQLite `beginTurn` as one `BEGIN IMMEDIATE` transaction lost.** It was 2.0's shape (lock, start,
  history and waiter frontier in one transaction). Against a build without `beginTurn` (the engine's
  separate calls) it lost on CPU in most SQLite benches (dispatched 5.34 vs 5.15 ms/wf, serial signal
  3.07 vs 2.71, throughput signal 2.06 vs 1.89, sleep 2.45 vs 2.33, child 7.62 vs 7.20). It won only
  throughput `start` (0.66 vs 0.74). In process, the transaction's
  `BEGIN` / `COMMIT` and the read of the previous status cost more than the calls it saves. SQLite now
  makes separate statements under the lease (the lease-and-read, a start only for a `pending` run,
  the history only when asked), which ties or beats the build without `beginTurn` (dispatched 5.02 vs
  5.14, serial signal 2.71 vs 2.78, throughput signal 1.75 vs 1.96). Postgres keeps one statement and
  MySQL keeps two.
- **A turn resuming a run it has a sticky continuation for asks for neither a start nor its history.**
  Such a run is not `pending`. The Lucid store then takes the lease as `tryLockRunAndGet` does, on
  every dialect, instead of running the start-aware statement. On Postgres dispatched this took engine
  CPU from 6.90 to 6.30 ms/wf against `908953d8` (7 rounds).

**Step-gap p50 on Postgres dispatched** rises with step 5 in every run: 273 → 376, 315 → 371 and
325 → 366 ms. Workflow latency does not rise with it (p99 2310 → 2326, 2512 → 2372, 2587 → 2399 ms),
and throughput and CPU improve. The rise follows `beginTurn`. A build with `settleTurn` alone keeps the
gap (335 ms) but loses the CPU (6.49 vs 6.17 ms/wf). The gap measures time between consecutive steps'
`enqueued_at` (the last one to the run's end), so it moves when time shifts between a run's steps. The
exact cause is not pinned down. It is kept: the workflow-level numbers are the user-visible ones, and
none of them lose.

### Timer wakes, on vs off (same build)

The backport head run with `timerWakeHorizonMs: 0` (off) and with the default (on), interleaved, 5
rounds, the `sleep` scenario of `primitives.mjs`:

| Dialect, mode | CPU ms/wf off → on | SQL/wf off → on | wf p50 ms off → on | wf/s off → on |
| --- | --- | --- | --- | --- |
| pg serial | 4.58 <sub>(4.48–6.02)</sub> → 5.84 <sub>(4.83–6.39)</sub> | 23.5 → 20.0 | 43.3 → 33.6 | 118 → 96 |
| pg throughput | 3.39 <sub>(3.17–3.68)</sub> → 2.87 <sub>(2.51–2.98)</sub> | 20.1 → 12.7 | 664.5 → 536.9 | 231 → 251 |
| mysql serial | 7.50 <sub>(6.69–8.99)</sub> → 8.53 <sub>(6.96–9.67)</sub> | 31.3 → 35.7 | 98.8 → 76.1 | 38 → 39 |
| mysql throughput | 4.87 <sub>(4.58–5.01)</sub> → 5.20 <sub>(4.41–5.62)</sub> | 27.1 → 26.0 | 1799.8 → 1500.9 | 84 → 91 |
| sqlite serial | 2.97 <sub>(2.48–3.10)</sub> → 2.59 <sub>(2.54–2.76)</sub> | 26.1 → 25.1 | 152.2 → 139.0 | 307 → 327 |
| sqlite throughput | 2.45 <sub>(2.43–2.58)</sub> → 2.44 <sub>(2.29–2.86)</sub> | 24.0 → 23.0 | 460.5 → 499.6 | 337 → 312 |

In this bench the timer poll is pumped every 2 ms, far more often than any real worker (1 s tick,
backing off when idle). The in-process timer and the poll then race for the same wake: the loser's
lease attempt is refused and stamps a wake request. That is the extra SQL and CPU of the serial
Postgres and MySQL rows. Elsewhere the timer saves statements (Postgres throughput 20.1 → 12.7 per
workflow). Latency improves in 5 of 6 rows. With the real worker loop (`wakeups.mjs`, above) a sleep's
wake goes from ~960 ms to 3–21 ms on every dialect, and idle SQL and CPU per minute stay identical.
The CPU signal is inside the ranges and changes direction by dialect and mode, while the latency win
is large and consistent, so timer wakes are kept. `timerWakeHorizonMs: 0` turns them off.

### Dropped or reworked after measuring

- SQLite's one-transaction `beginTurn`: replaced by separate statements (above). Nothing else measured
  as a loss on CPU per workflow outside the ranges. The bug fixes are correctness fixes and would stay
  regardless. The push wake bus and `trackStepStart { afterMs }` are opt-in, and default behaviour is
  unchanged: idle SQL per minute is identical on all four builds (318 on Postgres and SQLite, 438 on
  MySQL).

### What was backported

| Commit | What | Default behaviour |
| --- | --- | --- |
| `5e36f2b9` fix(engine): lease races around a turn's start | A refused wake is stamped durably even while draining, and `drain()` waits for the write. `lockRunPastLifecyclePublish` retries once the lifecycle publish's lease is free. `execute()` takes `allowFailed` from the resume driving it (an explicit retry no longer refused there). In-process pickup (`runEnqueued`) waits for a lifecycle publish instead of dropping the run. The live lifecycle publish is tracked by `drain()`. `execute()` re-reads the run once it holds the lease and reports, instead of running again, a run another instance finished in between. A run whose lifecycle-owed marker could not be resolved is now always published. Regression tests: `test/engine/lease-race-fixes.spec.ts` (4 of 5 fail before the fix). | fixes only |
| `94df5d0e` perf(engine): in-process timer wakes | A suspended run due within `timerWakeHorizonMs` (default 5 min, `0` = off) is woken by a process-local timer, through the run queue when there is one (`dispatchRun(id, 'wake')`). Not armed with a custom clock, disarmed on `drain()`, unref'd. The poll stays the backstop. | on: wake latency only (see above) |
| `ea377944` feat(durable): opt-in Postgres LISTEN/NOTIFY wake bus | `wakeups: 'push' \| 'poll'`, default `'poll'`. With `'push'` and a Postgres store (and no control plane), `LucidStateStore.createWakeBus` opens one listening connection per process. Starts and wakes NOTIFY it, and the worker's max idle interval becomes 30 s (the poll stays the backstop). `createPgWakeBus` and `wakeChannel` are exported. | off: no bus, no extra connection, worker idle cap still 5 s |
| `908953d8` feat(engine): `trackStepStart` accepts `{ afterMs }` | The `running` marker of a step is written only once the step has run `afterMs` (`0` = `true`). Negative values throw. | `true`, as before |
| `3b9a7c98` + `a6ad1cc5` perf: optional `beginTurn` / `settleTurn` | See below. | engine falls back to the 1.7 calls when a store lacks them |
| `85ceeb35` bench | `primitives.mjs`, `compare3.mjs`, `wakeups.mjs` | — |

`beginTurn(runId, owner, leaseUntilMs, nowMs, opts)` takes the lease as `tryLockRun` does. It starts a
`pending` run of one of `opts.startWorkflows` and reads the history and its frontier (`opts.history`),
all read after the lease is taken. `settleTurn(runId, owner, expectedStatuses, patch, opts)` is
`updateRunIf` plus the release of the turn's lease decided on the row it writes (`'always'` for a
terminal outcome, `'unlessWakeRequested'` for a suspend). It also reports which of `opts.waitSeqs` are
settled and, with `opts.waiterProbe`, whether the parent's child waiter and the run's own wait-chain
waiters exist, so a terminal turn skips lookups that would find nothing. The history frontier lets a
fresh step or wait past it skip its checkpoint read.

Both are **optional**. They replace the optional `suspendRunReleasingLease` /
`settleRunReleasingLease` of the 1.x optimization branch (never released, so nothing published goes
away). The Lucid store implements them on all three dialects and falls back to the composed path when
the wake-marker column is missing (older schemas). The conformance kit runs their cases only when the
store has them. `CodecStateStore` forwards them, and the `run-dispatch-contract` proxies compose them
from overridable steps. Docs: `docs/stores/index.mdx`.

### What stayed 2.0-only

| 2.0 change | Why it is not in 1.x |
| --- | --- |
| `beginTurn` / `settleTurn` as **required** store methods, and removing `tryLockRunAndGet` and the separate calls | A custom 1.7 store would stop working. In 1.x they are optional and the engine keeps the 1.7 path. |
| Namespace-authoritative turns (`beginTurn` filtering on the engine's namespace, a namespaced engine never leasing another namespace's run) | It changes which runs a namespaced 1.7 engine touches. In a mixed cluster a 1.7 instance and a 1.x one would disagree. 1.x passes no `startWorkflows` on a namespaced engine, so the 1.x namespace guard still decides (tested in `turn-start-settle.spec.ts`). |
| Removing the attribute-row DELETE on run create | It is a persisted-data change that 1.7 readers rely on. |
| Push wakeups by default | It adds a connection per process and changes the poll cadence. Opt-in here. |
| Worker max idle interval 30 s by default | It changes pickup latency for every 1.7 deployment without push. In 1.x it is 30 s only with `wakeups: 'push'`. |
| `trackStepStart` default change | It changes when a `running` marker appears. 1.x keeps `true` and only accepts `{ afterMs }`. |

### Observable behaviour changes of the backport

None affects durability, replay or the persisted format. 1.7 and backport instances can share a
database, Redis and queues, and a rollback needs nothing.

1. **Lease released before `run.completed`.** A turn's terminal write releases its lease in the same
   statement, so a `run.completed` / `run.failed` listener can find the run unleased, or leased by
   another instance's next action. This is kept even when listeners exist. In 1.7 the release ran
   right after a synchronous emit, so any async store read by a handler already raced it; in-process
   re-entry is serialized by the execution gate either way; and the lifecycle publish takes its own
   lease (owner `…#lifecycle#…`), which is what a listener can see.
2. **`getRun` right after `start()` may read `running`.** With `beginTurn`, the start (`pending` →
   `running`) is in the statement that takes the lease, before the body runs, rather than a write once
   the body is about to run. A `getRun` right after `start()` was already timing-dependent in 1.7, and
   it now reads `running` sooner. `run.started` is still emitted once per run.
3. **Timer wakes.** A sleep's or timeout's wake usually comes from the process that suspended the run,
   within milliseconds of its due time, instead of the next poll. With a run queue, the wake is
   enqueued rather than resumed in place.
4. **A refused wake is stamped while draining**, and `drain()` waits for that write and for a live
   lifecycle publish: a draining instance can take slightly longer to stop.
5. **A run finished elsewhere between a read and the lease is reported, not run again.** An explicit
   retry (`allowFailed`) still runs a failed run.
6. **A finished run passed to a resume is leased and immediately released** on the sticky fast path.
   1.7 did the same; the start-aware path skips it without leasing.
7. **Store interface.** `settleTurn` / `beginTurn` (optional) replace the unreleased
   `suspendRunReleasingLease` / `settleRunReleasingLease` of the 1.x optimization branch.
   `turnStartKey(workflow, version)` is exported for `startWorkflows`.
8. **Opt-in only:** `wakeups: 'push'` (an extra Postgres connection per process, NOTIFY traffic, a
   30 s worker idle cap) and `trackStepStart: { afterMs }` (no `running` marker for a step shorter
   than `afterMs`).
9. **A dispatched step is sent after its run parks**, with its row in the suspend's commit. A crash in
   between is recovered one lease later by any instance on this version; a 1.7 instance leaves it to one.

## Grouped step writes

`bench/dispatched-steps.mjs` on BullMQ, 1 engine, 4 workers, 2b84f058 against this change.

| Dispatched steps on BullMQ, before → after | Postgres | MySQL | SQLite |
| --- | --- | --- | --- |
| Workflows/s (5 steps each, 32 at once) | 84 → 230 | 44 → 107 | 160 → 205 |
| Time per step, one at a time | 9.6 → 9.3 ms | 19.9 → 15.1 ms | 4.8 → 4.2 ms |
| Engine CPU per workflow, under load | 6.8 → 3.2 ms | 12.9 → 6.9 ms | 5.0 → 3.6 ms |
| SQL statements per step, under load | 4.6 → 0.7 | 8.7 → 6.7 | 5.4 → 7.6 |
