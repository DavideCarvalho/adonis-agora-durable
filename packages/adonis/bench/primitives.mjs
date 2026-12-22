/**
 * Primitive-cost bench, no broker: one engine in this process on a real database (Lucid store) runs N
 * workflows of one scenario through `engine.start` (the in-process dispatcher) and reports, per
 * workflow: SQL statements (and per primitive), wall-clock throughput, end-to-end latency percentiles,
 * the gap between consecutive steps of a run (p50/p99), engine CPU, heap growth and event-loop delay.
 *
 *   pnpm exec tsc -p tsconfig.build.json
 *   node bench/primitives.mjs <scenario=local|parallel|sleep|signal|child|start> [n=300]
 *
 * Scenarios:
 *   start    — an empty workflow (the run lifecycle alone)
 *   local    — 10 sequential `ctx.localStep`s
 *   parallel — `Promise.all` over 10 `ctx.localStep`s
 *   sleep    — 3 x `ctx.sleep(1ms)` (each a durable timer + wake, the timer poll pumped every 2ms)
 *   signal   — 3 x `ctx.waitForSignal`, each sent once by `engine.signal` (delivered or buffered)
 *   child    — 3 x `ctx.child` of an empty child workflow
 *
 * Env: BENCH_DIALECT (pg | mysql | sqlite, default pg), DURABLE_PG_URL, DURABLE_MYSQL_URL
 * (`mysql://user:pass@host:port`), BENCH_SQLITE (a file path; default a fresh file under ~/.cache/durable-perf-a, WAL, removed on exit),
 * BENCH_TIMER_HORIZON (`timerWakeHorizonMs`), BENCH_POOL (10), BENCH_CONC (concurrent starters, 16), BENCH_ROOT (another checkout's
 * `packages/adonis`, built: A/B), BENCH_SQL_LOG=1 (statements by text), BENCH_JSON=1 (print only the
 * JSON line), BENCH_WAIT=1 (a starter waits for its run before starting the next). Statements are counted on the Knex client's `query` event, the same on every dialect
 * (transaction `BEGIN`/`COMMIT` included). Not part of the suite.
 */
import { mkdirSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { homedir } from 'node:os';
import { resolve } from 'node:path';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const req = createRequire(new URL('package.json', root));
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const { WorkflowEngine } = await dist('engine.js');
const { createDurableTables } = await dist('stores/lucid-schema.js');
const { LucidStateStore } = await dist('stores/lucid.js');
const { Database } = await import(pathToFileURL(req.resolve('@adonisjs/lucid/database')).href);
const { Logger } = await import(pathToFileURL(req.resolve('@adonisjs/core/logger')).href);
const { Emitter } = await import(pathToFileURL(req.resolve('@adonisjs/core/events')).href);

const DIALECT = process.env.BENCH_DIALECT ?? 'pg';
const PG_URL = process.env.DURABLE_PG_URL ?? 'postgres://postgres:postgres@127.0.0.1:5733/durable';
const MYSQL_URL = process.env.DURABLE_MYSQL_URL ?? 'mysql://root:mysql@127.0.0.1:3733';
const POOL = Number(process.env.BENCH_POOL ?? 10);
const CONC = Number(process.env.BENCH_CONC ?? 16);
const NAME = 'agoraprim';
const scenario = process.argv[2] ?? 'local';
const N = Number(process.argv[3] ?? 300);
const PRIMS = { start: 1, local: 10, parallel: 10, sleep: 3, signal: 3, child: 3 }[scenario];
if (PRIMS === undefined) throw new Error(`unknown scenario ${scenario}`);
const quiet = process.env.BENCH_JSON === '1';
// BENCH_WAIT=1: each starter waits for its run before the next, so latency is the run's own (with
// BENCH_CONC=1, one run at a time) rather than its wait in the backlog.
const WAIT = process.env.BENCH_WAIT === '1';

const lucid = (connection) =>
  new Database(
    { connection: 'bench', connections: { bench: connection } },
    new Logger({ enabled: false }),
    new Emitter(undefined),
  );

let sqliteFile;
/** A fresh, empty database of the dialect, and the Lucid `Database` over it. */
async function freshDb() {
  if (DIALECT === 'pg') {
    const pg = req('pg');
    const admin = new pg.Client({ connectionString: PG_URL });
    await admin.connect();
    await admin.query(`DROP SCHEMA IF EXISTS ${NAME} CASCADE; CREATE SCHEMA ${NAME};`);
    await admin.end();
    return lucid({
      client: 'pg',
      connection: { connectionString: PG_URL },
      searchPath: [NAME],
      pool: { min: 0, max: POOL },
    });
  }
  if (DIALECT === 'mysql') {
    const url = new URL(MYSQL_URL);
    const conn = {
      host: url.hostname,
      port: Number(url.port || 3306),
      user: decodeURIComponent(url.username),
      password: decodeURIComponent(url.password),
    };
    const admin = lucid({ client: 'mysql2', connection: conn, pool: { min: 0, max: 1 } });
    await admin.connection().rawQuery(`DROP DATABASE IF EXISTS ${NAME}`);
    await admin.connection().rawQuery(`CREATE DATABASE ${NAME}`);
    await admin.manager.closeAll();
    return lucid({
      client: 'mysql2',
      connection: { ...conn, database: NAME },
      pool: { min: 0, max: POOL },
    });
  }
  if (DIALECT === 'sqlite') {
    const dir = `${homedir()}/.cache/durable-perf-a`;
    mkdirSync(dir, { recursive: true });
    const file = process.env.BENCH_SQLITE ?? `${dir}/prim-${process.pid}.sqlite`;
    sqliteFile = file;
    for (const suffix of ['', '-wal', '-shm']) rmSync(`${file}${suffix}`, { force: true });
    const db = lucid({
      client: 'better-sqlite3',
      connection: { filename: file },
      useNullAsDefault: true,
      pool: { min: 1, max: 1 },
    });
    await db.connection().rawQuery('PRAGMA journal_mode = WAL');
    await db.connection().rawQuery('PRAGMA synchronous = NORMAL');
    return db;
  }
  throw new Error(`unknown dialect ${DIALECT}`);
}

const db = await freshDb();
await createDurableTables(db);

let counting = false;
let statements = 0;
const sqlLog = process.env.BENCH_SQL_LOG === '1' ? new Map() : undefined;
db.connection()
  .getWriteClient()
  .on('query', (q) => {
    if (!counting) return;
    statements += 1;
    if (sqlLog) {
      const text = String(q.sql ?? '?')
        .slice(0, 150)
        .replace(/\s+/g, ' ');
      sqlLog.set(text, (sqlLog.get(text) ?? 0) + 1);
    }
  });

const engine = new WorkflowEngine({
  store: new LucidStateStore(db),
  reconcileMs: 60_000,
  // BENCH_TIMER_HORIZON=0 turns the in-process timer wakes off (builds that have them).
  ...(process.env.BENCH_TIMER_HORIZON !== undefined
    ? { timerWakeHorizonMs: Number(process.env.BENCH_TIMER_HORIZON) }
    : {}),
});
engine.register('empty', '1', async () => 1);
engine.register('local', '1', async (ctx) => {
  let last = 0;
  for (let i = 0; i < 10; i += 1) last = await ctx.localStep(`s${i}`, async () => last + 1);
  return last;
});
engine.register('parallel', '1', async (ctx) => {
  const xs = await Promise.all(
    Array.from({ length: 10 }, (_, i) => ctx.localStep(`p${i}`, async () => i)),
  );
  return xs.length;
});
engine.register('sleep', '1', async (ctx) => {
  for (let i = 0; i < 3; i += 1) await ctx.sleep(1);
  return 1;
});
engine.register('signal', '1', async (ctx) => {
  let n = 0;
  for (let i = 0; i < 3; i += 1) n += await ctx.waitForSignal(`sig:${ctx.runId}:${i}`);
  return n;
});
engine.register('child', '1', async (ctx) => {
  for (let i = 0; i < 3; i += 1) await ctx.child('empty', {});
  return 1;
});

// Latencies from the engine's own events: a run's start → completed, and the gap between consecutive
// progress points of a run (each local step's completion; for sleep/signal/child, each suspend and
// the completion), the first measured from the run's start.
const workflow = scenario === 'start' ? 'empty' : scenario;
const startedAt = new Map();
const lastStepAt = new Map();
const runLatency = [];
const stepGap = [];
let completed = 0;
let failure;
let resolveDone;
const done = new Promise((r) => {
  resolveDone = r;
});
const gapEvent =
  scenario === 'local' || scenario === 'parallel' ? 'step.completed' : 'run.suspended';
engine.subscribe((e) => {
  const t = startedAt.get(e.runId);
  if (t === undefined) return;
  const now = performance.now();
  if (e.type === gapEvent || (gapEvent === 'run.suspended' && e.type === 'run.completed')) {
    stepGap.push(now - (lastStepAt.get(e.runId) ?? t));
    lastStepAt.set(e.runId, now);
  }
  if (e.type === 'run.completed') {
    runLatency.push(now - t);
    completed += 1;
    if (completed === N) resolveDone();
  }
  if (e.type === 'run.failed') {
    failure = new Error(`run ${e.runId} failed: ${e.error?.message}`);
    resolveDone();
  }
});

let pumping = scenario === 'sleep';
const pump = (async () => {
  while (pumping) {
    await engine.resumeDueTimers();
    await new Promise((r) => setTimeout(r, 2));
  }
})();

// Warm up (every build alike): one run, and time for the engine's first read of the fleet's
// lifecycle subscriptions, so the measured runs do not settle against a cold engine (each run that
// settles before that read pays the unresolved-lifecycle-marker path, a boot-time cost only).
await engine.start('empty', {}, 'warmup');
await engine.waitForRun('warmup');
await new Promise((r) => setTimeout(r, 500));
const ids = Array.from({ length: N }, (_, i) => `${scenario}-${i}`);
global.gc?.();
const heap0 = process.memoryUsage().heapUsed;
const loop = monitorEventLoopDelay({ resolution: 10 });
loop.enable();
counting = true;
const c0 = process.cpuUsage();
const t0 = performance.now();
let next = 0;
const timeout = setTimeout(() => {
  console.error(`timed out at ${completed}/${N}`);
  process.exit(1);
}, 180_000);
await Promise.all(
  Array.from({ length: CONC }, async () => {
    while (next < ids.length) {
      const id = ids[next++];
      startedAt.set(id, performance.now());
      await engine.start(workflow, {}, id);
      if (scenario === 'signal') {
        for (let i = 0; i < 3; i += 1) await engine.signal(`sig:${id}:${i}`, 1);
      }
      if (WAIT) await engine.waitForRun(id);
    }
  }),
);
await done;
clearTimeout(timeout);
if (failure) throw failure;
const ms = performance.now() - t0;
const u = process.cpuUsage(c0);
counting = false;
loop.disable();
pumping = false;
await pump;
const heap1 = process.memoryUsage().heapUsed;
const pct = (xs, p) => {
  if (xs.length === 0) return null;
  const sorted = [...xs].sort((a, b) => a - b);
  const at = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Number(sorted[at].toFixed(2));
};
if (sqlLog && !quiet) {
  for (const [text, n] of [...sqlLog].sort((a, b) => b[1] - a[1]).slice(0, 40)) {
    console.log(String(n).padStart(6), text);
  }
}
const report = {
  dialect: DIALECT,
  scenario,
  n: N,
  wfPerSec: Number(((N * 1000) / ms).toFixed(1)),
  sqlPerWf: Number((statements / N).toFixed(2)),
  sqlPerPrimitive: Number((statements / N / PRIMS).toFixed(2)),
  cpuMsPerWf: Number(((u.user + u.system) / 1000 / N).toFixed(3)),
  wfP50: pct(runLatency, 50),
  wfP99: pct(runLatency, 99),
  gapP50: pct(stepGap, 50),
  gapP99: pct(stepGap, 99),
  heapKbPerWf: Number(((heap1 - heap0) / 1024 / N).toFixed(2)),
  loopDelayP99Ms: Number((loop.percentile(99) / 1e6).toFixed(2)),
};
console.log(quiet ? JSON.stringify(report) : `agora prim ${JSON.stringify(report)}`);
await engine.drain?.(5000).catch(() => undefined);
await db.manager.closeAll();
if (sqliteFile)
  for (const suffix of ['', '-wal', '-shm']) rmSync(`${sqliteFile}${suffix}`, { force: true });
process.exit(0);
