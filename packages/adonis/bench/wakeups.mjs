/**
 * Wake-latency and idle-cost bench: how long a run waits for something to wake it, with a real
 * worker loop (`runWorkerLoop`, the embedded worker's defaults: 1 s tick) on a real database.
 *
 *   node bench/wakeups.mjs <scenario=sleep|pickup|signal|idle> [n=40]
 *
 * Scenarios (one process, two engines on one store: a `producer` that does not run its starts, a
 * `worker` that runs everything through its worker loop):
 *   sleep  — the worker runs `ctx.sleep(50ms)`; latency = completion − due time, one run at a time
 *   pickup — the producer starts a run every 150 ms; latency = start → completed on the worker
 *   signal — a run waits on a signal; the producer signals it; latency = signal → completed
 *   idle   — the worker loop idles for BENCH_IDLE_MS (20 s): statements and CPU per minute
 *
 * With BENCH_PUSH=1 the engines get the store's push channel (`createWakeBus`, Postgres; opt-in in
 * 1.x, `wakeups: 'push'`) when the build has one. Env: BENCH_DIALECT (pg | mysql | sqlite), DURABLE_PG_URL, DURABLE_MYSQL_URL, BENCH_ROOT
 * (a built baseline checkout of packages/adonis), BENCH_IDLE_MS, BENCH_JSON=1, BENCH_SQLITE_DIR
 * (default ~/.cache/durable-perf-a). Not part of the suite.
 */
import { mkdirSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { homedir } from 'node:os';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const req = createRequire(new URL('package.json', root));
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const { WorkflowEngine } = await dist('engine.js');
const { createDurableTables } = await dist('stores/lucid-schema.js');
const { LucidStateStore } = await dist('stores/lucid.js');
const { runWorkerLoop } = await dist('commands/worker.js');
const { Database } = await import(pathToFileURL(req.resolve('@adonisjs/lucid/database')).href);
const { Logger } = await import(pathToFileURL(req.resolve('@adonisjs/core/logger')).href);
const { Emitter } = await import(pathToFileURL(req.resolve('@adonisjs/core/events')).href);

const DIALECT = process.env.BENCH_DIALECT ?? 'pg';
const PG_URL = process.env.DURABLE_PG_URL ?? 'postgres://postgres:postgres@127.0.0.1:5733/durable';
const MYSQL_URL = process.env.DURABLE_MYSQL_URL ?? 'mysql://root:mysql@127.0.0.1:3733';
const NAME = 'agorawake';
const SQLITE_DIR = process.env.BENCH_SQLITE_DIR ?? `${homedir()}/.cache/durable-perf-a`;
const scenario = process.argv[2] ?? 'sleep';
const N = Number(process.argv[3] ?? 40);
const IDLE_MS = Number(process.env.BENCH_IDLE_MS ?? 20_000);

const lucid = (connection) =>
  new Database(
    { connection: 'bench', connections: { bench: connection } },
    new Logger({ enabled: false }),
    new Emitter(undefined),
  );
let sqliteFile;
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
      pool: { min: 0, max: 10 },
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
      pool: { min: 0, max: 10 },
    });
  }
  mkdirSync(SQLITE_DIR, { recursive: true });
  const file = `${SQLITE_DIR}/wake-${process.pid}.sqlite`;
  sqliteFile = file;
  for (const suffix of ['', '-wal', '-shm']) rmSync(`${file}${suffix}`, { force: true });
  const db = lucid({
    client: 'better-sqlite3',
    connection: { filename: file },
    useNullAsDefault: true,
    pool: { min: 1, max: 1 },
  });
  await db.connection().rawQuery('PRAGMA journal_mode = WAL');
  return db;
}

const db = await freshDb();
await createDurableTables(db);
const store = new LucidStateStore(db);
// The store's push channel (Postgres LISTEN/NOTIFY), as the provider wires it with `wakeups: 'push'`.
const push = process.env.BENCH_PUSH === '1';
const workerBus = push ? store.createWakeBus?.() : undefined;
const producerBus = push ? store.createWakeBus?.({ listen: false }) : undefined;
const producer = new WorkflowEngine({
  store,
  runDispatcher: { dispatch: () => undefined },
  reconcileMs: 60_000,
  ...(producerBus ? { wakeBus: producerBus } : {}),
});
const worker = new WorkflowEngine({
  store,
  reconcileMs: 60_000,
  ...(workerBus ? { wakeBus: workerBus } : {}),
});
for (const e of [producer, worker]) {
  e.register('sleeper', '1', async (ctx) => {
    await ctx.sleep(50);
    return 1;
  });
  e.register('job', '1', async () => 1);
  e.register('waiter', '1', async (ctx) => ctx.waitForSignal(`go:${ctx.runId}`));
}
const completedAt = new Map();
worker.subscribe((e) => {
  if (e.type === 'run.completed') completedAt.set(e.runId, performance.now());
});
producer.subscribe((e) => {
  if (e.type === 'run.completed') completedAt.set(e.runId, performance.now());
});
const until = async (cond, ms = 60_000) => {
  const t0 = Date.now();
  while (!(await cond())) {
    if (Date.now() - t0 > ms) throw new Error('timed out');
    await new Promise((r) => setTimeout(r, 1));
  }
};

let statements = 0;
db.connection()
  .getWriteClient()
  .on('query', () => {
    statements += 1;
  });
let stop;
const stopSignal = new Promise((r) => {
  stop = r;
});
const loop = runWorkerLoop(worker, {
  intervalMs: 1000,
  stopSignal,
  logger: { info: () => {}, error: () => {} },
});
// Let the loop settle into its idle wait.
await new Promise((r) => setTimeout(r, 1500));

const lat = [];
let report = {};
if (scenario === 'sleep') {
  for (let i = 0; i < N; i += 1) {
    const id = `s${i}`;
    const t = performance.now();
    await worker.start('sleeper', {}, id);
    await until(() => completedAt.has(id));
    lat.push(completedAt.get(id) - (t + 50));
  }
} else if (scenario === 'pickup') {
  for (let i = 0; i < N; i += 1) {
    const id = `p${i}`;
    const t = performance.now();
    await producer.start('job', {}, id);
    await until(() => completedAt.has(id));
    lat.push(completedAt.get(id) - t);
    await new Promise((r) => setTimeout(r, 150));
  }
} else if (scenario === 'signal') {
  for (let i = 0; i < N; i += 1) {
    const id = `w${i}`;
    await worker.start('waiter', {}, id);
    await until(async () => (await store.getRun(id))?.status === 'suspended');
    const t = performance.now();
    await producer.signal(`go:${id}`, 1);
    await until(() => completedAt.has(id));
    lat.push(completedAt.get(id) - t);
  }
} else if (scenario === 'idle') {
  statements = 0;
  const c0 = process.cpuUsage();
  await new Promise((r) => setTimeout(r, IDLE_MS));
  const u = process.cpuUsage(c0);
  report = {
    idleSqlPerMin: Number(((statements * 60_000) / IDLE_MS).toFixed(1)),
    idleCpuMsPerMin: Number((((u.user + u.system) / 1000) * (60_000 / IDLE_MS)).toFixed(1)),
  };
}
const pct = (xs, p) => {
  const s = [...xs].sort((a, b) => a - b);
  return Number(s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))].toFixed(1));
};
if (lat.length) report = { latP50: pct(lat, 50), latP99: pct(lat, 99), latMax: pct(lat, 100) };
const out = { dialect: DIALECT, scenario, push: Boolean(workerBus), ...report };
console.log(
  process.env.BENCH_JSON === '1' ? JSON.stringify(out) : `agora wake ${JSON.stringify(out)}`,
);
stop();
await loop;
await producer.drain(2000).catch(() => undefined);
await workerBus?.close();
await producerBus?.close();
await db.manager.closeAll();
if (sqliteFile)
  for (const suffix of ['', '-wal', '-shm']) rmSync(`${sqliteFile}${suffix}`, { force: true });
process.exit(0);
