/**
 * Dispatched-step bench: engine processes sharing BullMQ, with separate step-worker processes, on a
 * real database (Lucid store) and Redis. Every workflow step is a dispatched `ctx.step`, so a step's
 * result can land on any engine. Reports wf/s and steps/s, per-workflow and per-step latency
 * percentiles, SQL statements per step (engines only), engine CPU per workflow, the engines' event
 * loop delay (p99) and peak heap, and the sticky hit rate.
 *
 *   pnpm exec tsc -p tsconfig.build.json   # the bench runs the built dist/, not the sources
 *   node bench/dispatched-steps.mjs <engines=1> [workers=4] [scenario=throughput|long]
 *
 * Env: BENCH_DB (postgres | mysql | sqlite, see `_db.mjs`; SQLite takes one engine),
 * DURABLE_PG_URL, DURABLE_MYSQL_URL, DURABLE_REDIS_URL, BENCH_WF (1000), BENCH_POOL (per engine, 10),
 * BENCH_PREPARED=1 (named prepared statements for the store's hot path, Postgres),
 * BENCH_STEP_CONCURRENCY (per worker, 16), BENCH_LONG_STEPS (1000), BENCH_ROOT (another checkout's
 * `packages/adonis`, built, to bench it with this script: an A/B against a baseline), BENCH_SQL_LOG=1
 * (each engine prints its statements by text), BENCH_PROF=<dir> (engines write a V8 CPU profile).
 *
 * Not part of the suite (nothing here is a spec); run it by hand, never alongside the test suite.
 */
import { fork } from 'node:child_process';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { countStatements, DIALECT, openDb, resetDb } from './_db.mjs';
import { latencies, processMeter } from './_metrics.mjs';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const { WorkflowEngine } = await dist('engine.js');
const { createDurableTables } = await dist('stores/lucid-schema.js');
const { LucidStateStore } = await dist('stores/lucid.js');
const { BullMQTransport } = await dist('transports/bullmq/bullmq-transport.js');
const { createBullMQDeps } = await dist('transports/bullmq/deps.js');
const TRANSPORT = process.env.BENCH_TRANSPORT ?? 'bullmq';
// BENCH_TRANSPORT=redis: the native Redis broker (2.0) instead of BullMQ's queues.
const { createRedisBrokerDeps } =
  TRANSPORT === 'redis' ? await dist('transports/redis/broker.js') : {};
const { DbTransport } = await dist('transports/db.js');
const { createDurableTransportTables } = await dist('transports/db-schema.js');
// BENCH_TRANSPORT=db: the db transport on the bench database instead of BullMQ (no Redis).

const REDIS_URL = process.env.DURABLE_REDIS_URL ?? 'redis://127.0.0.1:56871';
const WF = Number(process.env.BENCH_WF ?? 1000);
const POOL = Number(process.env.BENCH_POOL ?? 10);
const STEP_CONCURRENCY = Number(process.env.BENCH_STEP_CONCURRENCY ?? 16);
const LONG_STEPS = Number(process.env.BENCH_LONG_STEPS ?? 1000);
const PREFIX = 'agoraperf';
const NAME = 'agoraperf';
const STEPS = ['bench.s1', 'bench.s2', 'bench.s3', 'bench.s4', 'bench.s5', 'bench.now'];

const send = (msg) => process.send?.(msg);

async function makeTransport(id, opts = {}, db) {
  if (TRANSPORT === 'db') {
    return new DbTransport({ db: db ?? (await openDb(NAME, POOL)), ...opts });
  }
  const deps = createRedisBrokerDeps
    ? await createRedisBrokerDeps(REDIS_URL, { onError: (err) => console.error(err) })
    : await createBullMQDeps(REDIS_URL);
  return new BullMQTransport({ deps, prefix: PREFIX, instanceId: id, ...opts });
}

const role = process.argv[2];
// A child whose parent died (a failed run throws there) exits too, instead of holding its pipes open.
if (role === '--worker' || role === '--engine') process.on('disconnect', () => process.exit(1));
if (role === '--worker') {
  const wdb = TRANSPORT === 'db' ? await openDb(NAME, POOL) : undefined;
  const wsql = wdb ? countStatements(wdb) : undefined;
  const t = await makeTransport(`w-${process.pid}`, { concurrency: STEP_CONCURRENCY }, wdb);
  for (const name of STEPS) {
    t.handle(name, async (input) => (name === 'bench.now' ? Date.now() : input + 1));
  }
  send('ready');
  process.on('message', async (m) => {
    if (m === 'stop') {
      for (const [text, n] of wsql?.top() ?? []) console.log('worker', String(n).padStart(6), text);
      send({ statements: wsql?.count() ?? 0 });
      await t.close();
      process.exit(0);
    }
    if (m === 'go') wsql?.clear();
  });
} else if (role === '--engine') {
  const db = await openDb(NAME, POOL);
  const sql = countStatements(db);
  const id = `e-${process.pid}`;
  const t = await makeTransport(id, {}, db);
  const engine = new WorkflowEngine({
    store: new LucidStateStore(db, { preparedStatements: process.env.BENCH_PREPARED === '1' }),
    transport: t,
    instanceId: id,
    reconcileMs: 60_000,
  });
  engine.register('five', '1', async (ctx, input) => {
    let last = 0;
    for (let i = 1; i <= 5; i += 1) last = await ctx.step(`bench.s${i}`, last);
    return { i: input.i, last };
  });
  engine.register('long', '1', async (ctx, input) => {
    const stamps = [];
    for (let i = 0; i < input.n; i += 1) stamps.push(await ctx.step('bench.now', i));
    return stamps;
  });
  engine.consumeRuns();
  send('ready');
  let meter;
  process.on('message', async (m) => {
    if (m === 'stop') {
      const measured = meter.stop();
      for (const [text, n] of sql.top()) console.log(String(n).padStart(6), text);
      const sticky = engine.sticky;
      send({
        statements: sql.count(),
        hits: sticky?.hits ?? 0,
        misses: sticky?.misses ?? 0,
        ...measured,
      });
      await engine.drain(5000).catch(() => undefined);
      await t.close();
      await db.manager.closeAll();
      process.exit(0);
    }
    sql.clear();
    meter = processMeter();
    const { workflow, ids, inputs, starters } = m.go;
    let next = 0;
    await Promise.all(
      Array.from({ length: starters }, async () => {
        while (next < ids.length) {
          const i = next++;
          await engine.start(workflow, inputs[i], ids[i]).catch((e) => console.error(e));
        }
      }),
    );
  });
} else {
  const engines = Number(process.argv[2] ?? 1);
  const workers = Number(process.argv[3] ?? 4);
  const scenario = process.argv[4] ?? 'throughput';
  if (TRANSPORT !== 'db') {
    const deps = await createBullMQDeps(REDIS_URL);
    const redis = deps.makeRedis();
    await redis.flushall();
    await redis.quit();
  }
  await resetDb(NAME);
  const admin = await openDb(NAME, 2);
  await createDurableTables(admin);
  if (TRANSPORT === 'db') await createDurableTransportTables(admin);
  const self = fileURLToPath(import.meta.url);
  // BENCH_PROF=<dir>: the engines write a V8 CPU profile there when they exit.
  const prof = process.env.BENCH_PROF;
  const spawn = async (r) => {
    const execArgv =
      prof && r === '--engine'
        ? [...process.execArgv, '--cpu-prof', `--cpu-prof-dir=${prof}`]
        : process.execArgv;
    const child = fork(self, [r], { env: process.env, execArgv });
    await new Promise((res) => child.once('message', res));
    return child;
  };
  const ws = await Promise.all(Array.from({ length: workers }, () => spawn('--worker')));
  const es = await Promise.all(Array.from({ length: engines }, () => spawn('--engine')));
  for (const w of ws) w.send('go');
  // Redis commands the whole cluster sends during the run (engines and workers, Lua-internal calls
  // included), from the server's own counters.
  const statsRedis =
    TRANSPORT === 'db' ? undefined : (await createBullMQDeps(REDIS_URL)).makeRedis();
  await statsRedis?.config('RESETSTAT');
  const t0 = performance.now();
  let ids;
  if (scenario === 'throughput') {
    ids = Array.from({ length: WF }, (_, i) => `five-${i}`);
    es.forEach((e, k) => {
      const mine = ids.filter((_, i) => i % engines === k);
      e.send({
        go: {
          workflow: 'five',
          ids: mine,
          inputs: mine.map((_, i) => ({ i })),
          starters: Math.ceil(Number(process.env.BENCH_STARTERS ?? 32) / engines),
        },
      });
    });
  } else {
    ids = ['long-1'];
    es[0]?.send({ go: { workflow: 'long', ids, inputs: [{ n: LONG_STEPS }], starters: 1 } });
  }
  const deadline = Date.now() + 20 * 60_000;
  const workflows = ['five', 'long'];
  for (;;) {
    const [row] = await admin
      .from('durable_workflow_runs')
      .whereIn('workflow', workflows)
      .select(
        admin.raw(
          `sum(case when status in ('failed','dead','cancelled') then 1 else 0 end) as bad`,
        ),
        admin.raw(`sum(case when status = 'completed' then 1 else 0 end) as done`),
      );
    if (Number(row.bad) > 0) throw new Error(`${row.bad} runs failed`);
    if (Number(row.done) >= ids.length) break;
    if (Date.now() > deadline) throw new Error(`timed out at ${row.done}/${ids.length}`);
    await new Promise((res) => setTimeout(res, 20));
  }
  const ms = performance.now() - t0;
  let redisCalls = 0;
  if (statsRedis) {
    const stats = await statsRedis.info('commandstats');
    for (const m of stats.matchAll(/calls=(\d+)/g)) redisCalls += Number(m[1]);
    await statsRedis.quit();
  }
  const reports = await Promise.all(
    es.map(
      (e) =>
        new Promise((res) => {
          e.once('message', res);
          e.send('stop');
        }),
    ),
  );
  const workerReports = await Promise.all(
    ws.map(
      (w) =>
        new Promise((res) => {
          w.once('message', res);
          w.send('stop');
        }),
    ),
  );
  const steps = scenario === 'throughput' ? WF * 5 : LONG_STEPS;
  const sum = (k) => reports.reduce((a, r) => a + (r[k] ?? 0), 0);
  const max = (k) => Math.max(...reports.map((r) => r[k] ?? 0));
  const out = {
    sqlPerStep: Number((sum('statements') / steps).toFixed(2)),
    stickyHitPct: Number(((100 * sum('hits')) / steps).toFixed(1)),
    ...(statsRedis ? { redisCmdsPerStep: Number((redisCalls / steps).toFixed(2)) } : {}),
    engineCpuMsPerWf: Number((sum('cpuMs') / (scenario === 'throughput' ? WF : 1)).toFixed(2)),
    ...(TRANSPORT === 'db'
      ? {
          workerSqlPerStep: Number(
            (workerReports.reduce((a, r) => a + (r?.statements ?? 0), 0) / steps).toFixed(2),
          ),
        }
      : {}),
    loopP99Ms: max('loopP99Ms'),
    heapPeakMb: max('heapPeakMb'),
  };
  if (scenario === 'throughput') {
    out.wfPerSec = Number(((WF * 1000) / ms).toFixed(1));
    out.stepsPerSec = Number(((steps * 1000) / ms).toFixed(1));
    Object.assign(out, await latencies(admin, workflows));
  } else {
    const [{ output: raw }] = await admin
      .from('durable_workflow_runs')
      .where('id', 'long-1')
      .select('output');
    const stamps = typeof raw === 'string' ? JSON.parse(raw) : raw;
    out.totalMs = Number(ms.toFixed(0));
    out.msPerStep = Number(((stamps.at(-1) - stamps[0]) / (stamps.length - 1)).toFixed(2));
    const q = Math.floor(stamps.length / 4);
    // Per-step cost over the first and last quarter: constant when a step does not replay history.
    out.msPerStepFirstQuarter = Number(((stamps[q] - stamps[0]) / q).toFixed(2));
    out.msPerStepLastQuarter = Number(
      ((stamps.at(-1) - stamps[stamps.length - 1 - q]) / q).toFixed(2),
    );
  }
  console.log(
    `agora ${DIALECT} ${TRANSPORT} e${engines} w${workers} ${scenario}`,
    JSON.stringify(out),
  );
  await admin.manager.closeAll();
  process.exit(0);
}
