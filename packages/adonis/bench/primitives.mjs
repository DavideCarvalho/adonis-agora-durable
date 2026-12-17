/**
 * Primitive-cost bench, no broker: one engine in this process on a real Postgres (Lucid store), runs
 * N workflows of one scenario through `engine.start` (inline execution) and reports SQL statements per
 * workflow and per primitive, plus wf/s and engine CPU per workflow. Deterministic metrics first:
 * the box is shared, wall clock is noisy.
 *
 *   pnpm exec tsc -p tsconfig.build.json
 *   node bench/primitives.mjs <scenario=local|sleep|signal|child|parallel|start> [n=300]
 *
 * Scenarios:
 *   start    — an empty workflow (the run lifecycle alone)
 *   local    — 10 sequential `ctx.localStep`s
 *   parallel — `Promise.all` over 10 `ctx.localStep`s
 *   sleep    — 3 x `ctx.sleep(1ms)` (each a durable timer + wake)
 *   signal   — 3 x `ctx.waitForSignal` answered by `engine.signal`
 *   child    — 3 x `ctx.child` of an empty child workflow
 *
 * Env: DURABLE_PG_URL, BENCH_POOL (10), BENCH_CONC (concurrent starters, 16), BENCH_ROOT (another
 * checkout's `packages/adonis`, built: A/B), BENCH_SQL_LOG=1 (statements by text). Not part of the suite.
 */
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const pg = createRequire(new URL('package.json', root))('pg');
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const { WorkflowEngine } = await dist('engine.js');
const { createDurableTables } = await dist('stores/lucid-schema.js');
const { LucidStateStore } = await dist('stores/lucid.js');
const { makePostgresDb } = await dist('transports/db-helpers.js');

const PG_URL = process.env.DURABLE_PG_URL ?? 'postgres://postgres:postgres@127.0.0.1:5733/durable';
const POOL = Number(process.env.BENCH_POOL ?? 10);
const CONC = Number(process.env.BENCH_CONC ?? 16);
const SCHEMA = 'agoraprim';
const scenario = process.argv[2] ?? 'local';
const N = Number(process.argv[3] ?? 300);
const PRIMS = { start: 1, local: 10, parallel: 10, sleep: 3, signal: 3, child: 3 }[scenario];
if (PRIMS === undefined) throw new Error(`unknown scenario ${scenario}`);

let counting = false;
let statements = 0;
const sqlLog = process.env.BENCH_SQL_LOG === '1' ? new Map() : undefined;
const origQuery = pg.Client.prototype.query;
pg.Client.prototype.query = function (...args) {
  if (counting) {
    statements += 1;
    if (sqlLog) {
      const q = args[0];
      const text = (typeof q === 'string' ? q : (q?.text ?? '?'))
        .slice(0, 150)
        .replace(/\s+/g, ' ');
      sqlLog.set(text, (sqlLog.get(text) ?? 0) + 1);
    }
  }
  return origQuery.apply(this, args);
};

const admin = new pg.Client({ connectionString: PG_URL });
await admin.connect();
await origQuery.call(admin, `DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};`);
const db = makePostgresDb(PG_URL, SCHEMA, POOL);
await createDurableTables(db);
const engine = new WorkflowEngine({
  store: new LucidStateStore(db),
  reconcileMs: 60_000,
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
// Due timers: pump `resumeDueTimers` (what the worker loop does) while the scenario runs.
let pumping = scenario === 'sleep';
const pump = (async () => {
  while (pumping) {
    await engine.resumeDueTimers();
    await new Promise((r) => setTimeout(r, 2));
  }
})();

const workflow = scenario === 'start' ? 'empty' : scenario;
const ids = Array.from({ length: N }, (_, i) => `${scenario}-${i}`);
counting = true;
const c0 = process.cpuUsage();
const t0 = performance.now();
let next = 0;
await Promise.all(
  Array.from({ length: CONC }, async () => {
    while (next < ids.length) {
      const id = ids[next++];
      await engine.start(workflow, {}, id);
      if (scenario === 'signal') {
        // Delivered or buffered (no waiter yet): either way the run consumes it exactly once.
        for (let i = 0; i < 3; i += 1) await engine.signal(`sig:${id}:${i}`, 1);
      }
    }
  }),
);
const done = async () => {
  const { rows } = await origQuery.call(
    admin,
    `SELECT count(*)::int AS n, count(*) FILTER (WHERE status IN ('failed','dead','cancelled'))::int AS bad FROM ${SCHEMA}.durable_workflow_runs WHERE workflow = $1 AND status = 'completed'`,
    [workflow],
  );
  return rows[0].n;
};
const deadline = Date.now() + 120_000;
while ((await done()) < N) {
  if (Date.now() > deadline) throw new Error(`timed out at ${await done()}/${N}`);
  await new Promise((r) => setTimeout(r, 10));
}
const ms = performance.now() - t0;
pumping = false;
await pump;
const u = process.cpuUsage(c0);
counting = false;
if (sqlLog) {
  for (const [text, n] of [...sqlLog].sort((a, b) => b[1] - a[1]).slice(0, 40)) {
    console.log(String(n).padStart(6), text);
  }
}
console.log(
  `agora prim ${scenario}`,
  JSON.stringify({
    wfPerSec: Number(((N * 1000) / ms).toFixed(1)),
    sqlPerWf: Number((statements / N).toFixed(2)),
    sqlPerPrimitive: Number((statements / N / PRIMS).toFixed(2)),
    cpuMsPerWf: Number(((u.user + u.system) / 1000 / N).toFixed(2)),
  }),
);
await engine.drain?.(5000).catch(() => undefined);
await db.manager.closeAll();
await admin.end();
process.exit(0);
