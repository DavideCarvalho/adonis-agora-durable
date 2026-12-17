/**
 * Primitive scenarios, no broker: one engine process on a real Postgres (Lucid store), runs driven by
 * the default in-process dispatcher. Each scenario starts BENCH_WF runs and reports wf/s, SQL
 * statements per workflow and engine CPU per workflow (deterministic enough to compare builds).
 *
 *   pnpm exec tsc -p tsconfig.build.json
 *   node bench/scenarios.mjs [scenario=all|signal|sleep|child|fan]
 *
 *   signal  each run waits on a signal, then the bench sends it
 *   sleep   each run sleeps three times (1 ms); the bench drives the timers
 *   child   each run awaits two child runs in turn
 *   fan     each run fans out to ten child runs with ctx.all
 *
 * Env: DURABLE_PG_URL, BENCH_WF (200), BENCH_POOL (10), BENCH_ROOT (another checkout's
 * `packages/adonis`, built: an A/B), BENCH_SQL_LOG=1 (statements by text, most frequent first).
 * Not part of the suite.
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

const PG_URL = process.env.DURABLE_PG_URL ?? 'postgres://postgres:pg@127.0.0.1:55871/durable';
const WF = Number(process.env.BENCH_WF ?? 200);
const POOL = Number(process.env.BENCH_POOL ?? 10);
const SCHEMA = 'agorascenarios';

let statements = 0;
const sqlLog = process.env.BENCH_SQL_LOG === '1' ? new Map() : undefined;
const origQuery = pg.Client.prototype.query;
pg.Client.prototype.query = function (...args) {
  statements += 1;
  if (sqlLog) {
    const q = args[0];
    const text = (typeof q === 'string' ? q : (q?.text ?? '?')).slice(0, 200);
    sqlLog.set(text, (sqlLog.get(text) ?? 0) + 1);
  }
  return origQuery.apply(this, args);
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function fresh() {
  const admin = new pg.Client({ connectionString: PG_URL });
  await admin.connect();
  await origQuery.call(admin, `DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};`);
  await admin.end();
  const db = makePostgresDb(PG_URL, SCHEMA, POOL);
  await createDurableTables(db);
  const store = new LucidStateStore(db);
  const engine = new WorkflowEngine({ store, reconcileMs: 60_000 });
  engine.register('leaf', '1', async (ctx, n) => ctx.localStep('leaf', async () => n + 1));
  engine.register('signal', '1', async (ctx, input) => ctx.waitForSignal(`go:${input.i}`));
  engine.register('sleep', '1', async (ctx) => {
    for (let i = 0; i < 3; i += 1) await ctx.sleep(1);
    return 'slept';
  });
  engine.register('child', '1', async (ctx, input) => {
    const a = await ctx.child('leaf', input.i);
    return ctx.child('leaf', a);
  });
  engine.register('fan', '1', async (ctx, input) =>
    ctx.all(
      'leaf',
      Array.from({ length: 10 }, (_, k) => input.i * 10 + k),
    ),
  );
  return { db, store, engine };
}

async function waitAll(db, workflow, n, tick, counted) {
  const deadline = Date.now() + 10 * 60_000;
  for (;;) {
    const { rows } = await counted(() =>
      db.rawQuery(
        `select count(*) filter (where status = 'completed')::int as n, count(*) filter (where status in ('failed','dead','cancelled'))::int as bad from durable_workflow_runs where workflow = ?`,
        [workflow],
      ),
    );
    if (rows[0].bad > 0) throw new Error(`${rows[0].bad} ${workflow} runs failed`);
    if (rows[0].n >= n) return;
    if (Date.now() > deadline) throw new Error(`timed out at ${rows[0].n}/${n}`);
    if (tick) await tick();
    await sleep(5);
  }
}

async function scenario(name) {
  const { db, engine } = await fresh();
  const ids = Array.from({ length: WF }, (_, i) => `${name}-${i}`);
  statements = 0;
  sqlLog?.clear();
  const c0 = process.cpuUsage();
  const t0 = performance.now();
  // Statements the bench itself sends to poll for completion are not the engine's: counted apart.
  let pollStatements = 0;
  const counted = async (fn) => {
    const before = statements;
    const out = await fn();
    pollStatements += statements - before;
    return out;
  };
  let next = 0;
  await Promise.all(
    Array.from({ length: 16 }, async () => {
      while (next < ids.length) {
        const i = next++;
        await engine.start(name, { i }, ids[i]);
      }
    }),
  );
  if (name === 'signal') {
    for (let i = 0; i < WF; i += 1) await engine.signal(`go:${i}`, { ok: i });
  }
  const tick =
    name === 'sleep'
      ? async () => {
          await engine.resumeDueTimers();
        }
      : undefined;
  await waitAll(db, name, WF, tick, counted);
  await engine.drain(10_000).catch(() => undefined);
  const ms = performance.now() - t0;
  const u = process.cpuUsage(c0);
  const out = {
    wfPerSec: Number(((WF * 1000) / ms).toFixed(1)),
    sqlPerWf: Number(((statements - pollStatements) / WF).toFixed(2)),
    cpuMsPerWf: Number(((u.user + u.system) / 1000 / WF).toFixed(2)),
  };
  console.log(`agora scenario ${name}`, JSON.stringify(out));
  if (sqlLog) {
    for (const [text, n] of [...sqlLog].sort((a, b) => b[1] - a[1]).slice(0, 30)) {
      console.log(String(n).padStart(6), text);
    }
  }
  await db.manager.closeAll();
}

const which = process.argv[2] ?? 'all';
for (const name of which === 'all' ? ['signal', 'sleep', 'child', 'fan'] : [which]) {
  await scenario(name);
}
process.exit(0);
