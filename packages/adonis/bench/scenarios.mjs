/**
 * Primitive scenarios, no broker: one engine process on a real database (Lucid store), runs driven by
 * the default in-process dispatcher. Each scenario starts BENCH_WF runs and reports wf/s, SQL
 * statements per workflow, engine CPU per workflow, per-workflow latency percentiles, the event-loop
 * delay p99 and the peak heap.
 *
 *   pnpm exec tsc -p tsconfig.build.json
 *   node bench/scenarios.mjs [scenario=all|signal|sleep|child|fan]
 *
 *   signal  each run waits on a signal, then the bench sends it
 *   sleep   each run sleeps three times (1 ms); the bench drives the timers
 *   child   each run awaits two child runs in turn
 *   fan     each run fans out to ten child runs with ctx.all
 *
 * Env: BENCH_DB (postgres | mysql | sqlite, see `_db.mjs`), DURABLE_PG_URL, DURABLE_MYSQL_URL,
 * BENCH_WF (200), BENCH_POOL (10), BENCH_ROOT (another checkout's `packages/adonis`, built: an A/B),
 * BENCH_SQL_LOG=1 (statements by text, most frequent first). Not part of the suite.
 */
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

const WF = Number(process.env.BENCH_WF ?? 200);
const POOL = Number(process.env.BENCH_POOL ?? 10);
const NAME = 'agorascenarios';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function fresh() {
  await resetDb(NAME);
  const db = await openDb(NAME, POOL);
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

async function waitAll(db, workflow, n, tick) {
  const deadline = Date.now() + 10 * 60_000;
  for (;;) {
    const [row] = await db
      .from('durable_workflow_runs')
      .where('workflow', workflow)
      .select(
        db.raw(`sum(case when status = 'completed' then 1 else 0 end) as n`),
        db.raw(`sum(case when status in ('failed','dead','cancelled') then 1 else 0 end) as bad`),
      );
    if (Number(row.bad) > 0) throw new Error(`${row.bad} ${workflow} runs failed`);
    if (Number(row.n) >= n) return;
    if (Date.now() > deadline) throw new Error(`timed out at ${row.n}/${n}`);
    if (tick) await tick();
    await sleep(5);
  }
}

async function scenario(name) {
  const { db, engine } = await fresh();
  const sql = countStatements(db);
  const ids = Array.from({ length: WF }, (_, i) => `${name}-${i}`);
  sql.clear();
  const meter = processMeter();
  const t0 = performance.now();
  // The bench polls for completion on a connection of its own, which is not counted.
  const poller = await openDb(NAME, 1);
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
  await waitAll(poller, name, WF, tick);
  await engine.drain(10_000).catch(() => undefined);
  const ms = performance.now() - t0;
  const measured = meter.stop();
  const engineStatements = sql.count();
  const { workflowMs } = await latencies(poller, [name]);
  await poller.manager.closeAll();
  const out = {
    wfPerSec: Number(((WF * 1000) / ms).toFixed(1)),
    sqlPerWf: Number((engineStatements / WF).toFixed(2)),
    cpuMsPerWf: Number((measured.cpuMs / WF).toFixed(2)),
    workflowMs,
    loopP99Ms: measured.loopP99Ms,
    heapPeakMb: measured.heapPeakMb,
  };
  console.log(`agora scenario ${DIALECT} ${name}`, JSON.stringify(out));
  for (const [text, n] of sql.top(30)) console.log(String(n).padStart(6), text);
  await db.manager.closeAll();
}

const which = process.argv[2] ?? 'all';
for (const name of which === 'all' ? ['signal', 'sleep', 'child', 'fan'] : [which]) {
  await scenario(name);
}
process.exit(0);
