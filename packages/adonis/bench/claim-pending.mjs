/**
 * Pending-run pickup bench, no broker: a backlog of `pending` five-localStep workflows, drained by N
 * engine processes polling `runPending`. Reports wf/s, SQL statements per workflow and poller CPU
 * per workflow.
 *
 *   pnpm exec tsc -p tsconfig.build.json
 *   node bench/claim-pending.mjs <processes=1>
 *
 * Env: BENCH_DB (postgres | mysql | sqlite, see `_db.mjs`), DURABLE_PG_URL, DURABLE_MYSQL_URL,
 * BENCH_WF (1000), BENCH_SQL_LOG=1 (statements by text), BENCH_PROF=<dir> (each poller writes a V8
 * CPU profile), BENCH_POOL (per process, 10), BENCH_PREPARED=1 (the store sends its hot statements
 * as named prepared statements, Postgres), BENCH_ROOT (another checkout's `packages/adonis`, built,
 * for an A/B). Not part of the suite.
 */
import { fork } from 'node:child_process';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { countStatements, DIALECT, openDb, resetDb } from './_db.mjs';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const { WorkflowEngine } = await dist('engine.js');
const { createDurableTables } = await dist('stores/lucid-schema.js');
const { LucidStateStore } = await dist('stores/lucid.js');

const WF = Number(process.env.BENCH_WF ?? 1000);
const POOL = Number(process.env.BENCH_POOL ?? 10);
const NAME = 'agoraclaim';

const idle = { dispatch: () => undefined };
function engineOn(db) {
  const engine = new WorkflowEngine({
    store: new LucidStateStore(db, { preparedStatements: process.env.BENCH_PREPARED === '1' }),
    runDispatcher: idle,
    reconcileMs: 60_000,
  });
  engine.register('five', '1', async (ctx) => {
    let last = 0;
    for (let i = 1; i <= 5; i += 1) last = await ctx.localStep(`s${i}`, async () => last + 1);
    return last;
  });
  return engine;
}

/** Runs not completed yet; the statement it costs is the bench's, not the engine's. */
async function remaining(db, sql) {
  const before = sql.count();
  const [row] = await db
    .from('durable_workflow_runs')
    .whereNot('status', 'completed')
    .count('* as n');
  return { n: Number(row.n), own: sql.count() - before };
}

if (process.argv[2] === '--poller') {
  const db = await openDb(NAME, POOL);
  const engine = engineOn(db);
  const sql = countStatements(db);
  process.send?.('ready');
  process.on('message', async (m) => {
    if (m !== 'go') return;
    sql.clear();
    let own = 0;
    const c0 = process.cpuUsage();
    for (;;) {
      const ran = await engine.runPending();
      if (ran.length === 0) {
        const left = await remaining(db, sql);
        own += left.own;
        if (left.n === 0) break;
        await new Promise((r) => setTimeout(r, 10));
      }
    }
    const u = process.cpuUsage(c0);
    for (const [text, n] of sql.top()) console.log(String(n).padStart(6), text);
    process.send?.({ statements: sql.count() - own, cpuMs: (u.user + u.system) / 1000 });
    await db.manager.closeAll();
    process.exit(0);
  });
} else {
  const processes = Number(process.argv[2] ?? 1);
  await resetDb(NAME);
  const db = await openDb(NAME, 4);
  await createDurableTables(db);
  const starter = engineOn(db);
  for (let i = 0; i < WF; i += 1) await starter.start('five', {}, `w${i}`);
  await db.manager.closeAll();
  const self = fileURLToPath(import.meta.url);
  // BENCH_PROF=<dir>: each poller writes a V8 CPU profile there when it exits.
  const prof = process.env.BENCH_PROF;
  const execArgv = prof
    ? [...process.execArgv, '--cpu-prof', `--cpu-prof-dir=${prof}`]
    : process.execArgv;
  const pollers = await Promise.all(
    Array.from({ length: processes }, async () => {
      const child = fork(self, ['--poller'], { env: process.env, execArgv });
      await new Promise((res) => child.once('message', res));
      return child;
    }),
  );
  const t0 = performance.now();
  const reports = await Promise.all(
    pollers.map(
      (p) =>
        new Promise((res) => {
          p.once('message', res);
          p.send('go');
        }),
    ),
  );
  const ms = performance.now() - t0;
  const check = await openDb(NAME, 1);
  const [row] = await check
    .from('durable_workflow_runs')
    .where('status', 'completed')
    .count('* as n');
  await check.manager.closeAll();
  if (Number(row.n) !== WF) throw new Error(`${row.n}/${WF} completed`);
  const sql = reports.reduce((a, r) => a + r.statements, 0);
  const cpu = reports.reduce((a, r) => a + r.cpuMs, 0);
  console.log(
    `agora claim ${DIALECT} p${processes}`,
    JSON.stringify({
      wfPerSec: Number(((WF * 1000) / ms).toFixed(1)),
      sqlPerWf: Number((sql / WF).toFixed(1)),
      cpuMsPerWf: Number((cpu / WF).toFixed(2)),
    }),
  );
  process.exit(0);
}
