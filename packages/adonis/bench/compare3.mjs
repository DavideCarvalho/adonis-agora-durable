/**
 * Interleaved comparison of several builds (see `compare.mjs` for the method): every round runs each
 * build once, rotating the order, pinned to BENCH_CPUS (default 0-3); prints medians (min–max).
 *
 *   BENCH_SIDES="master=/path/a,pre=/path/b,post=" node bench/compare3.mjs prim <dialects> <scenarios> [rounds=5] [n=200]
 *   BENCH_SIDES=... node bench/compare3.mjs dispatched <dialects> [rounds=5] [wf=300]
 *   BENCH_SIDES=... node bench/compare3.mjs wake <dialects> <scenarios> [rounds=5] [n=30]
 *
 * A side's path is a built checkout of `packages/adonis` (empty: this checkout). `prim` runs
 * `primitives.mjs` (BENCH_MODE=serial for one run at a time); `dispatched` runs
 * `dispatched-steps.mjs 1 4` (BullMQ, 4 step workers) with BENCH_DB per dialect.
 */
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const [kind, dialectsArg, ...rest] = process.argv.slice(2);
const sides = (process.env.BENCH_SIDES ?? '')
  .split(',')
  .filter(Boolean)
  .map((s) => {
    const [label, path = ''] = s.split('=');
    return { label, path };
  });
if (sides.length === 0) throw new Error('BENCH_SIDES="label=path,…"');
const cpus = process.env.BENCH_CPUS ?? '0-3';
const here = (f) => fileURLToPath(new URL(f, import.meta.url));
const serial = process.env.BENCH_MODE === 'serial';

const median = (xs) => {
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};
const fmt = (xs) => {
  const v = xs.filter((x) => x != null && Number.isFinite(x));
  if (v.length === 0) return '—';
  const r = (x) =>
    Math.abs(x) >= 100 ? x.toFixed(0) : Math.abs(x) >= 10 ? x.toFixed(1) : x.toFixed(2);
  return `${r(median(v))} (${r(Math.min(...v))}–${r(Math.max(...v))})`;
};

function exec(side, script, args, env) {
  const full = { ...process.env, ...env };
  if (side.path) full.BENCH_ROOT = side.path;
  else delete full.BENCH_ROOT;
  const out = execFileSync('taskset', ['-c', cpus, process.execPath, here(script), ...args], {
    env: full,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
    timeout: 600_000,
  });
  const line = out
    .trim()
    .split('\n')
    .reverse()
    .find((l) => l.includes('{'));
  return JSON.parse(line.slice(line.indexOf('{')));
}

function table(cases, metrics, runCase) {
  const rounds = Number(process.env.BENCH_ROUNDS ?? 5);
  console.log(`| Case | Build | ${metrics.join(' | ')} |`);
  console.log(`| --- | --- | ${metrics.map(() => '---').join(' | ')} |`);
  for (const c of cases) {
    const results = new Map(sides.map((s) => [s.label, []]));
    for (let i = 0; i < rounds; i += 1) {
      const order = sides.map((_, k) => sides[(k + i) % sides.length]);
      for (const side of order) results.get(side.label).push(runCase(side, c));
    }
    for (const side of sides) {
      const rs = results.get(side.label);
      console.log(
        `| ${c.label} | ${side.label} | ${metrics.map((m) => fmt(rs.map((r) => r[m]))).join(' | ')} |`,
      );
    }
  }
}

const dialects = (dialectsArg ?? 'pg,mysql,sqlite').split(',');
if (kind === 'prim') {
  const [scenariosArg = 'start,local', roundsArg, n = serial ? '60' : '200'] = rest;
  if (roundsArg) process.env.BENCH_ROUNDS = roundsArg;
  const cases = dialects.flatMap((d) =>
    scenariosArg.split(',').map((s) => ({ label: `${d} ${s}`, dialect: d, scenario: s })),
  );
  const metrics = ['wfPerSec', 'sqlPerWf', 'cpuMsPerWf', 'wfP50', 'wfP99', 'gapP50', 'gapP99'];
  console.log(`prim, ${serial ? 'serial' : 'throughput'}, cpus ${cpus}\n`);
  table(cases, metrics, (side, c) =>
    exec(side, 'primitives.mjs', [c.scenario, n], {
      BENCH_DIALECT: c.dialect,
      BENCH_JSON: '1',
      ...(serial ? { BENCH_CONC: '1', BENCH_WAIT: '1' } : {}),
    }),
  );
} else if (kind === 'dispatched') {
  const [roundsArg, wf = '300'] = rest;
  if (roundsArg) process.env.BENCH_ROUNDS = roundsArg;
  const db = { pg: 'postgres', mysql: 'mysql', sqlite: 'sqlite' };
  const cases = dialects.map((d) => ({ label: `${d} dispatched`, dialect: d }));
  console.log(
    `dispatched (BullMQ, 1 engine, 4 workers, ${wf} five-step workflows), cpus ${cpus}\n`,
  );
  table(
    cases,
    [
      'wfPerSec',
      'sqlPerStep',
      'redisCmdsPerStep',
      'engineCpuMsPerWf',
      'wfP50',
      'wfP99',
      'stepP50',
      'stepP99',
    ],
    (side, c) => {
      const r = exec(side, 'dispatched-steps.mjs', ['1', '4'], {
        BENCH_DB: db[c.dialect],
        BENCH_WF: wf,
      });
      return {
        ...r,
        wfP50: r.workflowMs?.p50,
        wfP99: r.workflowMs?.p99,
        stepP50: r.stepMs?.p50,
        stepP99: r.stepMs?.p99,
      };
    },
  );
} else if (kind === 'wake') {
  // `wakeups.mjs`: <scenarios> as `sleep,pickup,idle`; BENCH_PUSH=1 passes through.
  const [scenariosArg = 'sleep,pickup,idle', roundsArg, n = '30'] = rest;
  if (roundsArg) process.env.BENCH_ROUNDS = roundsArg;
  const cases = dialects.flatMap((d) =>
    scenariosArg.split(',').map((s) => ({ label: `${d} ${s}`, dialect: d, scenario: s })),
  );
  console.log(`wake (real worker loop, 1 s tick), cpus ${cpus}\n`);
  table(cases, ['latP50', 'latP99', 'idleSqlPerMin', 'idleCpuMsPerMin'], (side, c) =>
    exec(side, 'wakeups.mjs', [c.scenario, n], { BENCH_DIALECT: c.dialect, BENCH_JSON: '1' }),
  );
} else {
  throw new Error('kind: prim | dispatched | wake');
}
