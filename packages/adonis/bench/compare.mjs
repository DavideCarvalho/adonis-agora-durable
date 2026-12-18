/**
 * Interleaved A/B of `primitives.mjs`: for each dialect and scenario, run the baseline (BENCH_BASE, a
 * built checkout's `packages/adonis`) and this checkout alternately, ROUNDS times each, pinned to the
 * CPUs in BENCH_CPUS (default 4-7) with `taskset`, and print a markdown table of medians with the
 * spread (min–max) per metric. Interleaving spreads the box's background load over both sides.
 *
 *   node bench/compare.mjs <dialects=pg,mysql,sqlite> <scenarios=start,local> [rounds=5] [n=300]
 *
 * Env: BENCH_BASE (required), BENCH_CPUS, BENCH_MODE (throughput | serial: one run at a time,
 * `BENCH_CONC=1 BENCH_WAIT=1`, for per-run latency), plus everything `primitives.mjs` reads.
 */
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const [dialectsArg = 'pg,mysql,sqlite', scenariosArg = 'start,local', roundsArg = '5', nArg] =
  process.argv.slice(2);
const base = process.env.BENCH_BASE;
if (!base) throw new Error('BENCH_BASE: a built baseline checkout of packages/adonis');
const cpus = process.env.BENCH_CPUS ?? '4-7';
const mode = process.env.BENCH_MODE ?? 'throughput';
const rounds = Number(roundsArg);
const script = fileURLToPath(new URL('primitives.mjs', import.meta.url));
const METRICS = [
  'wfPerSec',
  'sqlPerWf',
  'cpuMsPerWf',
  'wfP50',
  'wfP99',
  'gapP50',
  'gapP99',
  'heapKbPerWf',
  'loopDelayP99Ms',
];

const run = (dialect, scenario, side) => {
  const env = {
    ...process.env,
    BENCH_DIALECT: dialect,
    BENCH_JSON: '1',
    ...(side === 'base' ? { BENCH_ROOT: base } : { BENCH_ROOT: '' }),
    ...(mode === 'serial' ? { BENCH_CONC: '1', BENCH_WAIT: '1' } : {}),
  };
  if (side !== 'base') delete env.BENCH_ROOT;
  const n = nArg ?? (mode === 'serial' ? '100' : '300');
  const out = execFileSync('taskset', ['-c', cpus, process.execPath, script, scenario, n], {
    env,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
    timeout: 300_000,
  });
  return JSON.parse(out.trim().split('\n').at(-1));
};

const median = (xs) => {
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};
const fmt = (xs) => {
  const vals = xs.filter((x) => x != null);
  if (vals.length === 0) return '—';
  const r = (x) =>
    Math.abs(x) >= 100 ? x.toFixed(0) : Math.abs(x) >= 10 ? x.toFixed(1) : x.toFixed(2);
  return `${r(median(vals))} (${r(Math.min(...vals))}–${r(Math.max(...vals))})`;
};

console.log(`mode: ${mode}, rounds: ${rounds}, cpus: ${cpus}\n`);
console.log(`| Dialect | Scenario | Build | ${METRICS.join(' | ')} |`);
console.log(`| --- | --- | --- | ${METRICS.map(() => '---').join(' | ')} |`);
for (const dialect of dialectsArg.split(',')) {
  for (const scenario of scenariosArg.split(',')) {
    const results = { base: [], branch: [] };
    for (let i = 0; i < rounds; i += 1) {
      // Alternate which side goes first, so neither always runs on a warmer database.
      const order = i % 2 === 0 ? ['base', 'branch'] : ['branch', 'base'];
      for (const side of order) results[side].push(run(dialect, scenario, side));
    }
    for (const side of ['base', 'branch']) {
      const cells = METRICS.map((m) => fmt(results[side].map((r) => r[m])));
      console.log(
        `| ${dialect} | ${scenario} | ${side === 'base' ? '1.7 (master)' : '2.0'} | ${cells.join(' | ')} |`,
      );
    }
  }
}
