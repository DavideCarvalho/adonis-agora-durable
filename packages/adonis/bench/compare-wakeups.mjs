/**
 * Interleaved A/B of `wakeups.mjs` (see `compare.mjs` for the method): for each dialect and scenario,
 * ROUNDS runs of the baseline (BENCH_BASE) and of this checkout, alternating which goes first, pinned
 * to BENCH_CPUS (default 4-7). Prints a markdown table of medians (min–max).
 *
 *   node bench/compare-wakeups.mjs <dialects=pg,mysql,sqlite> <scenarios=sleep,pickup,signal,idle> [rounds=5] [n=30]
 */
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const [
  dialectsArg = 'pg,mysql,sqlite',
  scenariosArg = 'sleep,pickup,signal,idle',
  roundsArg = '5',
  n = '30',
] = process.argv.slice(2);
const base = process.env.BENCH_BASE;
if (!base) throw new Error('BENCH_BASE: a built baseline checkout of packages/adonis');
const cpus = process.env.BENCH_CPUS ?? '4-7';
const rounds = Number(roundsArg);
const script = fileURLToPath(new URL('wakeups.mjs', import.meta.url));

const run = (dialect, scenario, side) => {
  const env = { ...process.env, BENCH_DIALECT: dialect, BENCH_JSON: '1' };
  if (side === 'base') env.BENCH_ROOT = base;
  else delete env.BENCH_ROOT;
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
  const v = xs.filter((x) => x != null);
  if (v.length === 0) return '—';
  const r = (x) => (Math.abs(x) >= 100 ? x.toFixed(0) : x.toFixed(1));
  return `${r(median(v))} (${r(Math.min(...v))}–${r(Math.max(...v))})`;
};

console.log(`rounds: ${rounds}, cpus: ${cpus}, n: ${n}\n`);
console.log(
  '| Dialect | Scenario | Build | push | p50 ms | p99 ms | idle SQL/min | idle CPU ms/min |',
);
console.log('| --- | --- | --- | --- | --- | --- | --- | --- |');
for (const dialect of dialectsArg.split(',')) {
  for (const scenario of scenariosArg.split(',')) {
    const results = { base: [], branch: [] };
    for (let i = 0; i < rounds; i += 1) {
      const order = i % 2 === 0 ? ['base', 'branch'] : ['branch', 'base'];
      for (const side of order) results[side].push(run(dialect, scenario, side));
    }
    for (const side of ['base', 'branch']) {
      const rs = results[side];
      console.log(
        `| ${dialect} | ${scenario} | ${side === 'base' ? '1.7 (master)' : '2.0'} | ${rs[0]?.push ? 'yes' : 'no'} | ${fmt(rs.map((r) => r.latP50))} | ${fmt(rs.map((r) => r.latP99))} | ${fmt(rs.map((r) => r.idleSqlPerMin))} | ${fmt(rs.map((r) => r.idleCpuMsPerMin))} |`,
      );
    }
  }
}
