/**
 * Shared bench measurements: latency percentiles, an event-loop delay monitor, CPU and heap of the
 * current process. Imported by the bench scripts; not part of the suite.
 */
import { monitorEventLoopDelay } from 'node:perf_hooks';

/** `{ p50, p90, p99, max }` of `values` (ms), rounded to 0.01. */
export function percentiles(values) {
  if (values.length === 0) return {};
  const v = [...values].sort((a, b) => a - b);
  const at = (q) => v[Math.min(v.length - 1, Math.floor(q * v.length))];
  const r = (x) => Number(x.toFixed(2));
  return { p50: r(at(0.5)), p90: r(at(0.9)), p99: r(at(0.99)), max: r(v[v.length - 1]) };
}

/**
 * Start measuring this process: CPU time, the event loop's delay (p99, ms) and the heap. `stop()`
 * resolves `{ cpuMs, loopP99Ms, loopMaxMs, heapMb, rssMb }` since the start.
 */
export function processMeter() {
  const loop = monitorEventLoopDelay({ resolution: 10 });
  loop.enable();
  const c0 = process.cpuUsage();
  let heapPeak = process.memoryUsage().heapUsed;
  const sampler = setInterval(() => {
    heapPeak = Math.max(heapPeak, process.memoryUsage().heapUsed);
  }, 100);
  sampler.unref();
  return {
    stop() {
      loop.disable();
      clearInterval(sampler);
      const u = process.cpuUsage(c0);
      const m = process.memoryUsage();
      return {
        cpuMs: (u.user + u.system) / 1000,
        loopP99Ms: Number((loop.percentile(99) / 1e6).toFixed(2)),
        loopMaxMs: Number((loop.max / 1e6).toFixed(2)),
        heapPeakMb: Number((Math.max(heapPeak, m.heapUsed) / 2 ** 20).toFixed(1)),
        rssMb: Number((m.rss / 2 ** 20).toFixed(1)),
      };
    },
  };
}

/**
 * Per-workflow latency (created → last update of a completed run) and per-step cycle time (between
 * consecutive steps' `enqueued_at`, the last one to the run's end) of the runs of `workflows`, read
 * from the store's tables.
 */
export async function latencies(db, workflows) {
  const runs = await db
    .from('durable_workflow_runs')
    .whereIn('workflow', workflows)
    .where('status', 'completed')
    .select('id', 'created_at', 'updated_at');
  const ends = new Map(runs.map((r) => [r.id, Number(r.updated_at)]));
  const wf = runs.map((r) => Number(r.updated_at) - Number(r.created_at));
  const cps = await db
    .from('durable_step_checkpoints')
    .whereIn(
      'run_id',
      runs.map((r) => r.id),
    )
    .where('seq', '>=', 0)
    .select('run_id', 'seq', 'enqueued_at')
    .orderBy('run_id')
    .orderBy('seq');
  const byRun = new Map();
  for (const c of cps) {
    const list = byRun.get(c.run_id) ?? [];
    list.push(Number(c.enqueued_at));
    byRun.set(c.run_id, list);
  }
  const steps = [];
  for (const [id, list] of byRun) {
    for (let i = 0; i < list.length; i += 1) {
      const next = i + 1 < list.length ? list[i + 1] : ends.get(id);
      if (next !== undefined) steps.push(next - list[i]);
    }
  }
  return { workflowMs: percentiles(wf), stepMs: percentiles(steps) };
}
