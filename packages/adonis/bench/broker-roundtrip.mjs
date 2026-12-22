/**
 * Broker round trip, without a database: dispatch a step task, run it in a worker process, take its
 * result back. Isolates what the transport costs from what the store costs.
 *
 *   node bench/broker-roundtrip.mjs <bullmq|redis> [serial=400] [burst=5000]
 *
 * Env: DURABLE_REDIS_URL, BENCH_ROOT (another checkout's built `packages/adonis`).
 */
import { fork } from 'node:child_process';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = pathToFileURL(
  `${process.env.BENCH_ROOT ? resolve(process.env.BENCH_ROOT) : fileURLToPath(new URL('..', import.meta.url))}/`,
);
const dist = (path) => import(new URL(`dist/src/${path}`, root).href);
const URL_ = process.env.DURABLE_REDIS_URL ?? 'redis://127.0.0.1:6379';
const kind = process.argv[2] ?? 'redis';
const { BullMQTransport } = await dist('transports/bullmq/bullmq-transport.js');
const { createBullMQDeps } = await dist('transports/bullmq/deps.js');
const make = async (id, opts = {}) => {
  const deps =
    kind === 'redis'
      ? await (await dist('transports/redis/broker.js')).createRedisBrokerDeps(URL_)
      : await createBullMQDeps(URL_);
  return new BullMQTransport({ deps, prefix: 'rt', instanceId: id, ...opts });
};
if (process.argv[3] === '--worker') {
  const t = await make('worker', { concurrency: 16 });
  t.handle('echo', async (input) => input);
  process.send('ready');
  process.on('message', async () => {
    const { user, system } = process.cpuUsage();
    process.send({ cpuMs: (user + system) / 1000 });
    await t.close();
    process.exit(0);
  });
  process.on('disconnect', () => process.exit(1));
} else {
  const serial = Number(process.argv[3] ?? 400);
  const burst = Number(process.argv[4] ?? 5000);
  const redis = (await createBullMQDeps(URL_)).makeRedis();
  await redis.flushall();
  const worker = fork(fileURLToPath(import.meta.url), [kind, '--worker'], { env: process.env });
  await new Promise((r) => worker.once('message', r));
  const t = await make('engine');
  const waiting = new Map();
  t.onResult(async (result) => {
    waiting.get(result.seq)?.();
    waiting.delete(result.seq);
  });
  t.consumeRepliesFor('engine');
  let seq = 0;
  const call = () => {
    const n = seq++;
    const done = new Promise((r) => waiting.set(n, r));
    return t
      .dispatch({
        runId: 'r',
        seq: n,
        name: 'echo',
        stepId: `r:${n}`,
        group: 'echo',
        input: { n },
        attempt: 1,
        replyTo: 'engine',
      })
      .then(() => done);
  };
  for (let i = 0; i < 100; i += 1) await call();
  await redis.config('RESETSTAT');
  const ms = [];
  for (let i = 0; i < serial; i += 1) {
    const at = performance.now();
    await call();
    ms.push(performance.now() - at);
  }
  ms.sort((a, b) => a - b);
  const stats = await redis.info('commandstats');
  const calls = [...stats.matchAll(/calls=(\d+)/g)].reduce((a, m) => a + Number(m[1]), 0);
  const cpu0 = process.cpuUsage();
  const at = performance.now();
  await Promise.all(Array.from({ length: burst }, call));
  const took = performance.now() - at;
  const cpu = process.cpuUsage(cpu0);
  const report = new Promise((r) => worker.once('message', r));
  worker.send('stop');
  await report;
  console.log(
    `${kind} serial p50 ${ms[ms.length >> 1].toFixed(2)} ms p99 ${ms[Math.floor(ms.length * 0.99)].toFixed(2)} ms, ${(calls / serial).toFixed(1)} redis cmds/step; burst ${Math.round((burst * 1000) / took)} steps/s, engine CPU ${((cpu.user + cpu.system) / 1000 / burst).toFixed(3)} ms/step`,
  );
  await redis.flushall();
  await t.close();
  await redis.quit();
  process.exit(0);
}
