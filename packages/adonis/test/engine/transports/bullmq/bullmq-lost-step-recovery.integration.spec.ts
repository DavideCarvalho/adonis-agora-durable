import { type ChildProcess, fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import {
  afterAll,
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  type MockInstance,
  vi,
} from 'vitest';
import { WorkflowEngine } from '../../../../src/engine.js';
import type { StateStore } from '../../../../src/interfaces.js';
import { LucidStateStore } from '../../../../src/stores/lucid.js';
import { startRun } from '../../../../src/test-helpers.js';
import { InMemoryStateStore } from '../../../../src/testing/in-memory-state-store.js';
import { BullMQTransport } from '../../../../src/transports/bullmq/bullmq-transport.js';
import { createBullMQDeps } from '../../../../src/transports/bullmq/deps.js';
import { tasksName } from '../../../../src/transports/bullmq/naming.js';
import {
  backendUrl,
  dbBackends,
  deleteRedisKeys,
  uniqueRedisPrefix,
} from '../../../support/backends.js';

/**
 * The lost-step recovery over a real Redis and real BullMQ workers — the production incident: Redis
 * hit `maxmemory` and lost in-flight task jobs, and their runs sat on a `pending` step for 12 days.
 *
 * The recovery window is lowered to 4 s here (the default is 10 min); workers beat every second.
 * - a job evicted from Redis while its worker process is SIGKILLed is re-dispatched once, after the
 *   window, and a fresh worker completes the run;
 * - a job evicted while its worker is alive is NOT re-dispatched: the worker keeps beating, finishes
 *   the step, and its result completes the run;
 * - a long step that never calls `log.heartbeat()` is not re-dispatched, however long it runs.
 */
const REDIS_URL = backendUrl('DURABLE_REDIS_URL');
const WORKER = fileURLToPath(new URL('../../../support/lost-step-worker.ts', import.meta.url));
const REGISTER = fileURLToPath(
  new URL('../../../support/register-diagnostics-node.mjs', import.meta.url),
);
const STEP = 'lost.slow';
const WINDOW_MS = 4_000;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(cond: () => Promise<boolean> | boolean, label: string, budgetMs = 30_000) {
  const deadline = Date.now() + budgetMs;
  while (!(await cond())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await sleep(50);
  }
}

type StoreFactory = () => Promise<{ store: StateStore; close: () => Promise<void> }>;
const stores: Array<{ name: string; makeStore: StoreFactory }> = [
  {
    name: 'InMemoryStateStore',
    makeStore: async () => ({ store: new InMemoryStateStore(), close: async () => {} }),
  },
  ...dbBackends()
    .filter((b) => b.name === 'postgres')
    .map(({ makeStoreDb }) => ({
      name: 'LucidStateStore on postgres',
      makeStore: async () => {
        const db = await makeStoreDb();
        return { store: new LucidStateStore(db), close: () => db.manager.closeAll() };
      },
    })),
];

describe.skipIf(!REDIS_URL)('lost-step recovery over real BullMQ', () => {
  const redis = REDIS_URL ? new Redis(REDIS_URL) : undefined;
  const cleanups: Array<() => Promise<unknown>> = [];
  let prefix = '';
  let warn: MockInstance<typeof console.warn>;

  beforeEach(() => {
    prefix = uniqueRedisPrefix('dlost');
    warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  });
  afterEach(async () => {
    for (const c of cleanups.splice(0).reverse()) await c().catch(() => {});
    if (redis) {
      await deleteRedisKeys(redis, prefix);
      await deleteRedisKeys(redis, `bull:${prefix}`);
    }
    warn.mockRestore();
  });
  afterAll(async () => {
    await redis?.quit();
  });

  const recoveries = () =>
    warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('recovered lost step'));

  async function transport(instanceId: string): Promise<BullMQTransport> {
    const t = new BullMQTransport({
      deps: await createBullMQDeps(REDIS_URL),
      prefix,
      instanceId,
    });
    cleanups.push(() => t.close());
    return t;
  }

  /** An engine with the window lowered, and the worker loop's timer pass ticking. */
  async function engineOn(store: StateStore): Promise<WorkflowEngine> {
    const engine = new WorkflowEngine({
      store,
      transports: [{ id: 'bullmq', transport: await transport('engine') }],
      lostStepRecoveryMs: WINDOW_MS,
      reconcileMs: 300,
      heartbeatPersistThrottleMs: 0,
    });
    engine.register('wf', '1', async (ctx) => ctx.step(STEP, { n: 1 }));
    const tick = setInterval(() => void engine.resumeDueTimers().catch(() => {}), 200);
    cleanups.push(async () => {
      clearInterval(tick);
      await engine.drain();
    });
    return engine;
  }

  /** The task queue's active job id (the step's job, while a worker holds it). */
  async function activeJobId(): Promise<string> {
    const queue = new Queue(tasksName(prefix, STEP), { connection: { url: REDIS_URL } as never });
    cleanups.push(() => queue.close());
    let id: string | undefined;
    await until(async () => {
      id = (await queue.getJobs(['active']))[0]?.id;
      return id !== undefined;
    }, 'an active job');
    return id as string;
  }

  /** What an eviction leaves: the job's hash, lock and list entries gone from Redis. */
  async function evict(jobId: string): Promise<void> {
    const base = `bull:${tasksName(prefix, STEP)}`;
    for (const list of ['active', 'wait', 'paused']) await redis?.lrem(`${base}:${list}`, 0, jobId);
    await redis?.del(`${base}:${jobId}`, `${base}:${jobId}:lock`);
    const queue = new Queue(tasksName(prefix, STEP), { connection: { url: REDIS_URL } as never });
    cleanups.push(() => queue.close());
    expect(await queue.getJobState(jobId)).toBe('unknown');
  }

  function forkWorker(instanceId: string): { proc: ChildProcess; started: Promise<void> } {
    const proc = fork(WORKER, [], {
      execArgv: ['--import', REGISTER],
      env: {
        ...process.env,
        LOST_STEP_WORKER: JSON.stringify({ redisUrl: REDIS_URL, prefix, instanceId, step: STEP }),
      },
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    });
    cleanups.push(async () => {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGKILL');
    });
    const started = new Promise<void>((resolve) => {
      proc.on('message', (m) => {
        if ((m as { started?: boolean }).started) resolve();
      });
    });
    return { proc, started };
  }

  for (const { name, makeStore } of stores) {
    describe(name, () => {
      it('a job evicted from Redis mid-step, with its worker process killed: re-dispatched once after the window, and the run completes', async () => {
        const { store, close } = await makeStore();
        cleanups.push(close);
        const engine = await engineOn(store);
        const child = forkWorker('worker-killed');
        await startRun(engine, 'wf', {}, 'run1');
        await child.started;
        const jobId = await activeJobId();
        // Let it run (and beat) for a moment, then the OOM: the pod dies and Redis drops its job.
        await sleep(1_500);
        child.proc.kill('SIGKILL');
        await evict(jobId);
        const lostAt = Date.now();
        // A fresh worker comes up.
        const fresh = await transport('worker-fresh');
        const ran: number[] = [];
        fresh.handle(STEP, async (_input) => {
          ran.push(Date.now());
          return { by: 'worker-fresh' };
        });
        await until(async () => (await store.getRun('run1'))?.status === 'completed', 'the run');
        expect((await store.getRun('run1'))?.output).toEqual({ by: 'worker-fresh' });
        expect(ran).toHaveLength(1);
        // Not before the window: the last beat landed just before the kill.
        expect((ran[0] as number) - lostAt).toBeGreaterThan(WINDOW_MS - 2_000);
        const cp = await store.getCheckpoint('run1', 0);
        expect(cp).toMatchObject({ status: 'completed', attempts: 2 });
        expect(recoveries()).toHaveLength(1);
        expect(recoveries()[0]).toMatch(/no longer in Redis/);
      }, 60_000);

      it('a job evicted while its worker is alive is not re-dispatched: the worker finishes and its result completes the run', async () => {
        const { store, close } = await makeStore();
        cleanups.push(close);
        const engine = await engineOn(store);
        const worker = await transport('worker-alive');
        let calls = 0;
        worker.handle(STEP, async () => {
          calls += 1;
          // Twice the window, and never a `log.heartbeat()`.
          await sleep(WINDOW_MS * 2);
          return 'finished by the original worker';
        });
        await startRun(engine, 'wf', {}, 'run1');
        await evict(await activeJobId());
        await until(
          async () => (await store.getRun('run1'))?.status === 'completed',
          'the run',
          40_000,
        );
        expect((await store.getRun('run1'))?.output).toBe('finished by the original worker');
        expect(calls).toBe(1);
        expect((await store.getCheckpoint('run1', 0))?.attempts).toBe(1);
        expect(recoveries()).toEqual([]);
      }, 60_000);

      it('a long step that never calls `log.heartbeat()` keeps beating and is never re-dispatched', async () => {
        const { store, close } = await makeStore();
        cleanups.push(close);
        const engine = await engineOn(store);
        const worker = await transport('worker-long');
        let calls = 0;
        worker.handle(STEP, async () => {
          calls += 1;
          await sleep(WINDOW_MS * 2.5);
          return 'long';
        });
        await startRun(engine, 'wf', {}, 'run1');
        await until(
          async () => (await store.getRun('run1'))?.status === 'completed',
          'the run',
          40_000,
        );
        expect(calls).toBe(1);
        const cp = await store.getCheckpoint('run1', 0);
        expect(cp?.attempts).toBe(1);
        expect(recoveries()).toEqual([]);
      }, 60_000);
    });
  }

  it('inspectDispatch: held while queued or active, gone once evicted', async () => {
    const engineSide = await transport('engine-probe');
    const probe = {
      runId: 'p1',
      seq: 0,
      stepId: 'p1:0',
      name: STEP,
      group: STEP,
      attempt: 1,
      key: 'p1:0|1|123',
    };
    const { DISPATCH_KEY } = await import('../../../../src/dispatch-key.js');
    await engineSide.dispatch({
      runId: 'p1',
      seq: 0,
      name: STEP,
      stepId: 'p1:0',
      group: STEP,
      input: {},
      attempt: 1,
      [DISPATCH_KEY]: probe.key,
    } as never);
    expect(await engineSide.inspectDispatch(probe)).toMatchObject({ state: 'held' });
    const id = `task-${probe.key.replaceAll(':', '%3A')}`;
    const base = `bull:${tasksName(prefix, STEP)}`;
    await redis?.lrem(`${base}:wait`, 0, id);
    await redis?.del(`${base}:${id}`);
    expect(await engineSide.inspectDispatch(probe)).toMatchObject({ state: 'gone' });
  });
});
