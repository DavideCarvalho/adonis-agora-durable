import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { DISPATCH_KEY, dispatchKey, type KeyedTask } from '../../../../src/dispatch-key.js';
import type { StepResult } from '../../../../src/interfaces.js';
import { BullMQTransport } from '../../../../src/transports/bullmq/bullmq-transport.js';
import {
  type BullMQDeps,
  createBullMQDeps,
  type JobLike,
  type ProcessFn,
} from '../../../../src/transports/bullmq/deps.js';
import {
  createRedisBrokerDeps,
  drainingBullMQ,
  type RedisBrokerOptions,
} from '../../../../src/transports/redis/broker.js';
import { backendUrl, uniqueRedisPrefix } from '../../../support/backends.js';

/**
 * The native Redis broker's own contract, on a real Redis: what the transport's specs (which run on
 * both brokers) take for granted. Gated on `DURABLE_REDIS_URL`.
 */
const REDIS_URL = backendUrl('DURABLE_REDIS_URL') as string;

const closers: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (closers.length)
    await closers
      .pop()?.()
      .catch(() => undefined);
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until(check: () => boolean | Promise<boolean>, ms = 10_000): Promise<void> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await check()) return;
    await sleep(10);
  }
  throw new Error('condition not met');
}

type Raw = { [command: string]: (...args: unknown[]) => Promise<unknown> };

async function setup(options: RedisBrokerOptions = {}) {
  const name = uniqueRedisPrefix('native');
  const key = (suffix: string) => `{durable:${name}}:${suffix}`;
  const deps = async (extra: RedisBrokerOptions = {}) =>
    createRedisBrokerDeps(REDIS_URL, { ...options, ...extra });
  const main = await deps();
  const queue = main.makeQueue(name);
  closers.push(() => queue.close());
  const redis = main.makeRedis() as unknown as Raw & { disconnect(): void };
  closers.push(async () => redis.disconnect());
  const worker = async (
    process: ProcessFn,
    opts: { concurrency?: number } & RedisBrokerOptions = {},
  ) => {
    const w = (await deps(opts)).makeWorker(name, process, opts);
    closers.push(() => w.close());
    return w;
  };
  /** Every key of the queue that still holds something. */
  const left = async () => {
    const keys = (await redis.keys?.(`{durable:${name}}:*`)) as string[];
    const stream = (await redis.exists?.(key('s')))
      ? ((await redis.xlen?.(key('s'))) as number)
      : 0;
    return { stream, others: keys.filter((k) => k !== key('s')).sort() };
  };
  return { name, key, deps, queue, redis, worker, left };
}

describe.skipIf(!REDIS_URL)('native Redis broker', () => {
  it('delivers every message once and leaves nothing behind', async () => {
    const env = await setup();
    const seen: number[] = [];
    await env.worker(async (job) => void seen.push(job.data as number), { concurrency: 7 });
    await Promise.all(Array.from({ length: 700 }, (_, i) => env.queue.add('n', i)));
    await until(() => seen.length === 700);
    expect(new Set(seen).size).toBe(700);
    await until(async () => (await env.left()).stream === 0);
    expect((await env.left()).others).toEqual([]);
    expect(await env.queue.getJobCounts('waiting', 'active', 'delayed')).toEqual({
      waiting: 0,
      active: 0,
      delayed: 0,
    });
  });

  it('takes what was added before any worker existed, in order', async () => {
    const env = await setup();
    for (let i = 0; i < 5; i += 1) await env.queue.add('n', i);
    const seen: unknown[] = [];
    await env.worker(async (job) => void seen.push(job.data));
    await until(() => seen.length === 5);
    expect(seen).toEqual([0, 1, 2, 3, 4]);
  });

  it('never runs more than its concurrency, and follows a change of it', async () => {
    const env = await setup();
    let running = 0;
    let peak = 0;
    let done = 0;
    const w = await env.worker(
      async () => {
        running += 1;
        peak = Math.max(peak, running);
        await sleep(15);
        running -= 1;
        done += 1;
      },
      { concurrency: 3 },
    );
    await env.queue.addBulk?.(Array.from({ length: 30 }, (_, i) => ({ name: 'n', data: i })));
    await until(() => done === 30);
    expect(peak).toBe(3);
    peak = 0;
    w.concurrency = 8;
    await env.queue.addBulk?.(Array.from({ length: 60 }, (_, i) => ({ name: 'n', data: i })));
    await until(() => done === 90);
    expect(peak).toBeGreaterThan(3);
    expect(peak).toBeLessThanOrEqual(8);
  });

  it('refuses a job id on the queue, and one just done until its dedupe TTL ends', async () => {
    const env = await setup();
    const opts = { jobId: 'a|1', deduplication: { ttl: 500 } };
    await env.queue.add('n', 1, opts);
    await env.queue.add('n', 2, opts);
    await env.queue.addBulk?.([
      { name: 'n', data: 3, opts },
      { name: 'n', data: 4, opts: { jobId: 'b' } },
    ]);
    expect(await env.queue.getJobCounts('waiting')).toEqual({ waiting: 2 });
    expect(await env.queue.getJobState?.('a|1')).toBe('waiting');
    const seen: unknown[] = [];
    await env.worker(async (job) => void seen.push(job.data));
    await until(async () => seen.length === 2 && (await env.left()).stream === 0);
    expect(seen).toEqual([1, 4]);
    expect(await env.queue.getJobState?.('a|1')).toBe('unknown');
    await env.queue.add('n', 5, opts); // within the TTL
    await env.queue.add('n', 6, { jobId: 'b' }); // no TTL: free as soon as it was done
    await until(() => seen.length === 3);
    expect(seen[2]).toBe(6);
    await sleep(600);
    await env.queue.add('n', 7, opts);
    await until(() => seen.length === 4);
    expect(seen[3]).toBe(7);
  });

  it('hands out prioritized messages most urgent first, in arrival order among equals', async () => {
    const env = await setup();
    for (const [data, priority] of [
      ['low', 900],
      ['mid-1', 500],
      ['mid-2', 500],
      ['high', 1],
    ] as const) {
      await env.queue.add('n', data, { priority });
    }
    const seen: unknown[] = [];
    await env.worker(async (job) => void seen.push(job.data));
    await until(async () => seen.length === 4 && (await env.left()).stream === 0);
    expect(seen).toEqual(['high', 'mid-1', 'mid-2', 'low']);
    expect((await env.left()).others).toEqual([env.key('n')]); // the arrival counter
  });

  it('retries with exponential backoff, then gives up and keeps the message aside', async () => {
    const env = await setup();
    const at: number[] = [];
    const failed: Array<[number | undefined, unknown, string]> = [];
    const w = await env.worker(async () => {
      at.push(Date.now());
      throw new Error('boom');
    });
    w.on('failed', (job, err) => failed.push([job?.attemptsMade, job?.data, err.message]));
    await env.queue.add('n', { x: 1 }, { attempts: 3, backoff: { delay: 100 }, jobId: 'r' });
    await until(() => failed.length === 3);
    expect(failed).toEqual([
      [1, { x: 1 }, 'boom'],
      [2, { x: 1 }, 'boom'],
      [3, { x: 1 }, 'boom'],
    ]);
    expect((at[1] as number) - (at[0] as number)).toBeGreaterThanOrEqual(95);
    expect((at[2] as number) - (at[1] as number)).toBeGreaterThanOrEqual(195);
    expect(await env.left()).toEqual({ stream: 0, others: [env.key('x')] });
    const buried = (await env.redis.xrange?.(env.key('x'), '-', '+')) as Array<[string, string[]]>;
    const dead = buried[0]?.[1];
    expect(dead).toContain('{"x":1}');
    expect(dead).toContain('boom');
    // The id is free again: a recovery can send the message anew.
    expect(await env.queue.getJobState?.('r')).toBe('unknown');
  });

  it('puts a message back when asked, without counting an attempt', async () => {
    const env = await setup();
    const seen: Array<[unknown, number | undefined]> = [];
    await env.worker(async (job: JobLike) => {
      seen.push([job.data, job.attemptsMade]);
      if (seen.length === 1) {
        await job.moveToDelayed?.(Date.now() + 80);
        throw Object.assign(new Error('moved'), { name: 'DelayedError' });
      }
    });
    await env.queue.add('n', 'x', { priority: 5, jobId: 'd' });
    await until(async () => (await env.queue.getJobCounts('delayed')).delayed === 1);
    expect(await env.queue.getJobState?.('d')).toBe('waiting');
    await until(() => seen.length === 2);
    expect(seen).toEqual([
      ['x', 0],
      ['x', 0],
    ]);
  });

  it('keeps a long message to its worker while the worker lives', async () => {
    const env = await setup({ leaseMs: 150, stalledInterval: 40 });
    let runs = 0;
    const process = async () => {
      runs += 1;
      await sleep(700);
    };
    await env.worker(process);
    await env.worker(process);
    await env.queue.add('n', 1);
    await sleep(900);
    expect(runs).toBe(1);
    expect((await env.left()).stream).toBe(0);
  });

  it('gives a silent consumer’s messages to another, and gives up on one that kills twice', async () => {
    const env = await setup({ leaseMs: 200, stalledInterval: 50 });
    // A consumer that read and vanished: nothing renews what it holds.
    const vanish = async () => {
      await until(async () => (await env.queue.getJobCounts('waiting')).waiting !== 0);
      await env.redis.xgroup?.('CREATE', env.key('s'), 'w', '0').catch(() => undefined);
      await env.redis.xreadgroup?.('GROUP', 'w', 'ghost', 'COUNT', 1, 'STREAMS', env.key('s'), '>');
    };
    await env.queue.add('n', 'once', { priority: 3 });
    await env.queue.add('n', 'twice', { jobId: 't' });
    await vanish(); // the ticket of `once`
    await vanish(); // `twice`
    // Its lease ends and a janitor (a worker at its limit) puts both back.
    await sleep(250);
    const seen: unknown[] = [];
    let block: (() => void) | undefined;
    const w = await env.worker(async (job) => {
      seen.push(job.data);
      if (job.data === 'hold') await new Promise<void>((resolve) => (block = resolve));
    });
    await until(() => seen.length === 2);
    expect(seen.sort()).toEqual(['once', 'twice']);
    // Twice in a row: given up on, and reported.
    const failed: string[] = [];
    w.on('failed', (job, err) => failed.push(`${job?.data}: ${err.message}`));
    await env.queue.add('n', 'hold');
    await until(() => block !== undefined);
    await env.queue.add('n', 'poison', { jobId: 'p' });
    await vanish();
    await until(async () => (await env.queue.getJobCounts('waiting')).waiting === 1);
    await vanish();
    await until(async () => (await env.queue.getJobCounts('waiting')).waiting === 1);
    block?.();
    await until(() => failed.length === 1);
    expect(failed).toEqual(['poison: job stalled more than allowable limit']);
    expect(seen).not.toContain('poison');
    expect(await env.queue.getJobState?.('p')).toBe('unknown');
  });

  it('closes at once when idle, and leaves no consumer behind', async () => {
    const env = await setup();
    const w = await env.worker(async () => undefined);
    await until(async () => ((await env.redis.exists?.(env.key('s'))) as number) === 1);
    await sleep(50);
    const at = Date.now();
    await w.close();
    expect(Date.now() - at).toBeLessThan(500);
    expect(await env.redis.xinfo?.('CONSUMERS', env.key('s'), 'w')).toEqual([]);
  });

  it('loses nothing across workers starting and stopping under load', async () => {
    const env = await setup();
    const seen = new Map<number, number>();
    const process: ProcessFn = async (job) => {
      await sleep(1);
      seen.set(job.data as number, (seen.get(job.data as number) ?? 0) + 1);
    };
    await env.worker(process, { concurrency: 4 });
    let sent = 0;
    const until_ = Date.now() + 1_500;
    const produce = (async () => {
      while (Date.now() < until_) {
        await env.queue.addBulk?.(Array.from({ length: 20 }, () => ({ name: 'n', data: sent++ })));
        await sleep(2);
      }
    })();
    while (Date.now() < until_) {
      const w = await env.worker(process, { concurrency: 8 });
      await sleep(30);
      await w.close();
    }
    await produce;
    await until(() => seen.size === sent);
    // A clean stop hands back what it was given: well before any lease ends, and nothing runs twice.
    expect([...seen.values()].every((n) => n === 1)).toBe(true);
  });

  it('starts over when Redis is flushed under it', async () => {
    const env = await setup();
    const seen: unknown[] = [];
    await env.worker(async (job) => void seen.push(job.data));
    await env.queue.add('n', 1);
    await until(() => seen.length === 1);
    await env.redis.del?.(env.key('s'));
    await env.queue.add('n', 2);
    await until(() => seen.length === 2, 5_000);
  });

  it('reconnects and goes on after its connections are cut', async () => {
    const env = await setup();
    const seen: unknown[] = [];
    await env.worker(async (job) => void seen.push(job.data));
    await env.queue.add('n', 1);
    await until(() => seen.length === 1);
    const list = (await env.redis.client?.('LIST')) as string;
    for (const line of list.split('\n')) {
      if (!line.includes('cmd=xreadgroup')) continue;
      await env.redis.client?.('KILL', 'ID', /id=(\d+)/.exec(line)?.[1]).catch(() => undefined);
    }
    await env.queue.add('n', 2);
    await until(() => seen.length === 2, 5_000);
  });
});

describe.skipIf(!REDIS_URL)('transport on the native broker', () => {
  const task = (group: string, seq = 1) => ({
    runId: 'r',
    seq,
    name: group,
    stepId: `r:${seq}`,
    group,
    input: { seq },
    attempt: 1,
  });
  const make = (deps: BullMQDeps, prefix: string, instanceId: string) => {
    const t = new BullMQTransport({ deps, prefix, instanceId });
    closers.push(() => t.close());
    return t;
  };

  it('runs a step again after its worker process is killed mid-step', async () => {
    const prefix = uniqueRedisPrefix('native-kill');
    const opts = { leaseMs: 400, stalledInterval: 100 };
    const engine = make(await createRedisBrokerDeps(REDIS_URL, opts), prefix, 'engine');
    const results: StepResult[] = [];
    engine.onResult(async (result) => void results.push(result));
    const child = fork(
      fileURLToPath(new URL('../../../support/lost-step-worker.ts', import.meta.url)),
      [],
      {
        execArgv: ['--import', './test/support/register-diagnostics-node.mjs'],
        env: {
          ...process.env,
          LOST_STEP_WORKER: JSON.stringify({
            redisUrl: REDIS_URL,
            prefix,
            instanceId: 'doomed',
            step: 'kill.me',
            broker: 'redis',
          }),
        },
      },
    );
    const started = new Promise<void>((resolve) =>
      child.on('message', (m) => (m as { started?: boolean }).started && resolve()),
    );
    await engine.dispatch(task('kill.me'));
    await started;
    child.kill('SIGKILL');
    make(await createRedisBrokerDeps(REDIS_URL, opts), prefix, 'survivor').handle(
      'kill.me',
      async () => 'done',
    );
    await until(() => results.length === 1);
    expect(results[0]).toMatchObject({ status: 'completed', output: 'done' });
  }, 30_000);

  it('tells the lost-step recovery whether a dispatch is still held', async () => {
    const prefix = uniqueRedisPrefix('native-held');
    const engine = make(await createRedisBrokerDeps(REDIS_URL), prefix, 'engine');
    const key = dispatchKey('r:1', 1, new Date(1_000));
    const probe = { key, group: 'hold.me' } as Parameters<typeof engine.inspectDispatch>[0];
    await engine.dispatch({ ...task('hold.me'), [DISPATCH_KEY]: key } as KeyedTask);
    expect((await engine.inspectDispatch(probe)).state).toBe('held');
    let open!: () => void;
    const gate = new Promise<void>((resolve) => (open = resolve));
    let running = false;
    make(await createRedisBrokerDeps(REDIS_URL), prefix, 'worker').handle('hold.me', async () => {
      running = true;
      await gate;
    });
    await until(() => running);
    expect((await engine.inspectDispatch(probe)).state).toBe('held');
    open();
    await until(async () => (await engine.inspectDispatch(probe)).state === 'gone');
  });

  it('drains BullMQ: a 1.x engine’s step runs, and its result reaches the fleet', async () => {
    const prefix = uniqueRedisPrefix('native-drain');
    // A process still on BullMQ sends a step and dies before it finishes.
    const old = make(await createBullMQDeps(REDIS_URL), prefix, 'old');
    await old.dispatch(task('move.me', 1));
    const both = async () =>
      drainingBullMQ(await createRedisBrokerDeps(REDIS_URL), await createBullMQDeps(REDIS_URL));
    const engine = make(await both(), prefix, 'new-engine');
    const seqs: number[] = [];
    engine.onResult(async (result) => void seqs.push(result.seq));
    make(await both(), prefix, 'new-worker').handle('move.me', async () => 'ok');
    await engine.dispatch(task('move.me', 2));
    // And a worker still on BullMQ answers on the queue the new engine drains.
    await old.dispatch(task('old.step', 3));
    make(await createBullMQDeps(REDIS_URL), prefix, 'old-worker').handle('old.step', async () => 1);
    await until(() => seqs.length === 3);
    expect(seqs.sort()).toEqual([1, 2, 3]);
  });

  it('answers a 1.x engine where it listens, when only the workers are upgraded', async () => {
    const prefix = uniqueRedisPrefix('native-workers-first');
    const old = make(await createBullMQDeps(REDIS_URL), prefix, 'old-engine');
    const results: StepResult[] = [];
    old.onResult(async (result) => void results.push(result));
    old.consumeRepliesFor('old-engine');
    make(
      drainingBullMQ(await createRedisBrokerDeps(REDIS_URL), await createBullMQDeps(REDIS_URL)),
      prefix,
      'new-worker',
    ).handle('move.me', async (input) => input);
    await old.dispatch({ ...task('move.me', 1), replyTo: 'old-engine' });
    await old.dispatch(task('move.me', 2));
    await until(() => results.length === 2);
    expect(results.map((r) => r.output)).toEqual(expect.arrayContaining([{ seq: 1 }, { seq: 2 }]));
  });
});
