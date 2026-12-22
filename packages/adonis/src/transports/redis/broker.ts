import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import {
  type BullMQDeps,
  createRedisFactory,
  DEFAULT_DRAIN_DELAY_SECONDS,
  type JobLike,
  type ProcessFn,
  type QueueLike,
  type RedisLike,
  type WorkerLike,
  workerConcurrency,
} from '../bullmq/deps.js';
import * as scripts from './scripts.js';

/**
 * The native Redis broker: the queues of `transports.redis()`, on Redis Streams.
 *
 * A dispatched step crosses three queues' worth of broker work (the task, its result, and both
 * acknowledgements). On BullMQ that is ~100 Redis commands, because each job is a hash moved between
 * lists by Lua scripts that also keep locks, events and metrics. Here a message is one stream entry,
 * pushed by Redis straight to a blocked reader, and dropped when it is acknowledged.
 *
 * Keys of queue `Q` (all under one hash tag, `{durable:Q}`):
 * - `:s` the stream, read by the consumer group `w`. The group's pending list is the set of active
 *   messages, and an entry's idle time there is its lease.
 * - `:j:<id>` a job id on the queue (`q`), or done and still refused for its dedupe TTL (`d`).
 * - `:z` delayed messages by due time.
 * - `:p`, `:n`, `:b` prioritized messages, their arrival counter, and the ones handed out (by ticket).
 * - `:x` the last ~1000 messages given up on, for a day.
 *
 * Delivery is at least once, like BullMQ's: a consumer that goes silent for a lease loses its
 * messages, which go back on the queue, and a message that does so more than {@link MAX_STALLS} times is given up on.
 */

const GROUP = 'w';
/** Default time a silent consumer keeps its messages. It renews them every third of it. */
const DEFAULT_LEASE_MS = 30_000;
/** Default time between two looks for silent consumers' messages. */
const DEFAULT_STALLED_INTERVAL_MS = 30_000;
/** How many times a message may outlive its consumer before it is given up on (BullMQ's default). */
const MAX_STALLS = 1;
/** Consumers' names holding nothing are forgotten after this long. */
const CONSUMER_IDLE_MS = 60 * 60_000;
const FORGET_EVERY_MS = 10 * 60_000;
const DEAD_RETENTION_MS = 24 * 60 * 60_000;
/** Most messages one script call carries (Lua's `unpack` and a script's run time bound it). */
const SCRIPT_BATCH = 250;
/** Beyond `BLOCK`, how long a read may stay unanswered before its connection is presumed dead. */
const READ_GRACE_MS = 10_000;
const READ_RETRY_MS = 1_000;

interface JobOpts {
  jobId?: string;
  priority?: number;
  attempts?: number;
  backoff?: { type?: string; delay?: number };
  deduplication?: { ttl?: number };
}

/** What a message keeps of its options: attempts, backoff delay, dedupe TTL, priority. */
interface StoredOpts {
  a?: number;
  b?: number;
  t?: number;
  p?: number;
}

type Fields = Record<string, string>;

/** The ioredis surface the broker uses. */
interface Client {
  status: string;
  on(event: string, listener: (...args: unknown[]) => void): unknown;
  defineCommand(name: string, def: { numberOfKeys: number; lua: string }): void;
  pipeline(): Pipeline;
  call(command: string, ...args: (string | number)[]): Promise<unknown>;
  disconnect(reconnect?: boolean): void;
  quit(): Promise<unknown>;
}
interface Pipeline {
  [command: string]: (...args: (string | number)[]) => unknown;
}

const COMMANDS: Record<string, { numberOfKeys: number; lua: string }> = {
  durAdd: { numberOfKeys: 3, lua: scripts.ADD },
  durAck: { numberOfKeys: 2, lua: scripts.ACK },
  durBind: { numberOfKeys: 2, lua: scripts.BIND },
  durRequeue: { numberOfKeys: 5, lua: scripts.REQUEUE },
  durBury: { numberOfKeys: 3, lua: scripts.BURY },
  durPromote: { numberOfKeys: 4, lua: scripts.PROMOTE },
  durRenew: { numberOfKeys: 1, lua: scripts.RENEW },
  durReclaim: { numberOfKeys: 4, lua: scripts.RECLAIM },
  durForget: { numberOfKeys: 1, lua: scripts.FORGET },
};

function keysOf(queue: string) {
  const k = `{durable:${queue}}`;
  return {
    stream: `${k}:s`,
    job: `${k}:j:`,
    delayed: `${k}:z`,
    prio: `${k}:p`,
    seq: `${k}:n`,
    bound: `${k}:b`,
    dead: `${k}:x`,
  };
}
type Keys = ReturnType<typeof keysOf>;

type Op = {
  run: (pipeline: Pipeline) => number;
  done: (error: Error | null, replies: unknown[]) => void;
};

/**
 * One shared connection that sends everything asked of it during one turn of the event loop as one
 * write. Under load that turns many small round trips into one; alone, a command leaves at once.
 */
class CommandLane {
  #client: Client | undefined;
  #ops: Op[] = [];
  /** Batches to turn into commands when this turn of the loop ends. */
  #batches: Array<() => void> = [];
  #scheduled = false;
  #users = 0;
  readonly #make: () => Client;

  constructor(make: () => Client) {
    this.#make = make;
  }

  retain(): void {
    this.#users += 1;
  }

  /** The last user closes the connection, once what it asked for is answered. */
  async release(): Promise<void> {
    this.#users -= 1;
    if (this.#users > 0) return;
    const client = this.#client;
    this.#client = undefined;
    if (!client) return;
    this.#flush(client);
    // QUIT on a connection that is down would wait for it to come back.
    if (client.status !== 'ready') client.disconnect();
    else await client.quit().catch(() => client.disconnect());
  }

  push(run: (pipeline: Pipeline) => unknown, commands = 1): Promise<unknown[]> {
    return new Promise((resolve, reject) => {
      this.#ops.push({
        run: (p) => {
          run(p);
          return commands;
        },
        done: (error, replies) => (error ? reject(error) : resolve(replies)),
      });
      this.#schedule();
    });
  }

  /** Run `collect` right before the write that ends this turn of the loop, to `push` into it. */
  beforeFlush(collect: () => void): void {
    this.#batches.push(collect);
    this.#schedule();
  }

  #schedule(): void {
    if (this.#scheduled) return;
    this.#scheduled = true;
    setImmediate(() => {
      for (const collect of this.#batches.splice(0)) collect();
      this.#scheduled = false;
      if (this.#ops.length > 0) this.#flush(this.#connect());
    });
  }

  async one<T>(run: (pipeline: Pipeline) => unknown): Promise<T> {
    return (await this.push(run))[0] as T;
  }

  #connect(): Client {
    this.#client ??= this.#make();
    return this.#client;
  }

  #flush(client: Client): void {
    const ops = this.#ops;
    if (ops.length === 0) return;
    this.#ops = [];
    const pipeline = client.pipeline();
    const sizes = ops.map((op) => op.run(pipeline));
    (pipeline.exec as () => Promise<Array<[Error | null, unknown]>>)().then(
      (replies) => {
        let at = 0;
        for (const [i, op] of ops.entries()) {
          const mine = replies.slice(at, at + (sizes[i] as number));
          at += sizes[i] as number;
          op.done(
            mine.find(([err]) => err)?.[0] ?? null,
            mine.map(([, reply]) => reply),
          );
        }
      },
      (err: Error) => {
        for (const op of ops) op.done(err, []);
      },
    );
  }
}

/** Items collected during one turn of the event loop, handed over together. */
class TickBatch<T> {
  #items: Array<{ item: T; resolve: () => void; reject: (err: unknown) => void }> = [];
  readonly #lane: CommandLane;
  readonly #send: (items: T[]) => Promise<unknown>;

  constructor(lane: CommandLane, send: (items: T[]) => Promise<unknown>) {
    this.#lane = lane;
    this.#send = send;
  }

  add(item: T): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#items.push({ item, resolve, reject });
      if (this.#items.length === 1) this.#lane.beforeFlush(() => this.#flush());
    });
  }

  #flush(): void {
    const all = this.#items;
    this.#items = [];
    for (let at = 0; at < all.length; at += SCRIPT_BATCH) {
      const chunk = all.slice(at, at + SCRIPT_BATCH);
      this.#send(chunk.map((c) => c.item)).then(
        () => {
          for (const c of chunk) c.resolve();
        },
        (err) => {
          for (const c of chunk) c.reject(err);
        },
      );
    }
  }
}

function storedOpts(opts: JobOpts): string {
  const o: StoredOpts = {};
  if (opts.attempts !== undefined && opts.attempts > 1) {
    o.a = opts.attempts;
    if (opts.backoff?.delay) o.b = opts.backoff.delay;
  }
  if (opts.jobId !== undefined && opts.deduplication?.ttl) o.t = opts.deduplication.ttl;
  if (opts.priority) o.p = opts.priority;
  for (const _ in o) return JSON.stringify(o);
  return '';
}

interface Message {
  name: string;
  data: string;
  opts: JobOpts;
}

class StreamQueue implements QueueLike {
  readonly #keys: Keys;
  readonly #lane: CommandLane;
  readonly #adds: TickBatch<Message>;
  #closed = false;

  constructor(name: string, lane: CommandLane) {
    this.#keys = keysOf(name);
    this.#lane = lane;
    lane.retain();
    this.#adds = new TickBatch(lane, (messages) => this.#send(messages));
  }

  add(name: string, data: unknown, opts?: unknown): Promise<void> {
    return this.#adds.add({ name, data: JSON.stringify(data), opts: (opts ?? {}) as JobOpts });
  }

  async addBulk(jobs: Array<{ name: string; data: unknown; opts?: unknown }>): Promise<void> {
    await Promise.all(jobs.map((job) => this.add(job.name, job.data, job.opts)));
  }

  #send(messages: Message[]): Promise<unknown> {
    const k = this.#keys;
    // Nothing to check or order: plain appends, no script.
    if (messages.every((m) => m.opts.jobId === undefined && !m.opts.priority)) {
      return this.#lane.push((p) => {
        for (const m of messages) {
          const o = storedOpts(m.opts);
          const f = ['n', m.name, 'd', m.data];
          if (o) f.push('o', o);
          p.xadd?.(k.stream, '*', ...f);
        }
      }, messages.length);
    }
    const args = messages.flatMap((m) => [
      m.opts.jobId ?? '',
      m.opts.priority ?? 0,
      m.name,
      m.data,
      storedOpts(m.opts),
    ]);
    return this.#lane.push((p) => p.durAdd?.(k.stream, k.prio, k.seq, k.job, ...args));
  }

  async getJobCounts(...types: string[]): Promise<Record<string, number>> {
    const k = this.#keys;
    const [length, delayed] = (await this.#lane.push((p) => {
      p.xlen?.(k.stream);
      p.zcard?.(k.delayed);
    }, 2)) as [number, number];
    // XPENDING fails when no worker has created the group yet: nothing is active then.
    const active = await this.#lane
      .one<[number]>((p) => p.xpending?.(k.stream, GROUP))
      .then(
        ([n]) => Number(n),
        () => 0,
      );
    // A prioritized message is counted by its ticket on the stream.
    const counts: Record<string, number> = {
      waiting: Math.max(0, length - active),
      active,
      delayed,
    };
    return Object.fromEntries(types.map((type) => [type, counts[type] ?? 0]));
  }

  async getJobs(types: string[], start = 0, end = -1): Promise<JobLike[]> {
    const k = this.#keys;
    const limit = end < 0 ? 10_000 : end + 1;
    const [entries, prio, delayed] = (await this.#lane.push((p) => {
      p.xrange?.(k.stream, '-', '+', 'COUNT', limit);
      p.zrange?.(k.prio, 0, limit - 1);
      p.zrange?.(k.delayed, 0, limit - 1);
    }, 3)) as [Array<[string, string[]]>, string[], string[]];
    const jobs: Fields[] = [];
    if (types.includes('waiting') || types.includes('active')) {
      for (const [, f] of entries) {
        const fields = fieldsOf(f);
        if (fields.p === undefined) jobs.push(fields);
      }
      for (const m of prio) jobs.push(fieldsOf(JSON.parse(m.slice(m.indexOf('|') + 1))));
    }
    if (types.includes('delayed')) {
      for (const m of delayed) {
        jobs.push(fieldsOf(JSON.parse(m.slice(m.indexOf('|', m.indexOf('|') + 1) + 1))));
      }
    }
    return jobs
      .slice(start, start + limit)
      .map((f) => ({ id: f.j, name: f.n, data: JSON.parse(f.d ?? 'null') }));
  }

  /** `waiting` for a job id still on the queue, in any state; `unknown` once it is done or gone. */
  async getJobState(jobId: string): Promise<string> {
    const state = await this.#lane.one<string | null>((p) => p.get?.(this.#keys.job + jobId));
    return state === 'q' ? 'waiting' : 'unknown';
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#lane.release();
  }
}

function fieldsOf(list: string[]): Fields {
  const out: Fields = {};
  for (let i = 0; i + 1 < list.length; i += 2) out[list[i] as string] = list[i + 1] as string;
  return out;
}

interface ActiveJob extends JobLike {
  id: string;
  startedAt: number;
}

interface Ack {
  id: string;
  jobId: string;
  ttl: number;
  ticket: boolean;
}

class StreamWorker implements WorkerLike {
  readonly #keys: Keys;
  readonly #process: ProcessFn;
  readonly #lane: CommandLane;
  readonly #reader: Client;
  readonly #consumer = randomUUID();
  readonly #blockMs: number;
  readonly #leaseMs: number;
  readonly #onError: (err: unknown) => void;
  readonly #failed: Array<(job: JobLike | undefined, err: Error) => void> = [];
  readonly #active = new Map<string, ActiveJob>();
  readonly #running = new Set<Promise<void>>();
  readonly #acks: TickBatch<Ack>;
  readonly #timers: Array<ReturnType<typeof setInterval>> = [];
  readonly #loop: Promise<void>;
  #promoteTimer: ReturnType<typeof setTimeout> | undefined;
  #promoteAt = Number.POSITIVE_INFINITY;
  #concurrency: number;
  #freed: (() => void) | undefined;
  #readerId: number | undefined;
  #forgotAt = Date.now();
  #closed: Promise<void> | undefined;
  #closing = false;

  constructor(
    name: string,
    process: ProcessFn,
    opts: {
      lane: CommandLane;
      reader: Client;
      concurrency: number;
      blockMs: number;
      stalledIntervalMs: number;
      leaseMs: number;
      onError: (err: unknown) => void;
    },
  ) {
    this.#keys = keysOf(name);
    this.#process = process;
    this.#lane = opts.lane;
    this.#lane.retain();
    this.#reader = opts.reader;
    this.#concurrency = opts.concurrency;
    this.#blockMs = opts.blockMs;
    this.#leaseMs = opts.leaseMs;
    this.#onError = opts.onError;
    this.#acks = new TickBatch(opts.lane, (acks) => this.#sendAcks(acks));
    const every = (ms: number, run: () => Promise<unknown>) => {
      const timer = setInterval(() => void run().catch((err) => this.#report(err)), ms);
      timer.unref?.();
      this.#timers.push(timer);
    };
    every(this.#leaseMs / 3, () => this.#renew());
    every(opts.stalledIntervalMs, () => this.#upkeep());
    this.#loop = this.#run();
  }

  get concurrency(): number {
    return this.#concurrency;
  }

  set concurrency(value: number) {
    this.#concurrency = workerConcurrency(value);
    this.#wake();
  }

  on(event: 'failed', listener: (job: JobLike | undefined, err: Error) => void): this {
    if (event === 'failed') this.#failed.push(listener);
    return this;
  }

  /** Stop reading, wait for the messages in hand, and leave the group. */
  close(): Promise<void> {
    this.#closed ??= this.#close();
    return this.#closed;
  }

  async #close(): Promise<void> {
    this.#closing = true;
    for (const timer of this.#timers) clearInterval(timer);
    clearTimeout(this.#promoteTimer);
    this.#wake();
    // Wake the blocked read rather than cut its connection: Redis may be handing it a message.
    const cut = setTimeout(() => this.#reader.disconnect(), 1_000);
    if (this.#readerId === undefined) this.#reader.disconnect();
    else {
      const id = this.#readerId;
      void this.#lane.push((p) => p.client?.('UNBLOCK', id)).catch(() => this.#reader.disconnect());
    }
    await this.#loop;
    clearTimeout(cut);
    this.#reader.disconnect();
    // A message still running keeps its lease until it settles, or is handed back by the transport.
    const renew = setInterval(() => void this.#renew().catch(() => undefined), this.#leaseMs / 3);
    renew.unref?.();
    while (this.#running.size > 0) await Promise.allSettled([...this.#running]);
    clearInterval(renew);
    await this.#forget().catch(() => undefined);
    await this.#lane.release();
  }

  #report(err: unknown): void {
    if (!this.#closing) this.#onError(err);
  }

  #wake(): void {
    this.#freed?.();
    this.#freed = undefined;
  }

  // -- reading ------------------------------------------------------------------------------------

  async #run(): Promise<void> {
    let started = false;
    while (!this.#closing) {
      const free = this.#concurrency - this.#active.size;
      if (started && free <= 0) {
        await new Promise<void>((resolve) => {
          this.#freed = resolve;
        });
        continue;
      }
      try {
        if (!started) {
          await this.#join();
          started = true;
          await this.#upkeep();
          continue;
        }
        const reply = await this.#read(free);
        const entries = reply?.[0]?.[1];
        if (entries) await this.#deliver(entries);
      } catch (err) {
        if (this.#closing) return;
        if (String((err as Error)?.message).includes('NOGROUP')) {
          started = false; // the keys were flushed: start over
          continue;
        }
        this.#report(err);
        await new Promise((resolve) => setTimeout(resolve, READ_RETRY_MS).unref?.());
      }
    }
  }

  /** Create the consumer group (and the stream), and learn the reader's client id. */
  async #join(): Promise<void> {
    try {
      await this.#reader.call('XGROUP', 'CREATE', this.#keys.stream, GROUP, '0', 'MKSTREAM');
    } catch (err) {
      if (!String((err as Error)?.message).includes('BUSYGROUP')) throw err;
    }
    this.#readerId = await this.#clientId();
  }

  /** The reader's client id, for `CLIENT UNBLOCK`. A server that refuses the command has none. */
  #clientId(): Promise<number | undefined> {
    return this.#reader.call('CLIENT', 'ID').then(Number, () => undefined);
  }

  async #read(count: number): Promise<Array<[string, Array<[string, string[]]>]> | null> {
    // A connection dropped silently (NAT, VPN) never answers: past BLOCK, reconnect.
    const watchdog = setTimeout(() => this.#reader.disconnect(true), this.#blockMs + READ_GRACE_MS);
    watchdog.unref?.();
    try {
      return (await this.#reader.call(
        'XREADGROUP',
        'GROUP',
        GROUP,
        this.#consumer,
        'COUNT',
        count,
        'BLOCK',
        this.#blockMs,
        'STREAMS',
        this.#keys.stream,
        '>',
      )) as Array<[string, Array<[string, string[]]>]> | null;
    } finally {
      clearTimeout(watchdog);
    }
  }

  async #deliver(entries: Array<[string, string[]]>): Promise<void> {
    const messages = entries.map(([id, f]) => ({ id, fields: fieldsOf(f), ticket: false }));
    const tickets = messages.filter((m) => m.fields.p !== undefined);
    if (tickets.length > 0) {
      const bound = await this.#lane.one<Array<string | null>>((p) =>
        p.durBind?.(this.#keys.prio, this.#keys.bound, ...tickets.map((t) => t.id)),
      );
      for (const [i, t] of tickets.entries()) {
        t.ticket = true;
        const blob = bound[i];
        t.fields = blob ? fieldsOf(JSON.parse(blob)) : {};
      }
    }
    for (const m of messages) {
      if (m.fields.d === undefined) {
        // A ticket whose message is gone.
        void this.#acks.add({ id: m.id, jobId: '', ttl: 0, ticket: m.ticket }).catch(() => {});
        continue;
      }
      const run = this.#handle(m.id, m.fields, m.ticket).catch((err) => this.#report(err));
      this.#running.add(run);
      void run.then(() => this.#running.delete(run));
    }
  }

  // -- one message --------------------------------------------------------------------------------

  async #handle(id: string, fields: Fields, ticket: boolean): Promise<void> {
    const opts: StoredOpts = fields.o ? JSON.parse(fields.o) : {};
    const attempts = opts.a ?? 1;
    const jobId = fields.j ?? '';
    const job: ActiveJob = {
      id: jobId || id,
      name: fields.n,
      data: undefined,
      attemptsMade: Number(fields.m ?? 0),
      opts: { attempts },
      startedAt: Date.now(),
      moveToDelayed: async (timestamp) => {
        const held = await this.#requeue(id, fields, opts, timestamp);
        if (!held) throw new Error(`the lease on message ${id} is lost`);
      },
    };
    this.#active.set(id, job);
    try {
      if (this.#closing) {
        // Redis handed it over while this worker was closing: straight back, for another one.
        await this.#requeue(id, fields, opts, 0);
        return;
      }
      try {
        job.data = JSON.parse(fields.d as string);
      } catch (err) {
        await this.#giveUp(id, job, fields, err as Error);
        return;
      }
      if (Number(fields.s ?? 0) > MAX_STALLS) {
        await this.#giveUp(id, job, fields, new Error('job stalled more than allowable limit'));
        return;
      }
      try {
        await this.#process(job, this.#consumer);
      } catch (err) {
        if ((err as Error)?.name === 'DelayedError') return; // already back on the queue
        await this.#fail(id, job, fields, opts, err as Error);
        return;
      }
      // The slot is free now; the acknowledgement travels on its own.
      this.#release(id);
      await this.#acks.add({ id, jobId, ttl: opts.t ?? 0, ticket });
    } finally {
      this.#release(id);
    }
  }

  #release(id: string): void {
    if (this.#active.delete(id)) this.#wake();
  }

  async #fail(
    id: string,
    job: ActiveJob,
    fields: Fields,
    opts: StoredOpts,
    err: Error,
  ): Promise<void> {
    const made = (job.attemptsMade ?? 0) + 1;
    job.attemptsMade = made;
    job.failedReason = err?.message ?? String(err);
    if (made >= (opts.a ?? 1)) return this.#giveUp(id, job, fields, err);
    const due = Date.now() + (opts.b ?? 0) * 2 ** (made - 1);
    if (await this.#requeue(id, { ...fields, m: String(made) }, opts, due)) {
      this.#emitFailed(job, err);
    }
  }

  async #giveUp(id: string, job: ActiveJob, fields: Fields, err: Error): Promise<void> {
    job.failedReason ??= err.message;
    const k = this.#keys;
    const held = await this.#lane.one<number>((p) =>
      p.durBury?.(
        k.stream,
        k.bound,
        k.dead,
        GROUP,
        this.#consumer,
        id,
        fields.j ? k.job + fields.j : '',
        job.failedReason ?? '',
        Date.now() - DEAD_RETENTION_MS,
        JSON.stringify(Object.entries(fields).flat()),
      ),
    );
    if (held === 1) this.#emitFailed(job, err);
  }

  #emitFailed(job: JobLike, err: Error): void {
    for (const listener of this.#failed) {
      try {
        listener(job, err);
      } catch (thrown) {
        this.#report(thrown);
      }
    }
  }

  /** Put a message back, due at `timestamp`. `false` when its lease was lost. */
  async #requeue(
    id: string,
    fields: Fields,
    opts: StoredOpts,
    timestamp: number,
  ): Promise<boolean> {
    const k = this.#keys;
    const due = timestamp > Date.now() ? Math.ceil(timestamp) : 0;
    const held = await this.#lane.one<number>((p) =>
      p.durRequeue?.(
        k.stream,
        k.prio,
        k.seq,
        k.bound,
        k.delayed,
        GROUP,
        this.#consumer,
        id,
        due,
        opts.p ?? 0,
        JSON.stringify(Object.entries(fields).flat()),
        randomUUID(),
      ),
    );
    if (held === 1 && due > 0) this.#promoteBy(due);
    return held === 1;
  }

  #sendAcks(acks: Ack[]): Promise<unknown> {
    const k = this.#keys;
    // Nothing but the entry to drop: no script. XDEL first, so dying in between leaves no entry behind.
    if (acks.every((a) => a.jobId === '' && !a.ticket)) {
      const ids = acks.map((a) => a.id);
      return this.#lane.push((p) => {
        p.xdel?.(k.stream, ...ids);
        p.xack?.(k.stream, GROUP, ...ids);
      }, 2);
    }
    const args = acks.flatMap((a) => [a.id, a.jobId, a.ttl, a.ticket ? '1' : '0']);
    return this.#lane.push((p) => p.durAck?.(k.stream, k.bound, GROUP, k.job, ...args));
  }

  // -- upkeep -------------------------------------------------------------------------------------

  /** Only messages that have been running for a while: a fast one costs nothing here. */
  async #renew(): Promise<void> {
    const before = Date.now() - this.#leaseMs / 6;
    const ids = [...this.#active].filter(([, job]) => job.startedAt <= before).map(([id]) => id);
    const calls: Promise<unknown>[] = [];
    for (let at = 0; at < ids.length; at += SCRIPT_BATCH) {
      const chunk = ids.slice(at, at + SCRIPT_BATCH);
      calls.push(
        this.#lane.push((p) => p.durRenew?.(this.#keys.stream, GROUP, this.#consumer, ...chunk)),
      );
    }
    await Promise.all(calls);
  }

  /** Promote what is due, and put back what silent consumers held. */
  async #upkeep(): Promise<void> {
    await this.#promote();
    if (Date.now() - this.#forgotAt >= FORGET_EVERY_MS) {
      this.#forgotAt = Date.now();
      await this.#forget(CONSUMER_IDLE_MS);
    }
    // Ours first: after a long pause of this process they would look abandoned.
    await this.#renew();
    const k = this.#keys;
    await this.#lane.push((p) =>
      p.durReclaim?.(
        k.stream,
        k.prio,
        k.seq,
        k.bound,
        GROUP,
        this.#consumer,
        this.#leaseMs,
        SCRIPT_BATCH,
      ),
    );
  }

  async #promote(): Promise<void> {
    this.#promoteAt = Number.POSITIVE_INFINITY;
    const k = this.#keys;
    const next = await this.#lane.one<string>((p) =>
      p.durPromote?.(k.stream, k.prio, k.seq, k.delayed, Date.now()),
    );
    if (next !== '') this.#promoteBy(Number(next));
  }

  /** Promote at `due`: by the consumer that delayed the message, and by any that saw it at upkeep. */
  #promoteBy(due: number): void {
    if (due >= this.#promoteAt || this.#closing) return;
    this.#promoteAt = due;
    clearTimeout(this.#promoteTimer);
    this.#promoteTimer = setTimeout(
      () => void this.#promote().catch((err) => this.#report(err)),
      Math.min(2 ** 31 - 1, Math.max(1, due - Date.now())),
    );
    this.#promoteTimer.unref?.();
  }

  #forget(idleMs = Number.MAX_SAFE_INTEGER): Promise<unknown> {
    return this.#lane.push((p) => p.durForget?.(this.#keys.stream, GROUP, this.#consumer, idleMs));
  }
}

export interface RedisBrokerOptions {
  /** Messages each worker runs at once when it is given no number. Default 1. */
  concurrency?: number | undefined;
  /** Seconds a read waits on an empty queue before it is sent again. Default 30. */
  drainDelay?: number | undefined;
  /** How long (ms) a silent worker keeps its messages before another takes them. Default 30 s. */
  leaseMs?: number | undefined;
  /** How often (ms) a worker looks for messages of consumers that went silent. Default 30 s. */
  stalledInterval?: number | undefined;
  /** Where a background failure (a failed read, upkeep or acknowledgement) goes. */
  onError?: ((err: unknown) => void) | undefined;
}

/** The {@link BullMQDeps} of the native broker, over ioredis (loaded lazily) alone. */
export async function createRedisBrokerDeps(
  connection: unknown,
  options: RedisBrokerOptions = {},
): Promise<BullMQDeps> {
  const make = await createRedisFactory(connection, 'transports.redis()');
  const onError = options.onError ?? (() => undefined);
  const positive = (value: number | undefined, fallback: number) =>
    value !== undefined && Number.isFinite(value) && value > 0 ? value : fallback;
  const client = (overrides?: Record<string, unknown>): Client => {
    const redis = make(overrides) as unknown as Client;
    let reported = false;
    redis.on('error', (err) => {
      if (reported) return; // one report per outage, not one per retry
      reported = true;
      onError(err);
    });
    redis.on('ready', () => {
      reported = false;
    });
    return redis;
  };
  const commands = (overrides?: Record<string, unknown>): Client => {
    const redis = client(overrides);
    for (const [name, def] of Object.entries(COMMANDS)) redis.defineCommand(name, def);
    return redis;
  };
  // Producers give up on a dead Redis (ioredis's default retries), so a dispatch fails instead of
  // hanging; a consumer's acknowledgements wait for it to come back.
  const producers = new CommandLane(() => commands());
  const consumers = new CommandLane(() => commands({ maxRetriesPerRequest: null }));
  const defaultConcurrency = workerConcurrency(options.concurrency);
  return {
    makeQueue: (name) => new StreamQueue(name, producers),
    makeWorker: (name, process, opts) =>
      new StreamWorker(name, process, {
        lane: consumers,
        reader: client({ maxRetriesPerRequest: null }),
        concurrency: workerConcurrency(opts?.concurrency, defaultConcurrency),
        blockMs: Math.max(
          1,
          Math.round(positive(options.drainDelay, DEFAULT_DRAIN_DELAY_SECONDS) * 1000),
        ),
        stalledIntervalMs: Math.min(
          2 ** 31 - 1,
          positive(options.stalledInterval, DEFAULT_STALLED_INTERVAL_MS),
        ),
        leaseMs: Math.max(30, positive(options.leaseMs, DEFAULT_LEASE_MS)),
        onError,
      }),
    makeRedis: () => make() as RedisLike,
    defaultConcurrency,
    batchesAdds: true,
    replyKeyScope: ':streams',
    queueWorkKeys: (name) => [keysOf(name).stream, keysOf(name).delayed],
  };
}

/** The queues a worker answers on: results, decisions, step events (never a task queue). */
const ANSWER_QUEUE = /^(?!.*-tasks-).*-(results|decisions|step-events)$/;

/**
 * `native`, whose workers also take what is on the BullMQ queues of the same names: the messages 1.x
 * processes still send during a rolling upgrade, and the ones they left behind. A message taken from
 * BullMQ is answered on BullMQ, where the engine that sent it, upgraded or not, is listening.
 */
export function drainingBullMQ(native: BullMQDeps, bullmq: BullMQDeps): BullMQDeps {
  const fromBullMQ = new AsyncLocalStorage<true>();
  return {
    ...native,
    makeQueue: (name) => {
      const queue = native.makeQueue(name);
      if (!ANSWER_QUEUE.test(name)) return queue;
      let old: QueueLike | undefined;
      const add = queue.add.bind(queue);
      const close = queue.close.bind(queue);
      queue.add = (job, data, opts) => {
        if (!fromBullMQ.getStore()) return add(job, data, opts);
        old ??= bullmq.makeQueue(name);
        return old.add(job, data, opts);
      };
      queue.close = () => Promise.all([close(), old?.close()]);
      return queue;
    },
    makeWorker: (name, process, opts) => {
      const both = [
        native.makeWorker(name, process, opts),
        bullmq.makeWorker(
          name,
          (job, token) => fromBullMQ.run(true, () => process(job, token)),
          opts,
        ),
      ];
      const worker: WorkerLike = {
        get concurrency() {
          return both[0]?.concurrency;
        },
        set concurrency(value) {
          for (const w of both) w.concurrency = value;
        },
        on: (event, listener) => {
          for (const w of both) w.on(event, listener);
          return worker;
        },
        close: () => Promise.all(both.map((w) => w.close())),
      };
      return worker;
    },
  };
}
