import { join } from 'node:path';
import { configProvider } from '@adonisjs/core';
import type { ApplicationService } from '@adonisjs/core/types';
import { afterEach, describe, expect, it } from 'vitest';
import DurableProvider from '../providers/durable_provider.js';
import { CodecStateStore } from '../src/codec-state-store.js';
import {
  type DurableConfig,
  defineConfig,
  type StateStore,
  type Transport,
  WorkflowEngine,
} from '../src/index.js';
import { InMemoryStateStore } from '../src/testing/in-memory-state-store.js';

class FakeTransport implements Transport {
  readonly dispatched: unknown[] = [];
  closed = false;
  deferred = false;
  started = false;
  namespace: string | undefined;
  constructor(readonly label = 'fake') {}
  async dispatch(task: never): Promise<void> {
    this.dispatched.push(task);
  }
  onResult(): void {}
  onHeartbeat(): void {}
  deferConsumers(): void {
    this.deferred = true;
  }
  startConsumers(): void {
    this.started = true;
  }
  useNamespace(namespace: string): void {
    this.namespace = namespace;
  }
  async close(): Promise<void> {
    this.closed = true;
  }
}

function makeApp(getConfig: () => unknown, environment = 'web') {
  const factories = new Map<unknown, () => unknown>();
  const cache = new Map<unknown, unknown>();
  const resolve = async (key: unknown): Promise<unknown> => {
    if (cache.has(key)) return cache.get(key);
    const factory = factories.get(key);
    if (!factory) throw new Error(`no binding for ${String(key)}`);
    const value = await factory();
    cache.set(key, value);
    return value;
  };
  const container = {
    singleton(key: unknown, factory: () => unknown) {
      factories.set(key, factory);
    },
    bind(key: unknown, factory: () => unknown) {
      factories.set(key, factory);
    },
    async make(key: unknown): Promise<unknown> {
      return resolve(key);
    },
    hasBinding(key: unknown) {
      return factories.has(key);
    },
  };
  const app = {
    config: { get: (k: string, fb?: unknown) => (k === 'durable' ? getConfig() : fb) },
    makePath: (...parts: string[]) => join('/nonexistent', ...parts),
    getEnvironment: () => environment,
    getMode: () => 'run',
    container,
  } as unknown as ApplicationService;
  return { app, container };
}

type EngineInternals = {
  leaseMs: number;
  timerBatchSize: number;
  reconcileMs: number | undefined;
  waitForRunPollMs: number;
  maxRecoveryAttempts: number | undefined;
  admission: { handles(queue: string): boolean };
  store: StateStore;
  pool: { members: Array<{ id: string; transport: FakeTransport }> };
  primaryTransport: FakeTransport | undefined;
};

const internals = (engine: WorkflowEngine) => engine as unknown as EngineInternals;

function baseConfig(extra: Partial<DurableConfig> = {}): DurableConfig {
  return defineConfig({
    autoSchema: false,
    store: 'mem',
    stores: { mem: async () => new InMemoryStateStore() },
    transport: 'fake',
    transports: { fake: async () => new FakeTransport('base') },
    leaseMs: 1_000,
    timerBatchSize: 10,
    ...extra,
  } as DurableConfig);
}

const booted: DurableProvider[] = [];
afterEach(async () => {
  for (const provider of booted.splice(0)) {
    await provider.shutdown().catch(() => undefined);
  }
});

describe('live config reload (config/durable.ts)', () => {
  it('keeps plain config objects working without a configProvider', async () => {
    const config = baseConfig();
    const { app, container } = makeApp(() => config);
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();

    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    expect(internals(engine).leaseMs).toBe(1_000);
    engine.register('plain', '1', async (ctx) => ctx.localStep('s', async () => 'ok'));
    await engine.start('plain', {}, 'plain-run');
    const result = await engine.waitForRun('plain-run');
    expect(result.status).toBe('completed');
    expect(result.output).toBe('ok');
  });

  it('boots with a configProvider and reload() re-resolves the source in place', async () => {
    let calls = 0;
    let transportBuilds = 0;
    let storeBuilds = 0;
    const transports: FakeTransport[] = [];
    let current: DurableConfig = baseConfig({
      store: 'mem',
      stores: {
        mem: async () => {
          storeBuilds += 1;
          return new InMemoryStateStore();
        },
      },
      transport: 'fake',
      transports: {
        fake: async () => {
          transportBuilds += 1;
          const transport = new FakeTransport(`gen-${transportBuilds}`);
          transports.push(transport);
          return transport;
        },
      },
      queues: [{ name: 'q1', concurrency: 1 }],
    });
    const { app, container } = makeApp(() =>
      configProvider.create(async () => {
        calls += 1;
        return current;
      }),
    );
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    await provider.boot();

    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    expect(calls).toBe(1);
    expect(transportBuilds).toBe(1);
    expect(storeBuilds).toBe(1);
    expect(internals(engine).leaseMs).toBe(1_000);
    expect(internals(engine).timerBatchSize).toBe(10);
    expect(internals(engine).admission.handles('q1')).toBe(true);
    expect(internals(engine).admission.handles('q2')).toBe(false);
    const oldStore = internals(engine).store;
    const oldTransport = internals(engine).primaryTransport!;

    current = baseConfig({
      leaseMs: 2_500,
      timerBatchSize: 25,
      reconcileMs: 42_000,
      waitForRunPollMs: 777,
      maxRecoveryAttempts: 4,
      queues: [{ name: 'q2', concurrency: 2 }],
      store: 'mem',
      stores: {
        mem: async () => {
          storeBuilds += 1;
          return new InMemoryStateStore();
        },
      },
      transport: 'fake',
      transports: {
        fake: async () => {
          transportBuilds += 1;
          const transport = new FakeTransport(`gen-${transportBuilds}`);
          transports.push(transport);
          return transport;
        },
      },
    });
    const applied = await engine.reload();

    expect(calls).toBe(2);
    expect(applied.leaseMs).toBe(2_500);
    expect(transportBuilds).toBe(2);
    expect(storeBuilds).toBe(2);
    expect(internals(engine).leaseMs).toBe(2_500);
    expect(internals(engine).timerBatchSize).toBe(25);
    expect(internals(engine).reconcileMs).toBe(42_000);
    expect(internals(engine).waitForRunPollMs).toBe(777);
    expect(internals(engine).maxRecoveryAttempts).toBe(4);
    // The singleton is the same and swapped its config-dependent resources.
    expect(await container.make(WorkflowEngine)).toBe(engine);
    expect(internals(engine).store).not.toBe(oldStore);
    expect(internals(engine).primaryTransport).not.toBe(oldTransport);
    expect(internals(engine).primaryTransport).toBe(transports[1]);
    expect(oldTransport.closed).toBe(true);
    expect(internals(engine).admission.handles('q1')).toBe(false);
    expect(internals(engine).admission.handles('q2')).toBe(true);
  });

  it('reload(config) applies a direct config, and invalid config keeps the previous one', async () => {
    const config = baseConfig();
    const { app, container } = makeApp(() => config);
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    const oldTransport = internals(engine).primaryTransport!;

    await engine.reload(baseConfig({ leaseMs: 4_200, timerBatchSize: 33 }));
    expect(internals(engine).leaseMs).toBe(4_200);
    expect(internals(engine).timerBatchSize).toBe(33);

    // Validation failure (defineConfig rejects the legacy `role` key).
    await expect(engine.reload({ role: 'control-plane' } as never)).rejects.toThrow(
      /renamed to `topology`/,
    );
    expect(internals(engine).leaseMs).toBe(4_200);
    expect(internals(engine).timerBatchSize).toBe(33);

    // Duplicate queues fail validation before touching the live generation.
    await expect(
      engine.reload(
        baseConfig({
          leaseMs: 9_999,
          queues: [{ name: 'dup' }, { name: 'dup' }],
        }),
      ),
    ).rejects.toThrow(/declares the queue "dup" twice/);
    expect(internals(engine).leaseMs).toBe(4_200);

    // A failing transport factory leaves the previous resources serving and closes nothing.
    const currentTransport = internals(engine).primaryTransport!;
    expect(oldTransport.closed).toBe(true);
    await expect(
      engine.reload(
        baseConfig({
          leaseMs: 8_888,
          transports: {
            fake: async () => {
              throw new Error('broker unavailable');
            },
          },
        }),
      ),
    ).rejects.toThrow(/broker unavailable/);
    expect(internals(engine).leaseMs).toBe(4_200);
    expect(internals(engine).primaryTransport).toBe(currentTransport);
    expect(currentTransport.closed).toBe(false);
  });

  it('rejects boot-only structural changes and keeps the previous config', async () => {
    const config = baseConfig({ namespace: 'acme' });
    const { app, container } = makeApp(() => config);
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    const oldTransport = internals(engine).primaryTransport!;

    await expect(
      engine.reload(baseConfig({ topology: 'control-plane', namespace: 'acme' } as never)),
    ).rejects.toThrow(/cannot change topology/);
    await expect(engine.reload(baseConfig({ namespace: 'other' }))).rejects.toThrow(
      /cannot change `namespace`/,
    );
    await expect(
      engine.reload(baseConfig({ namespace: 'acme', instanceId: 'pod-2' })),
    ).rejects.toThrow(/cannot change `instanceId`/);
    await expect(
      engine.reload(baseConfig({ namespace: 'acme', stepsPath: 'other/steps' })),
    ).rejects.toThrow(/cannot change `stepsPath`/);
    await expect(
      engine.reload(
        baseConfig({
          namespace: 'acme',
          worker: { embedded: true, intervalMs: 5 },
        }),
      ),
    ).rejects.toThrow(/cannot change `worker.embedded`/);

    expect(internals(engine).leaseMs).toBe(1_000);
    expect(internals(engine).primaryTransport).toBe(oldTransport);
    expect(oldTransport.closed).toBe(false);

    // Different topology/namespace on a provider reload() also rejects.
    await expect(provider.reload()).resolves.toMatchObject({ namespace: 'acme' });
  });

  it('reloads on the provider entry point and re-resolves a provider source', async () => {
    let calls = 0;
    let current: DurableConfig = baseConfig();
    const { app, container } = makeApp(() =>
      configProvider.create(async () => {
        calls += 1;
        return current;
      }),
    );
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    await provider.boot();
    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    expect(calls).toBe(1);

    current = baseConfig({ leaseMs: 3_000 });
    const next = await provider.reload();
    expect(calls).toBe(2);
    expect(next.leaseMs).toBe(3_000);
    expect(internals(engine).leaseMs).toBe(3_000);
  });

  it('restarts the embedded worker loop with reloaded worker/schedules config', async () => {
    let current: DurableConfig = baseConfig({
      worker: { embedded: true, intervalMs: 5 },
      schedules: [],
    });
    const { app, container } = makeApp(() => configProvider.create(async () => current));
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    await provider.boot();
    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    const runs: string[] = [];
    engine.register('sync', '1', async () => {
      runs.push('tick');
      return null;
    });
    await provider.ready();
    await new Promise((r) => setTimeout(r, 30));
    expect(runs).toEqual([]);

    current = baseConfig({
      worker: { embedded: true, intervalMs: 5 },
      schedules: [{ key: 'sync', workflow: 'sync', everyMs: 60_000 }],
    });
    await engine.reload();
    const deadline = Date.now() + 1_000;
    while (runs.length === 0 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 5));
    }
    expect(runs.length).toBeGreaterThan(0);
  });
});

describe('reload and push wakeups', () => {
  it('moves the engine to the new wake bus and closes the old one', async () => {
    const buses: Array<{ listeners: Set<() => void>; closed: boolean }> = [];
    class BusStore extends InMemoryStateStore {
      createWakeBus() {
        const bus = { listeners: new Set<() => void>(), closed: false };
        buses.push(bus);
        return {
          publish: async () => undefined,
          subscribe: (listener: () => void) => {
            bus.listeners.add(listener);
            return () => bus.listeners.delete(listener);
          },
          close: async () => {
            bus.closed = true;
          },
        };
      }
    }
    const make = (wakeups: 'push' | 'poll') =>
      defineConfig({
        store: 'mem',
        stores: { mem: (() => new BusStore()) as never },
        transport: 'fake',
        transports: { fake: (() => new FakeTransport()) as never },
        wakeups,
        timerWakeHorizonMs: wakeups === 'push' ? 1_000 : 0,
      } as DurableConfig);
    let config = make('push');
    const { app } = makeApp(() => config);
    const provider = new DurableProvider(app);
    provider.register();
    const engine = (await app.container.make(WorkflowEngine)) as WorkflowEngine;
    expect(engine.pushWakeups).toBe(true);
    expect(buses[0]?.listeners.size).toBe(1);

    await engine.reload(make('push'));
    expect(buses.map((b) => [b.listeners.size, b.closed])).toEqual([
      [0, true],
      [1, false],
    ]);

    config = make('poll');
    await engine.reload();
    expect(engine.pushWakeups).toBe(false);
    expect(buses[1]).toMatchObject({ closed: true });
    expect((engine as unknown as { timerWakeHorizonMs: number }).timerWakeHorizonMs).toBe(0);
    await provider.shutdown();
  });

  it('a worker in a console process listens once its loop starts, and still after a reload', async () => {
    const buses: Array<{ listening: boolean }> = [];
    const transports: FakeTransport[] = [];
    class BusStore extends InMemoryStateStore {
      createWakeBus(o?: { listen?: boolean }) {
        const bus = {
          listening: o?.listen !== false,
          startListening() {
            bus.listening = true;
          },
          publish: async () => undefined,
          subscribe: () => () => undefined,
          close: async () => undefined,
        };
        buses.push(bus);
        return bus;
      }
    }
    const make = () =>
      baseConfig({
        // A codec store carries the wake bus of the store it wraps.
        stores: {
          mem: async () =>
            new CodecStateStore(new BusStore(), {
              encode: (v: unknown) => v,
              decode: (v: unknown) => v,
            } as never),
        } as never,
        transports: {
          fake: async () => {
            const transport = new FakeTransport();
            transports.push(transport);
            return transport;
          },
        } as never,
        wakeups: 'push',
      });
    const { app, container } = makeApp(make, 'console');
    const provider = new DurableProvider(app);
    booted.push(provider);
    provider.register();
    const engine = (await container.make(WorkflowEngine)) as WorkflowEngine;
    // A one-off command: publishes only, and does not count as pushed to.
    expect(buses.map((b) => b.listening)).toEqual([false]);
    expect(engine.pushWakeups).toBe(false);

    engine.startConsumers(); // what `durable:work` does
    expect(buses[0]?.listening).toBe(true);
    expect(engine.pushWakeups).toBe(true);

    await engine.reload();
    expect(buses[1]?.listening).toBe(true);
    expect(transports.map((t) => [t.deferred, t.started])).toEqual([
      [true, true],
      [true, true],
    ]);
  });
});
