import { afterEach, describe, expect, it, vi } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { Heartbeat, RemoteTask, StepResult, Transport } from '../../src/interfaces.js';
import { MIN_STEP_LIVENESS_BEAT_MS, runStepHandler } from '../../src/protocol.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * Automatic step liveness beats: while a step handler runs, the shared runner (every transport and
 * the thin `WorkerRuntime` go through `runStepHandler`) beats on its own timer when the task asks for
 * it, whatever the handler's code does. They are what lets the lost-step recovery tell a long step
 * that never calls `log.heartbeat()` from a lost one.
 */

const task = (extra: Partial<RemoteTask> = {}): RemoteTask => ({
  runId: 'r1',
  seq: 0,
  name: 'long',
  stepId: 'r1:0',
  group: 'long',
  input: {},
  attempt: 1,
  ...extra,
});

afterEach(() => {
  vi.useRealTimers();
});

describe('runStepHandler liveness beats', () => {
  it('beats every `livenessBeatMs` while the handler runs, and stops when it settles', async () => {
    vi.useFakeTimers();
    const beats: Heartbeat[] = [];
    let finish!: () => void;
    const done = new Promise<void>((r) => {
      finish = r;
    });
    const result = runStepHandler(
      task({ livenessBeatMs: 2_000 }),
      async () => {
        await done;
        return 'ok';
      },
      (beat) => {
        beats.push(beat);
      },
    );
    await vi.advanceTimersByTimeAsync(7_000);
    const liveness = beats.filter((b) => b.liveness);
    // The pickup beat, then one liveness beat every 2 s.
    expect(beats[0]?.liveness).toBeUndefined();
    expect(liveness).toHaveLength(3);
    for (const beat of liveness) {
      expect(beat).toMatchObject({ runId: 'r1', seq: 0, stepId: 'r1:0', group: 'long' });
      expect(beat).not.toHaveProperty('progress');
    }
    finish();
    await expect(result).resolves.toMatchObject({ status: 'completed', output: 'ok' });
    const settled = beats.length;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(beats).toHaveLength(settled);
  });

  it('sends none when the task does not ask (an older engine, a `timeoutMs` step)', async () => {
    vi.useFakeTimers();
    const beats: Heartbeat[] = [];
    let finish!: () => void;
    const done = new Promise<void>((r) => {
      finish = r;
    });
    const result = runStepHandler(
      task(),
      async () => {
        await done;
      },
      (b) => {
        beats.push(b);
      },
    );
    await vi.advanceTimersByTimeAsync(60_000);
    expect(beats).toHaveLength(1); // the pickup beat only
    finish();
    await result;
  });

  it('keeps `log.heartbeat(progress)` working next to them, and clamps a tiny interval', async () => {
    vi.useFakeTimers();
    const beats: Heartbeat[] = [];
    const result = runStepHandler(
      task({ livenessBeatMs: 1 }),
      async (_input, log) => {
        log.heartbeat({ done: 1, total: 2 });
        // Past the logger's own 5 s emission throttle.
        await new Promise((r) => setTimeout(r, 5_500));
        log.heartbeat({ done: 2, total: 2 });
        return 'ok';
      },
      (b) => {
        beats.push(b);
      },
    );
    await vi.advanceTimersByTimeAsync(5_600);
    await result;
    const progress = beats.filter((b) => b.progress !== undefined).map((b) => b.progress);
    expect(progress).toEqual([
      { done: 1, total: 2 },
      { done: 2, total: 2 },
    ]);
    // A 1 ms request is clamped to the floor: five beats in 5.5 s, not thousands.
    expect(beats.filter((b) => b.liveness)).toHaveLength(
      Math.floor(5_500 / MIN_STEP_LIVENESS_BEAT_MS),
    );
  });

  it('a failing beat publisher never breaks the step', async () => {
    vi.useFakeTimers();
    const result = runStepHandler(
      task({ livenessBeatMs: 1_000 }),
      async () => {
        await new Promise((r) => setTimeout(r, 3_500));
        return 'ok';
      },
      async () => {
        throw new Error('redis down');
      },
    );
    await vi.advanceTimersByTimeAsync(4_000);
    await expect(result).resolves.toMatchObject({ status: 'completed' });
  });
});

/** A transport whose "worker" only sends liveness beats for a step and never answers. */
class BeatingOnlyTransport implements Transport {
  readonly dispatched: RemoteTask[] = [];
  private beat?: (b: Heartbeat) => Promise<void>;
  private timers: ReturnType<typeof setInterval>[] = [];
  async dispatch(t: RemoteTask): Promise<void> {
    this.dispatched.push(t);
    this.timers.push(
      setInterval(() => {
        void this.beat?.({
          runId: t.runId,
          seq: t.seq,
          stepId: t.stepId,
          group: t.group,
          at: Date.now(),
          liveness: true,
        });
      }, 20),
    );
  }
  onResult(_h: (r: StepResult) => Promise<void>): void {}
  onHeartbeat(h: (b: Heartbeat) => Promise<void>): void {
    this.beat = h;
  }
  stop(): void {
    for (const t of this.timers) clearInterval(t);
  }
}

describe('the engine and liveness beats', () => {
  it('a `timeoutMs` step is not asked for them, and they never rearm its window', async () => {
    const store = new InMemoryStateStore();
    const transport = new BeatingOnlyTransport();
    const engine = new WorkflowEngine({ store, transports: [{ id: 't', transport }] });
    engine.register('wf', '1', async (ctx) => ctx.step('slow', {}, { timeoutMs: 200 }));
    try {
      const started = performance.now();
      await startRun(engine, 'wf', {}, 'run1');
      const run = await engine.waitForRun('run1', { timeoutMs: 5_000 });
      expect(performance.now() - started).toBeLessThan(3_000);
      expect(transport.dispatched[0]?.livenessBeatMs).toBeUndefined();
      // The window measures the handler's own beats: liveness beats arriving every 20 ms did not
      // keep it open.
      expect(run.status).toBe('failed');
      expect(run.error?.message).toMatch(/produced no result/);
    } finally {
      transport.stop();
      await engine.drain();
    }
  });
});
