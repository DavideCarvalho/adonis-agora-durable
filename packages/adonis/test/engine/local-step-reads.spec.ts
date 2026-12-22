import { describe, expect, it } from 'vitest';
import { stepCheckpoint } from '../../src/checkpoints.js';
import { WorkflowEngine } from '../../src/engine.js';
import { NonDeterminismError } from '../../src/errors.js';
import type { StepCheckpoint } from '../../src/interfaces.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * A fresh local step reads nothing from the store: the turn's snapshot holds every checkpoint the run
 * had when the turn took its lease, and only the run's own execution writes a local step's position.
 */

/** An in-memory store that counts its single-checkpoint reads. */
class CountingStore extends InMemoryStateStore {
  reads = 0;
  override async getCheckpoint(runId: string, seq: number): Promise<StepCheckpoint | null> {
    this.reads += 1;
    return super.getCheckpoint(runId, seq);
  }
}

describe('a fresh local step', () => {
  it('reads no checkpoint from the store: the turn snapshot answers for its position', async () => {
    const store = new CountingStore();
    const engine = new WorkflowEngine({ store });
    engine.register('five', '1', async (ctx) => {
      let last = 0;
      for (let i = 1; i <= 5; i += 1) last = await ctx.localStep(`s${i}`, async () => last + 1);
      const at = await ctx.now();
      return { last, at: typeof at };
    });
    const result = await startRun(engine, 'five', {}, 'r1');
    expect(result.status).toBe('completed');
    expect(result.output).toEqual({ last: 5, at: 'number' });
    expect(store.reads).toBe(0);
  });

  it('still replays a step recorded before the turn, and runs only the rest', async () => {
    const store = new CountingStore();
    const engine = new WorkflowEngine({ store });
    const ran: string[] = [];
    engine.register('wf', '1', async (ctx) => {
      const a = await ctx.localStep('a', async () => {
        ran.push('a');
        return 1;
      });
      const b = await ctx.localStep('b', async () => {
        ran.push('b');
        return a + 1;
      });
      return b;
    });
    // A crashed earlier execution completed `a` and left `b` running.
    const now = new Date();
    await store.createRun({
      id: 'r1',
      workflow: 'wf',
      workflowVersion: '1',
      status: 'running',
      input: {},
      createdAt: now,
      updatedAt: now,
    });
    const base = { runId: 'r1', kind: 'local' as const, attempts: 1, enqueuedAt: now };
    await store.saveCheckpoint(
      stepCheckpoint({
        ...base,
        seq: 0,
        name: 'a',
        status: 'completed',
        output: 7,
        startedAt: now,
        finishedAt: now,
      }),
    );
    await store.saveCheckpoint(
      stepCheckpoint({
        ...base,
        seq: 1,
        name: 'b',
        status: 'running',
        startedAt: now,
        finishedAt: now,
      }),
    );
    const result = await engine.resume('r1');
    expect(result?.status).toBe('completed');
    expect(result?.output).toBe(8);
    expect(ran).toEqual(['b']);
  });

  it('still refuses a position an earlier execution recorded under another name', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store });
    engine.register('wf', '1', async (ctx) => ctx.localStep('renamed', async () => 1));
    const now = new Date();
    await store.createRun({
      id: 'r1',
      workflow: 'wf',
      workflowVersion: '1',
      status: 'running',
      input: {},
      createdAt: now,
      updatedAt: now,
    });
    await store.saveCheckpoint(
      stepCheckpoint({
        runId: 'r1',
        seq: 0,
        name: 'original',
        kind: 'local',
        status: 'running',
        attempts: 1,
        enqueuedAt: now,
        startedAt: now,
        finishedAt: now,
      }),
    );
    const result = await engine.resume('r1');
    expect(result?.status).toBe('failed');
    expect(result?.error?.message).toContain(
      new NonDeterminismError('r1', 0, 'renamed', 'original').message,
    );
  });
});
