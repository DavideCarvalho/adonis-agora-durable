import { describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { WorkflowRun } from '../../src/interfaces.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * A run taken from the run queue (`runEnqueued`) is leased and read in one store call when the store
 * can (`tryLockRunAndGet`), and its turn starts from that read: no read before the lease, no re-read
 * after it. A finished run gives the lease straight back; a run leased elsewhere is left to its holder.
 */

/**
 * Counts the run reads and leases the engine asks for (not the ones inside a lease-and-read), up to
 * the turn's terminal write: what a lifecycle publish does after it is not the pickup's.
 */
class CountingStore extends InMemoryStateStore {
  calls: string[] = [];
  private inside = 0;
  private settled = false;
  constructor() {
    super({ roundTripMethods: true });
    // Both lease-and-read calls (`beginTurn` when the store has it, else `tryLockRunAndGet`) count as
    // one call; what they do inside is theirs.
    const lockAndGet = this.tryLockRunAndGet as NonNullable<InMemoryStateStore['tryLockRunAndGet']>;
    (this as { tryLockRunAndGet: typeof lockAndGet }).tryLockRunAndGet = async (...args) => {
      this.note('leaseAndRead');
      this.inside += 1;
      try {
        return await lockAndGet(...args);
      } finally {
        this.inside -= 1;
      }
    };
    const begin = this.beginTurn as NonNullable<InMemoryStateStore['beginTurn']>;
    (this as { beginTurn: typeof begin }).beginTurn = async (...args) => {
      this.note('leaseAndRead');
      this.inside += 1;
      try {
        return await begin(...args);
      } finally {
        this.inside -= 1;
      }
    };
  }
  private note(call: string): void {
    if (this.inside === 0 && !this.settled) this.calls.push(call);
  }
  override async getRun(runId: string): Promise<WorkflowRun | null> {
    this.note('getRun');
    return super.getRun(runId);
  }
  override async tryLockRun(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<boolean> {
    this.note('tryLockRun');
    return super.tryLockRun(runId, owner, leaseUntilMs, nowMs);
  }
  override async updateRunIf(
    runId: string,
    expected: WorkflowRun['status'][],
    patch: Partial<WorkflowRun>,
  ): Promise<boolean> {
    const applied = await super.updateRunIf(runId, expected, patch);
    if (applied && patch.status === 'completed') this.settled = true;
    return applied;
  }
}

const at = new Date('2026-12-01T00:00:00.000Z');
const pending = (id: string, status: WorkflowRun['status'] = 'pending'): WorkflowRun => ({
  id,
  workflow: 'wf',
  workflowVersion: '1',
  status,
  input: { n: 2 },
  createdAt: at,
  updatedAt: at,
});

function engineOn(store: CountingStore) {
  const engine = new WorkflowEngine({ store, instanceId: 'me' });
  engine.register('wf', '1', async (ctx, input) =>
    ctx.localStep('double', async () => (input as { n: number }).n * 2),
  );
  return engine;
}

describe('a run taken from the run queue', () => {
  it('is leased and read in one call, and its turn reads it no more', async () => {
    const store = new CountingStore();
    const engine = engineOn(store);
    await store.createRun(pending('r1'));
    await engine.runEnqueued({ runId: 'r1', reason: 'start' });
    const before = [...store.calls];
    await engine.drain(1000);
    const run = await store.getRun('r1');
    expect(run?.status).toBe('completed');
    expect(run?.output).toBe(4);
    // The turn let go of its lease (a lifecycle publish may hold its own, under another owner).
    expect(run?.lockedBy).not.toBe('me');
    // The pickup: the one lease-and-read, then the turn, which reads the run no more.
    expect(before[0]).toBe('leaseAndRead');
    expect(before.filter((c) => c === 'leaseAndRead')).toHaveLength(1);
    expect(before).not.toContain('tryLockRun');
    expect(before).not.toContain('getRun');
  });

  it('gives the lease of a finished run straight back', async () => {
    const store = new CountingStore();
    const engine = engineOn(store);
    await store.createRun(pending('r1', 'completed'));
    await engine.runEnqueued({ runId: 'r1', reason: 'wake' });
    await engine.drain(1000);
    const run = await store.getRun('r1');
    expect(run?.status).toBe('completed');
    expect(run?.lockedBy).toBeUndefined();
  });

  it('leaves a run leased elsewhere to its holder', async () => {
    const store = new CountingStore();
    const engine = engineOn(store);
    await store.createRun(pending('r1'));
    expect(await store.tryLockRun('r1', 'other', Date.now() + 60_000, Date.now())).toBe(true);
    await engine.runEnqueued({ runId: 'r1', reason: 'start' });
    const run = await store.getRun('r1');
    expect(run?.status).toBe('pending');
    expect(run?.lockedBy).toBe('other');
  });

  it('an in-process pickup (runOne) is leased and read in one call too', async () => {
    const store = new CountingStore();
    const engine = engineOn(store);
    await store.createRun(pending('r1'));
    await engine.runOne('r1');
    const before = [...store.calls];
    await engine.drain(1000);
    expect((await store.getRun('r1'))?.status).toBe('completed');
    expect(before[0]).toBe('leaseAndRead');
    expect(before).not.toContain('tryLockRun');
    expect(before).not.toContain('getRun');
  });
});
