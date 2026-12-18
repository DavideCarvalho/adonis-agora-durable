import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import { stepCheckpoint } from '../../../src/checkpoints.js';
import { CodecStateStore } from '../../../src/codec-state-store.js';
import type { WorkflowRun } from '../../../src/interfaces.js';
import { LucidStateStore } from '../../../src/stores/lucid.js';
import { dbBackends } from '../../support/backends.js';

/**
 * `suspendRunReleasingLease`: a suspending turn's status write, its lease release (unless a wake asked
 * for another turn) and its re-check of what it waits on. One statement on Postgres and SQLite (UPDATE
 * … RETURNING); on MySQL, which has no RETURNING, the UPDATE and one read after it.
 */

const opened: Database[] = [];
afterEach(async () => {
  while (opened.length) await opened.pop()?.manager.closeAll();
});

const at = new Date('2026-12-01T00:00:00.000Z');
const run = (over: Partial<WorkflowRun> = {}): WorkflowRun => ({
  id: 'r1',
  workflow: 'wf',
  workflowVersion: '1',
  status: 'running',
  input: {},
  createdAt: at,
  updatedAt: at,
  ...over,
});
const suspend = {
  status: 'suspended' as const,
  wakeAt: 5_000,
  updatedAt: new Date(at.getTime() + 1),
};

describe.each(dbBackends({ mysql: true }))('on $name', ({ name, makeStoreDb }) => {
  async function store() {
    const db = await makeStoreDb();
    opened.push(db);
    const s = new LucidStateStore(db);
    await s.createRun(run());
    expect(await s.tryLockRun('r1', 'me', 10_000, 0)).toBe(true);
    return s;
  }

  it('is one statement (two on MySQL, which has no RETURNING)', async () => {
    const s = await store();
    await s.hasSignalWaiter('r1', 'warm'); // a first statement, so the column probes are done
    await s.suspendRunReleasingLease('r1', ['running'], suspend, 'me', []);
    await s.updateRun('r1', { status: 'running' });
    expect(await s.tryLockRun('r1', 'me', 10_000, 0)).toBe(true);
    const db = opened.at(-1) as Database;
    const sent: string[] = [];
    const client = db.connection().getWriteClient();
    const onQuery = (q: { sql: string }) => sent.push(q.sql);
    client.on('query', onQuery);
    try {
      const done = await s.suspendRunReleasingLease('r1', ['running'], suspend, 'me', [0]);
      expect(done).toEqual({ applied: true, released: true, settledSeqs: [] });
    } finally {
      client.off('query', onQuery);
    }
    expect(sent).toHaveLength(name === 'mysql' ? 2 : 1);
  });

  it('suspends and lets go of the lease, reporting the settled wait seqs', async () => {
    const s = await store();
    const cp = (seq: number, status: 'pending' | 'completed' | 'failed') =>
      stepCheckpoint({
        runId: 'r1',
        seq,
        name: `s${seq}`,
        kind: 'remote',
        status,
        attempts: 1,
        enqueuedAt: at,
        startedAt: at,
        finishedAt: at,
      });
    await s.saveCheckpoint(cp(0, 'completed'));
    await s.saveCheckpoint(cp(1, 'pending'));
    await s.saveCheckpoint(cp(2, 'failed'));
    const done = await s.suspendRunReleasingLease('r1', ['running'], suspend, 'me', [1, 2, 3]);
    expect(done).toEqual({ applied: true, released: true, settledSeqs: [2] });
    const r = await s.getRun('r1');
    expect(r?.status).toBe('suspended');
    expect(r?.wakeAt).toBe(5_000);
    expect(r?.lockedBy).toBeUndefined();
    expect(r?.lockedUntil).toBeUndefined();
  });

  it('keeps the lease while a wake asks for another turn', async () => {
    const s = await store();
    await s.updateRun('r1', { wakeRequestedAt: 123 });
    const done = await s.suspendRunReleasingLease('r1', ['running'], suspend, 'me', []);
    expect(done).toEqual({ applied: true, released: false, settledSeqs: [] });
    const r = await s.getRun('r1');
    expect(r?.status).toBe('suspended');
    expect(r?.lockedBy).toBe('me');
    expect(r?.lockedUntil).toBe(10_000);
    // As the separate release would answer now.
    expect(await s.releaseRunLockUnlessWakeRequested('r1', 'me')).toBe(false);
  });

  it("writes the suspend but leaves another owner's lease alone", async () => {
    const s = await store();
    const done = await s.suspendRunReleasingLease('r1', ['running'], suspend, 'stale', []);
    expect(done).toEqual({ applied: true, released: true, settledSeqs: [] });
    const r = await s.getRun('r1');
    expect(r?.status).toBe('suspended');
    expect(r?.lockedBy).toBe('me');
  });

  it('writes nothing and keeps the lease when the status guard does not match', async () => {
    const s = await store();
    await s.updateRun('r1', { status: 'cancelled' });
    const done = await s.suspendRunReleasingLease('r1', ['running'], suspend, 'me', [0]);
    expect(done).toEqual({ applied: false, released: false, settledSeqs: [] });
    const r = await s.getRun('r1');
    expect(r?.status).toBe('cancelled');
    expect(r?.lockedBy).toBe('me');
  });

  it('declines a patch that is terminal or touches the lease itself', async () => {
    const s = await store();
    expect(
      await s.suspendRunReleasingLease('r1', ['running'], { status: 'completed' }, 'me', []),
    ).toBeUndefined();
    expect(
      await s.suspendRunReleasingLease('r1', ['running'], { ...suspend, lockedBy: 'x' }, 'me', []),
    ).toBeUndefined();
    expect((await s.getRun('r1'))?.status).toBe('running');
  });

  it('is forwarded by the codec store', async () => {
    const s = await store();
    const codec = new CodecStateStore(s, {
      encode: (v: unknown) => v,
      decode: (v: unknown) => v,
    } as never);
    const done = await codec.suspendRunReleasingLease?.('r1', ['running'], suspend, 'me', []);
    expect(done).toEqual({ applied: true, released: true, settledSeqs: [] });
  });
});
