import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import { stepCheckpoint } from '../../../src/checkpoints.js';
import type { WorkflowRun } from '../../../src/interfaces.js';
import { SINGLETON_ADMITTED_TAG } from '../../../src/singleton-admission.js';
import { LucidStateStore } from '../../../src/stores/lucid.js';
import { dbBackends } from '../../support/backends.js';

/**
 * The hot path's Postgres-style texts on every dialect that takes them: `= any(?)` over an array
 * (several items, one, none), identifiers quoted for the dialect while a quote inside a string literal
 * stays as written, and a statement run again (SQLite keeps it prepared).
 */

const opened: Database[] = [];
afterEach(async () => {
  while (opened.length) await opened.pop()?.manager.closeAll();
});

const at = new Date('2026-12-01T00:00:00.000Z');
const run = (id: string, over: Partial<WorkflowRun> = {}): WorkflowRun => ({
  id,
  workflow: 'wf',
  workflowVersion: '1',
  status: 'running',
  input: {},
  createdAt: at,
  updatedAt: at,
  ...over,
});

describe.each(dbBackends({ mysql: true }))('the hot path on $name', ({ makeStoreDb }) => {
  async function store() {
    const db = await makeStoreDb();
    opened.push(db);
    return new LucidStateStore(db);
  }

  it('compares against an array of statuses, one status, or none', async () => {
    const s = await store();
    await s.createRun(run('r1'));
    expect(await s.updateRunIf('r1', ['pending', 'running', 'suspended'], {})).toBe(true);
    expect(await s.updateRunIf('r1', ['running'], {})).toBe(true);
    expect(await s.updateRunIf('r1', [], {})).toBe(false);
    expect(await s.updateRunIf('r1', ['pending'], { status: 'suspended' })).toBe(false);
    for (let i = 0; i < 3; i += 1) {
      // Run again and again: the same statement, reused.
      expect(await s.updateRunIf('r1', ['running', 'suspended'], { updatedAt: new Date() })).toBe(
        true,
      );
    }
    for (const seq of [0, 1, 2]) {
      await s.saveCheckpoint(
        stepCheckpoint({
          runId: 'r1',
          seq,
          name: `s${seq}`,
          kind: 'local',
          status: seq === 1 ? 'failed' : 'completed',
          attempts: 1,
          enqueuedAt: at,
          startedAt: at,
          finishedAt: at,
        }),
      );
    }
    expect(await s.countCheckpoints?.('r1', 0, 2, ['completed', 'failed'])).toBe(3);
    expect(await s.countCheckpoints?.('r1', 0, 2, ['failed'])).toBe(1);
    expect(await s.countCheckpoints?.('r1', 0, 2, [])).toBe(0);
  });

  it('keeps a quote inside a string literal as written (the singleton marker guard)', async () => {
    const s = await store();
    await s.createRun(run('r1', { tags: ['a', SINGLETON_ADMITTED_TAG] }));
    await s.createRun(run('r2', { tags: ['a'] }));
    expect(await s.updateRunIf('r1', ['running'], { status: 'completed' })).toBe(true);
    expect(await s.updateRunIf('r2', ['running'], { status: 'completed' })).toBe(true);
    expect((await s.getRun('r1'))?.tags).toEqual(['a']);
    expect((await s.getRun('r2'))?.tags).toEqual(['a']);
  });
});
