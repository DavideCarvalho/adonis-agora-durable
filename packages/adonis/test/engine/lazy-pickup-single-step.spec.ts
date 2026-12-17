import { describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { RemoteTask, StepResult, Transport } from '../../src/interfaces.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * A single dispatched step the run durably suspends on (no `timeoutMs`) asks its worker for the lazy
 * pickup beat, as a fan step does: nothing waits on the beat, so a step that settles within the grace
 * period publishes none. Under a silence window short enough for that grace to matter, it asks for
 * the beat at pickup as before; a step with `timeoutMs` (whose window the beat hands over) too.
 */

class CapturingTransport implements Transport {
  readonly dispatched: RemoteTask[] = [];
  async dispatch(task: RemoteTask): Promise<void> {
    this.dispatched.push(task);
  }
  onResult(_handler: (r: StepResult) => Promise<void>): void {}
  onHeartbeat(): void {}
}

async function dispatchedWith(deps: { remoteRedispatchMs?: number; lostStepRecoveryMs?: number }) {
  const transport = new CapturingTransport();
  const engine = new WorkflowEngine({
    store: new InMemoryStateStore(),
    transports: [{ id: 't', transport }],
    reconcileMs: 0,
    ...deps,
  });
  engine.register('wf', '1', async (ctx) => ctx.step('ext.ping', {}));
  await startRun(engine, 'wf', {}, 'r1');
  await engine.drain(1000);
  const [task] = transport.dispatched;
  if (!task) throw new Error('expected a dispatched task');
  return task;
}

describe('the pickup beat of a single dispatched step', () => {
  it('is lazy under the default lost-step recovery', async () => {
    expect((await dispatchedWith({})).lazyPickupBeat).toBe(true);
  });

  it('is lazy with the recovery off', async () => {
    expect((await dispatchedWith({ lostStepRecoveryMs: 0 })).lazyPickupBeat).toBe(true);
  });

  it('is sent at pickup under a short silence window', async () => {
    expect((await dispatchedWith({ remoteRedispatchMs: 2_000 })).lazyPickupBeat).toBeUndefined();
  });
});
