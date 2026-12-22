/**
 * A BullMQ worker process for the lost-step recovery spec
 * (`test/engine/transports/bullmq/bullmq-lost-step-recovery.integration.spec.ts`), forked with
 * `node --import ./test/support/register-diagnostics-node.mjs` so the test can SIGKILL it mid-step,
 * the way an OOM kill takes a pod. It serves one step whose handler never returns and never calls
 * `log.heartbeat()`, and reports `{ started: attempt }` over IPC once the handler runs.
 */
import { BullMQTransport } from '../../src/transports/bullmq/bullmq-transport.js';
import { createBullMQDeps } from '../../src/transports/bullmq/deps.js';
import { createRedisBrokerDeps } from '../../src/transports/redis/broker.js';

if (!process.env.LOST_STEP_WORKER || !process.send) {
  throw new Error('lost-step-worker.ts is a child-process entry point; set LOST_STEP_WORKER');
}
const config = JSON.parse(process.env.LOST_STEP_WORKER) as {
  redisUrl: string;
  prefix: string;
  instanceId: string;
  step: string;
  broker?: 'bullmq' | 'redis';
};

const transport = new BullMQTransport({
  deps: await (config.broker === 'redis' ? createRedisBrokerDeps : createBullMQDeps)(
    config.redisUrl,
  ),
  prefix: config.prefix,
  instanceId: config.instanceId,
});
transport.handle(config.step, async () => {
  process.send?.({ started: true });
  await new Promise(() => {});
});
process.send({ ready: true });
