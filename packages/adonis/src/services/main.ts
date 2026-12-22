import { configProvider } from '@adonisjs/core';
import { type DurableConfig, defineConfig } from '../define_config.js';
import { WorkflowEngine } from '../engine.js';
import { DURABLE_RUN_GATEWAY } from '../role_bindings.js';
import type { RunGateway } from '../run-gateway/interface.js';
import { whenBootedApp } from './booted_app.js';

/**
 * The ACTIVE topology's {@link RunGateway} — the store-less-cluster read/control/start surface (design §8).
 * On `standalone`/`control-plane` it is the store-backed `StoreRunGateway`; on `tenant` it is the
 * `ProxyRunGateway` that round-trips over the wire. App/dashboard/CLI code reads the SAME object either
 * way, so store presence is invisible above this line:
 *
 * ```ts
 * import { runGateway } from '@adonis-agora/durable/services/main'
 * const run = await runGateway.getRun(runId)
 * ```
 */
let runGateway: RunGateway;

/**
 * The singleton {@link WorkflowEngine} — bound ONLY on the store topologies (`standalone`/`control-plane`).
 * A `tenant` pod owns no engine (structural isolation), so this stays `undefined` there; use
 * {@link runGateway} for topology-agnostic access.
 *
 * ```ts
 * import engine from '@adonis-agora/durable/services/main'
 * ```
 */
let engine: WorkflowEngine;

// Source the app from the provider-captured booted instance, NOT `@adonisjs/core/services/app` — a
// pnpm dual-package split can make that import resolve a non-booted core copy (undefined app). See
// {@link ./booted_app.js}. This waits for `DurableProvider.register()` (which feeds `booted_app`),
// then for the boot phase, preserving the eager top-level population consumers already rely on.
const app = await whenBootedApp();
await app.booted(async () => {
  const raw = app.config.get<unknown>('durable', {});
  const resolved = await configProvider.resolve<DurableConfig>(app, raw);
  const config = defineConfig(((resolved !== null ? resolved : raw) ?? {}) as DurableConfig);
  const topology = config.topology ?? 'standalone';
  runGateway = await app.container.make(DURABLE_RUN_GATEWAY);
  // Expose the engine only for store topologies — a tenant pod has no engine binding to resolve.
  if (topology !== 'tenant') {
    engine = await app.container.make(WorkflowEngine);
  }
});

/**
 * Reload `config/durable.ts` without a redeploy (the same entry point as `engine.reload()`). With no
 * argument the stored config source (a plain object or `configProvider.create(...)`) is resolved
 * again; pass a config to apply one directly. Returns the applied config; invalid configs and
 * failing driver factories reject while the previous config keeps working. A `tenant` pod has no
 * engine and rejects with a clear error.
 */
async function reload(nextConfig?: DurableConfig): Promise<DurableConfig> {
  if (!engine) {
    throw new Error(
      '[@adonis-agora/durable] reload() is not supported on the "tenant" topology (no WorkflowEngine); restart the app to change its config',
    );
  }
  return engine.reload(nextConfig);
}

export { engine as default, reload, runGateway };
