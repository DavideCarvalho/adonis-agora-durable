import { pathToFileURL } from 'node:url';
import type { ApplicationService } from '@adonisjs/core/types';
import type { AdmissionContext } from '../src/admissions/factory.js';
import { type DurableTenantIdentity, resolveDurableTenant } from '../src/authkit-tenant.js';
import { mergeSchedules, runWorkerLoop, type WorkerLogger } from '../src/commands/worker.js';
import type { ControlPlaneConfig, TenantConfig } from '../src/config_types.js';
import { startConsoleChannelWithWorker } from '../src/console-channel-start.js';
import {
  ConsoleChannelError,
  type ConsoleTokenVerifier,
  consoleCommandPublicKey,
} from '../src/control-plane-redis/console-auth.js';
import {
  authkitClientOf,
  cryptoRuntimeOf,
  publishConsoleKey,
} from '../src/control-plane-redis/console-crypto.js';
import {
  APP_UNAUTHENTICATED,
  type AppConsoleResolution,
  ConsoleAuthConfigError,
  resolveAppConsoleAuth,
} from '../src/control-plane-redis/console-resolve.js';
import type { ControlPlaneContext } from '../src/control-planes/factory.js';
import { sealDurableCopies } from '../src/copy-guard.js';
import {
  answerConsoleCommands,
  CAPABILITIES_REQUIRED,
  consoleAppKey,
} from '../src/dashboard/federation.js';
import { storeDashboardEngine } from '../src/dashboard/gateway-adapter.js';
import type { DurableConfig, DurableConsoleCommandsConfig } from '../src/define_config.js';
import { stopDiagnosticsDeliveries } from '../src/diagnostics/transport.js';
import { discoveryRoots, type RootedBarrel } from '../src/discovery-roots.js';
import { registerDoctorChecks } from '../src/doctor/agora_doctor.js';
import { durableDoctorChecks } from '../src/doctor/checks.js';
import { parseDuration } from '../src/duration.js';
import { attachEventTriggerBridge, type EmitterLike } from '../src/event-trigger-bridge.js';
import {
  type AdmissionBackend,
  attachDurableDiagnostics,
  type ControlPlane,
  InMemoryStateStore,
  InMemoryTransport,
  type OnDemandTransports,
  ProxyRunGateway,
  type RunGateway,
  RunRequestResponder,
  registerStepsFromBarrel,
  registerStepsFromDir,
  registerWorkflowsFromBarrel,
  registerWorkflowsFromDir,
  resolveTenantToken,
  resolveTenantVerifier,
  type StateStore,
  type StepServer,
  type StepsBarrel,
  type StoreContext,
  StoreRunGateway,
  type Transport,
  type TransportContext,
  type WakeBus,
  WorkflowEngine,
  type WorkflowEngineDeps,
  type WorkflowMeta,
  type WorkflowsBarrel,
} from '../src/index.js';
import { MESSAGE_KEY_PATH } from '../src/messages/tenant-keys.js';
import {
  DURABLE_RUN_GATEWAY,
  DURABLE_RUN_REQUEST_RESPONDER,
  DURABLE_TRANSPORT,
  DURABLE_WORKER_RUNTIME,
  descriptorRedisFrom,
  hasProxyCapability,
  hasResponderCapability,
  NOOP_RUN_DISPATCHER,
} from '../src/role_bindings.js';
import { messageKeyRoute } from '../src/run-gateway/message-key-route.js';
import { tenantScopedGateway } from '../src/run-gateway/tenant-scoped-gateway.js';
import { enableRunTraceScope } from '../src/run-trace.js';
import { resolveSchedules } from '../src/scheduler.js';
import { setBootedApp } from '../src/services/booted_app.js';
import { describeStackUse, durableStackUses } from '../src/stack.js';
import { wakeBusLogHooks } from '../src/stores/lucid-wake-bus.js';
import { registerControlPlaneWatcher } from '../src/telescope/watcher.js';
import { contextEngineTenancy, tenancyEnabled } from '../src/tenancy.js';
import {
  NoopWorkerRegistry,
  RedisWorkerRegistry,
  type WorkerRegistry,
  WorkerRuntime,
  type WorkerTransport,
} from '../src/worker-runtime/index.js';

/** The read view of `@adonis-agora/context`'s accessor, read structurally from its global slot. */
interface ContextAccessorLike {
  get(): Record<string, unknown> | undefined;
}
const CONTEXT_ACCESSOR = Symbol.for('@agora/context:accessor');

/**
 * Global slot `@adonis-agora/diagnostics/otel` publishes its `otelTraceparent` under: a
 * `() => string | undefined` returning the active OTel span's W3C `traceparent`.
 * Read structurally so durable continues the OpenTelemetry trace on remote steps
 * with zero config when OTel is installed — and no hard dependency when it is not.
 */
const OTEL_TRACEPARENT = Symbol.for('@agora/otel:traceparent');

/** `@adonis-agora/diagnostics`'s emit capability slot (set at that package's module load when installed). */
const DIAGNOSTICS_EMIT = Symbol.for('@agora/diagnostics:emit');

/**
 * Wires `@adonis-agora/durable` into the AdonisJS application, branching on the config's `topology` (design
 * §5) so a **store-less cluster** boots per topology:
 *
 * - **`standalone`** (default — a config with no `topology` lands here, byte-identical to today): the
 *   store-backed {@link WorkflowEngine} + a {@link StoreRunGateway} + the embedded worker (app/steps
 *   served in-process) + the engine's in-process run dispatcher.
 * - **`control-plane`**: the same store-backed engine + `StoreRunGateway`, but a PURE coordinator — no
 *   embedded worker (app/steps are NOT served here) and a no-op run dispatcher (a started run stays
 *   `pending` for the poll loop). When the transport carries the P4 methods, a
 *   {@link RunRequestResponder} is bound + started so tenant pods can round-trip to it.
 * - **`tenant`**: NO store-backed engine and NO store binding (structural isolation, design §5) — a
 *   {@link ProxyRunGateway} (read/control/start over the wire) plus, for a worker pod, a
 *   {@link WorkerRuntime} the `durable:worker` command drives.
 *
 * `services/main` exposes the ACTIVE topology's {@link RunGateway} under {@link DURABLE_RUN_GATEWAY}, so
 * app/dashboard code is identical whether or not a store is present.
 *
 * Store topologies keep the historical binding, so nothing that resolves the engine directly changes:
 * ```ts
 * const engine = await app.container.make(WorkflowEngine)
 * engine.register('order', '1', async (ctx) => { ... })
 * await engine.start('order', input, runId)
 * ```
 */
/** How long after boot an onError route unserved at boot is checked again before it is reported. */
const UNSERVED_ROUTES_RECHECK_MS = 30_000;

export default class DurableProvider {
  #detachDiagnostics: (() => void) | null = null;
  #runTraceScopeEnabled = false;
  #transport: (Transport & { close?: () => Promise<void> }) | null = null;
  /** The `transportPool` transports built alongside {@link #transport}, and the transports built on
   *  demand when a step first pins one, closed with it on shutdown. */
  #pooledTransports: Array<Transport & { close?: () => Promise<void> }> = [];
  /** Set by `shutdown()`: a transport whose on-demand build finishes after it is closed at once. */
  #shuttingDown = false;
  #controlPlane: (ControlPlane & { close?: () => Promise<void> }) | null = null;
  /** The push-wakeup channel's listening connection, closed on shutdown. */
  #wakeBus: WakeBus | null = null;
  /** How this app answers the federated console, once it does (the doctor reads it). */
  #consoleAnswering: AppConsoleResolution | undefined;
  /** Opens the console channel prepared at boot (in `ready()`, or when a worker loop starts). */
  #startConsoleCommands: (() => Promise<void>) | undefined;
  #responder: RunRequestResponder | null = null;
  /** Memoized tenant transport so the ProxyRunGateway + WorkerRuntime share ONE broker connection. */
  #tenantTransportPromise: Promise<Transport & { close?: () => Promise<void> }> | null = null;
  /** A tenant pod's `tenant` block with authkit-client's partition/token filled in, resolved once. */
  #tenantIdentityPromise: Promise<
    DurableTenantIdentity<NonNullable<TenantConfig['tenant']>>
  > | null = null;
  /** Resolves the embedded loop's stop signal on shutdown. Null when no embedded worker runs. */
  #stopEmbeddedWorker: (() => void) | null = null;
  /** The embedded loop itself, awaited on shutdown so it drains before the transport closes. */
  #embeddedWorkerLoop: Promise<unknown> | null = null;
  /** The store-backed engine once resolved (store topologies), drained on shutdown. */
  #engine: WorkflowEngine | null = null;
  /** The shutdown budget: `worker.drainTimeoutMs`, else `drainTimeoutMs`, else 10s. */
  #drainTimeoutMs = 10_000;

  constructor(protected app: ApplicationService) {}

  register() {
    // Two installs of this package in one process (a pnpm peer-variant split) each carry their own
    // WorkflowEngine class, and workflows from the second one cannot resolve the engine bound here.
    // Fail the boot naming both, and make a copy that loads later fail on load.
    sealDurableCopies();
    // Hand the booted app to `services/main` so its eager population reads the SAME @adonisjs/core
    // copy bin/server booted, never a pnpm-split non-booted one (see services/booted_app.ts).
    setBootedApp(this.app);
    const config = this.app.config.get<DurableConfig>('durable', {});
    // Describe the selected drivers with the app's defaults resolved (the default Lucid
    // connection and its client), for telescope's Architecture page.
    describeStackUse(config, durableStackUses(config, this.app.config));
    const topology = config.topology ?? 'standalone';
    if (topology === 'tenant') {
      this.#registerTenantTopology(config as TenantConfig);
    } else {
      // A process that must not drive runs cannot host the loop that drives them.
      if (config.drive === false && config.worker?.embedded) {
        throw new Error(
          '@agora/durable: `drive: false` and `worker: { embedded: true }` contradict each other — the embedded worker loop drives runs in this process. Drop one: keep `drive: false` on web pods and run `node ace durable:work` elsewhere, or keep the embedded worker and remove `drive: false`.',
        );
      }
      this.#drainTimeoutMs = config.worker?.drainTimeoutMs ?? config.drainTimeoutMs ?? 10_000;
      this.#registerStoreTopology(config, topology);
    }
  }

  // ---------------------------------------------------------------------------
  // store topologies — standalone / control-plane
  // ---------------------------------------------------------------------------

  /** Bind the store-backed engine, its {@link StoreRunGateway}, and (P4-capable transports) the
   *  operator-side {@link RunRequestResponder}. Shared by `standalone` and `control-plane`. */
  #registerStoreTopology(config: DurableConfig, topology: 'standalone' | 'control-plane') {
    // The active RunGateway = the store-backed gateway wrapping the local engine (design §8).
    this.app.container.singleton(DURABLE_RUN_GATEWAY, async () => {
      const engine = await this.app.container.make(WorkflowEngine);
      return new StoreRunGateway(engine, { topology });
    });

    // Operator-side responder. Only meaningful when the transport carries the P4 store-less methods
    // (broker transports only); returns `null` otherwise. `boot()` gates on the SAME capability, so this
    // factory is only ever resolved when it can produce a live responder.
    this.app.container.singleton(
      DURABLE_RUN_REQUEST_RESPONDER,
      async (): Promise<RunRequestResponder | null> => {
        const engine = await this.app.container.make(WorkflowEngine);
        const transport = this.#transport;
        if (!hasResponderCapability(transport)) return null;
        const gateway = await this.app.container.make(DURABLE_RUN_GATEWAY);
        const verifyOption = (config as ControlPlaneConfig).verifyTenant;
        // Classes (and lazy-imported ones) are built through the container, so `@inject()` works.
        const verifyTenant = verifyOption
          ? resolveTenantVerifier(verifyOption, (Class) => this.app.container.make(Class))
          : undefined;
        return new RunRequestResponder(transport, gateway, {
          ...(verifyTenant ? { verifyTenant } : {}),
          // Only an explicit control plane is a tenant deployment; a standalone app boots quietly.
          warnWithoutVerifier: topology === 'control-plane',
          // Republish the engine's lifecycle events, scoped by namespace, so tenants can live-tail.
          subscribeEngineEvents: (listener) => engine.subscribe(listener),
        });
      },
    );

    // Publish the engine's task transport so the store-agnostic dashboard fleet-health panel can enumerate
    // the LIVE worker fleet off it (design §10). Resolving the engine first guarantees `#transport` is set
    // (the engine factory assigns it). A broker transport carries `listWorkerGroups`/`listWorkerDescriptors`;
    // an in-process one doesn't, so the panel degrades to diagnostics-only — no special-casing needed here.
    this.app.container.singleton(DURABLE_TRANSPORT, async (): Promise<Transport> => {
      await this.app.container.make(WorkflowEngine);
      // Non-null after the engine factory ran; `#resolveTransport` always yields a transport (in-memory
      // default when none is configured).
      return this.#transport as Transport;
    });

    // Register the engine LAST: a naive/legacy container double (see durable_provider.spec) captures a
    // SINGLE factory, overwritten on each singleton() call, so binding WorkflowEngine last keeps
    // make(WorkflowEngine) resolving the engine. The real AdonisJS container is key-aware — order is
    // irrelevant there; this only shields the test double.
    this.#registerEngine(config, topology);
  }

  /** Bind the store-backed {@link WorkflowEngine} singleton (today's build), applying the topology's run
   *  dispatcher default: `control-plane` gets the no-op dispatcher (pure coordinator); `standalone`
   *  keeps the engine's in-process default (embedded worker). An explicit `config.runDispatcher` wins. */
  #registerEngine(config: DurableConfig, topology: 'standalone' | 'control-plane') {
    this.app.container.singleton(WorkflowEngine, async () => {
      const accessor = (globalThis as Record<symbol, unknown>)[CONTEXT_ACCESSOR] as
        | ContextAccessorLike
        | undefined;
      const otelTraceparent = (globalThis as Record<symbol, unknown>)[OTEL_TRACEPARENT] as
        | (() => string | undefined)
        | undefined;

      const ctx: TransportContext & StoreContext & ControlPlaneContext & AdmissionContext = {
        app: this.app,
        ...(config.schema !== undefined ? { schema: config.schema } : {}),
      };
      // An absent namespace is the default pool on a standalone engine, and the operator (every pool)
      // only on a control plane: a standalone process sharing a store with other pools must never
      // drive their runs.
      const namespace = config.namespace ?? (topology === 'standalone' ? 'default' : undefined);
      const store = await this.#resolveStore(config, ctx, namespace);
      const transport = await this.#resolveTransport(config, ctx);
      // `transportPool`: extra transports built alongside the selected one, in failover order, so a
      // step can pin them by name. Each gets the same consumer deferral below and is closed on shutdown.
      const pooled: Array<{ id: string; transport: Transport }> = [];
      for (const name of config.transportPool ?? []) {
        if (name === config.transport || pooled.some((p) => p.id === name)) continue;
        if (!config.transports?.[name]) {
          throw new Error(
            `@agora/durable: config.transportPool lists "${name}", but config.transports.${name} is not defined`,
          );
        }
        pooled.push({ id: name, transport: await this.#resolveTransport(config, ctx, name) });
      }
      this.#pooledTransports = pooled.map((p) => p.transport);
      // Console/REPL processes must not become broker consumers (`consumers: 'auto'`, the default):
      // a one-off `node ace` process that subscribes competes with the worker fleet for point-to-point
      // jobs — it claims steps it dies with, steals results addressed to the real engine, and a boot
      // command with queued jobs never exits (the burst-drain loop keeps feeding it). Deferring keeps
      // such a process a pure producer; `durable:work` re-enables consumption for itself via
      // `engine.startConsumers()`. Web/test processes keep today's eager behavior, as does
      // `consumers: 'always'`, while `consumers: 'never'` defers unconditionally — a pure producer
      // in every environment. Transports without `deferConsumers` (in-process) are unaffected.
      // Optional call: naive test doubles of ApplicationService may not carry getEnvironment.
      const environment = this.app.getEnvironment?.();
      const oneOff = environment === 'console' || environment === 'repl';
      const deferConsumers =
        config.consumers === 'never' || ((config.consumers ?? 'auto') === 'auto' && oneOff);
      if (deferConsumers) {
        transport.deferConsumers?.();
        for (const p of pooled) p.transport.deferConsumers?.();
      }
      // The rest of `transports` is built on demand: the first time a step pins one, it is built
      // with the same treatment as the pool above (deferral here; namespace, handlers and consumer
      // start by the engine) and joins the pool after it, so unpinned steps keep their failover order.
      const bootBuilt = [
        ...(config.transport ? [config.transport] : []),
        ...pooled.map((p) => p.id),
      ];
      const configured = Object.keys(config.transports ?? {});
      const onDemandIds = configured.filter((name) => !bootBuilt.includes(name));
      // Passed whenever `transports` is configured, even with every entry built at boot, so a pin to
      // an unknown name fails naming the configured ones.
      const logger = configured.length > 0 ? await this.#resolveLogger() : undefined;
      const onDemandTransports: OnDemandTransports | undefined =
        configured.length > 0
          ? {
              ids: onDemandIds,
              describe: 'built on demand from config.transports',
              hint: `Define it in \`transports\` in config/durable.ts (configured: ${
                configured.map((name) => `"${name}"`).join(', ') || 'none'
              }).`,
              build: async (id) => {
                const built = (await this.#resolveTransport(config, ctx, id)) as Transport & {
                  close?: () => Promise<void>;
                };
                if (this.#shuttingDown) {
                  await built.close?.();
                  throw new Error(
                    `@agora/durable: transport "${id}" was built while shutting down`,
                  );
                }
                if (deferConsumers) built.deferConsumers?.();
                this.#pooledTransports.push(built);
                logger?.info(`[@adonis-agora/durable] transport "${id}" built on demand`);
                return built;
              },
            }
          : undefined;
      // Hold the transport so `shutdown()` can release broker workers/connections cleanly.
      this.#transport = transport;
      const controlPlane = await this.#resolveControlPlane(config, ctx);
      // Hold the control plane so `shutdown()` can tear down its subscriber connection cleanly.
      this.#controlPlane = controlPlane;
      // Like the consumers above: a console/REPL process (an ace command) publishes on the control
      // plane but does not subscribe — a subscriber connection it opens would keep the command from
      // exiting. `durable:work` subscribes when its loop starts (`engine.startConsumers()`).
      if (oneOff && config.consumers !== 'always') controlPlane?.deferSubscriptions?.();
      const admission = await this.#resolveAdmission(config, ctx);
      // Push wakeups (2.0, `wakeups: 'push'`, the default): without a control plane (whose `enqueued`
      // message already does it), a Postgres store carries "there is work" between instances over
      // LISTEN/NOTIFY. A one-off process only publishes. Hints only: the poll stays the backstop.
      const listen = !(oneOff && config.consumers !== 'always');
      const wakeStore = store as StateStore & {
        createWakeBus?: (o?: {
          listen?: boolean;
          onError?: (error: unknown) => void;
          onConnect?: () => void;
        }) => WakeBus | undefined;
      };
      const wakeBus =
        config.wakeups !== 'poll' && !controlPlane && wakeStore.createWakeBus
          ? wakeStore.createWakeBus({
              listen,
              // A listener outage is logged once, and its recovery once: the poll covers the gap. (A
              // process that only publishes starts listening when a worker loop starts in it.)
              ...wakeBusLogHooks(await this.#resolveLogger()),
            })
          : undefined;
      this.#wakeBus = wakeBus ?? null;

      const deps: WorkflowEngineDeps = {
        store,
        // A named pool when the config names a transport, so `ctx.step(..., { transport: name })`
        // resolves the selected one (and `transportPool`'s) by its config key.
        ...(config.transport
          ? { transports: [{ id: config.transport, transport }, ...pooled] }
          : { transport }),
        ...(onDemandTransports ? { onDemandTransports } : {}),
        ...(controlPlane ? { controlPlane } : {}),
        ...(wakeBus ? { wakeBus } : {}),
        ...(config.leaseMs !== undefined ? { leaseMs: config.leaseMs } : {}),
        ...(config.instanceId ? { instanceId: config.instanceId } : {}),
        ...(namespace !== undefined ? { namespace } : {}),
        ...(config.maxRecoveryAttempts !== undefined
          ? { maxRecoveryAttempts: config.maxRecoveryAttempts }
          : {}),
        ...(config.unregisteredWorkflowGraceMs !== undefined
          ? { unregisteredWorkflowGraceMs: config.unregisteredWorkflowGraceMs }
          : {}),
        ...(config.compensationRetries !== undefined
          ? { compensationRetries: config.compensationRetries }
          : {}),
        ...(config.compensationTimeoutMs !== undefined
          ? { compensationTimeoutMs: config.compensationTimeoutMs }
          : {}),
        ...(config.retention !== undefined ? { retention: parseRetention(config.retention) } : {}),
        ...(config.retention?.policies?.length
          ? {
              retentionPolicies: config.retention.policies.map((p) => {
                if (p.maxAge === undefined && p.maxCount === undefined) {
                  throw new Error(
                    '@agora/durable: each retention policy must set maxAge and/or maxCount',
                  );
                }
                if (
                  p.maxCount !== undefined &&
                  !(Number.isInteger(p.maxCount) && p.maxCount >= 0)
                ) {
                  throw new Error(
                    `@agora/durable: retention policy maxCount must be a non-negative integer (got ${String(p.maxCount)})`,
                  );
                }
                return {
                  statuses: p.statuses,
                  ...(p.maxAge !== undefined ? { maxAgeMs: parseDuration(p.maxAge) } : {}),
                  ...(p.maxCount !== undefined ? { maxCount: p.maxCount } : {}),
                  scope: p.scope,
                };
              }),
            }
          : {}),
        ...(config.persistedSchedules ? { persistedSchedules: true } : {}),
        ...(config.stalledAfter !== undefined
          ? { stalledAfterMs: parseDuration(config.stalledAfter) }
          : {}),
        // Fleet-wide flow control: the configured admission backend replaces the engine's in-process
        // default, so `{ queue }` caps count across every replica instead of per pod.
        ...(admission ? { admission } : {}),
        ...(config.deadLetterWorkflow !== undefined
          ? { deadLetterWorkflow: config.deadLetterWorkflow }
          : {}),
        // Public callback URL builder for `ctx.webhook()` tokens.
        ...(config.webhookUrl ? { webhookUrl: config.webhookUrl } : {}),
        ...(config.trackStepStart !== undefined ? { trackStepStart: config.trackStepStart } : {}),
        // The store-driven lost-dispatch net (see BaseDurableConfig.remoteRedispatchMs) — off by
        // default, since re-dispatch can double-run a step whose original job is merely slow.
        ...(config.remoteRedispatchMs !== undefined
          ? { remoteRedispatchMs: config.remoteRedispatchMs }
          : {}),
        ...(config.remoteRedispatchMax !== undefined
          ? { remoteRedispatchMax: config.remoteRedispatchMax }
          : {}),
        // The evidence-gated lost-step recovery (see BaseDurableConfig.lostStepRecoveryMs) — on by
        // default in the engine; `0` turns it off.
        ...(config.lostStepRecoveryMs !== undefined
          ? { lostStepRecoveryMs: config.lostStepRecoveryMs }
          : {}),
        // Liveness window of a remote workflow turn (see BaseDurableConfig.remoteAdvanceSilenceMs).
        ...(config.remoteAdvanceSilenceMs !== undefined
          ? { remoteAdvanceSilenceMs: config.remoteAdvanceSilenceMs }
          : {}),
        ...(config.waitForRunPollMs !== undefined
          ? { waitForRunPollMs: config.waitForRunPollMs }
          : {}),
        ...(config.remoteResultPollMs !== undefined
          ? { remoteResultPollMs: config.remoteResultPollMs }
          : {}),
        ...(config.timerBatchSize !== undefined ? { timerBatchSize: config.timerBatchSize } : {}),
        ...(config.stickyRuns !== undefined ? { stickyRuns: config.stickyRuns } : {}),
        ...(config.stickyIdleMs !== undefined ? { stickyIdleMs: config.stickyIdleMs } : {}),
        ...(config.routeReplies !== undefined ? { routeReplies: config.routeReplies } : {}),
        ...(config.eventBufferTtl !== undefined
          ? { eventBufferTtlMs: parseDuration(config.eventBufferTtl) }
          : {}),
        // Engine tuning; the engine guards the values (non-finite/out-of-range → its default).
        ...(config.reconcileMs !== undefined ? { reconcileMs: config.reconcileMs } : {}),
        ...(config.blockedPollMs !== undefined ? { blockedPollMs: config.blockedPollMs } : {}),
        ...(config.timerWakeHorizonMs !== undefined
          ? { timerWakeHorizonMs: config.timerWakeHorizonMs }
          : {}),
        // Where a freshly-started run executes: explicit config wins; else `control-plane` and a
        // `drive: false` process leave it pending for a driving instance's poll (no inline execution),
        // and `standalone` uses the engine's in-process default.
        ...(config.runDispatcher
          ? { runDispatcher: config.runDispatcher }
          : topology === 'control-plane' || config.drive === false
            ? { runDispatcher: NOOP_RUN_DISPATCHER }
            : {}),
        // Best-effort context propagation from @adonis-agora/context (no hard dep): pass the opaque
        // carrier through verbatim. The carrier is producer-owned and shape-opaque; the worker's
        // scope slot round-trips the whole snapshot via Context.run, so no field-picking is needed.
        ...(accessor ? { context: () => accessor.get() } : {}),
        // Tenancy (off unless config/context.ts or `tenancy` turns it on): which tenant's runs an
        // app-facing call sees, and the tenant a resumed run gets back.
        ...(config.tenancy !== false ? { tenancy: contextEngineTenancy(config.tenancy) } : {}),
        // Trace continuation on dispatched remote tasks. An explicit `config.traceparent` wins;
        // otherwise best-effort from @adonis-agora/diagnostics/otel's global slot (no hard dep).
        ...(config.traceparent
          ? { traceparent: config.traceparent }
          : otelTraceparent
            ? { traceparent: otelTraceparent }
            : {}),
      };

      const engine = new WorkflowEngine(deps);
      // Declarative flow-control queues (`config.queues`): the same registerQueue a caller would make.
      const queueNames = new Set<string>();
      for (const queue of config.queues ?? []) {
        if (queueNames.has(queue.name)) {
          throw new Error(
            `@agora/durable: config.queues declares the queue "${queue.name}" twice; give each queue one entry`,
          );
        }
        queueNames.add(queue.name);
        engine.registerQueue(queue);
      }
      this.#engine = engine;
      if (onDemandIds.length > 0 && logger) {
        // Steps dispatched on a transport built on demand before a restart still wait for results on
        // it: build the ones a pending step names now, whether or not a run pins them again.
        const pending = await engine.buildPendingTransports();
        for (const { id, error } of pending.failed) {
          logger.error(
            `[@adonis-agora/durable] transport "${id}" has pending steps but failed to build (${
              error instanceof Error ? error.message : String(error)
            }); it is built again when a step pins it`,
          );
        }
        logger.info(
          `[@adonis-agora/durable] ${describeTransports({
            boot: bootBuilt,
            pending: pending.built,
            onDemand: onDemandIds.filter((id) => !pending.built.includes(id)),
            recordsPending: pending.supported,
          })}`,
        );
      }
      return engine;
    });
  }

  // ---------------------------------------------------------------------------
  // tenant topology — store-less (no engine, no store binding)
  // ---------------------------------------------------------------------------

  /**
   * Bind the store-less objects for a `tenant` pod (design §5): a {@link ProxyRunGateway} (every
   * read/control/start round-trips over the wire) and a {@link WorkerRuntime} for a worker pod. NO
   * {@link WorkflowEngine} and NO store binding are registered — resolving either throws, which is the
   * container layer of the three-layer structural isolation (type · container · object).
   */
  #registerTenantTopology(config: TenantConfig) {
    this.app.container.singleton(DURABLE_RUN_GATEWAY, async () => {
      const { tenant } = await this.#tenantIdentity(config);
      const transport = await this.#tenantTransport(config);
      if (!hasProxyCapability(transport)) {
        throw new Error(
          `@agora/durable: topology 'tenant' needs a transport with the P4 store-less methods (dispatchStartRun/dispatchRunRequest/onRunReply/onTenantEvent); the selected transport ("${config.transport}") does not expose them.`,
        );
      }
      const proxy = new ProxyRunGateway(transport, {
        partition: tenant.partition,
        ...(tenant.token !== undefined
          ? {
              token: resolveTenantToken(tenant.token, (Class) => this.app.container.make(Class)),
            }
          : {}),
        ...(config.requestTimeoutMs !== undefined
          ? { requestTimeoutMs: config.requestTimeoutMs }
          : {}),
      });
      // Tenancy on the pod side: new runs carry the active tenant, reads see that tenant's runs.
      if (!tenancyEnabled(config.tenancy)) return proxy;
      const tenancy = contextEngineTenancy(config.tenancy);
      return tenancy ? tenantScopedGateway(proxy, tenancy) : proxy;
    });

    this.app.container.singleton(DURABLE_WORKER_RUNTIME, async () => {
      const { tenant } = await this.#tenantIdentity(config);
      const transport = await this.#tenantTransport(config);
      if (typeof (transport as Partial<WorkerTransport>).handle !== 'function') {
        throw new Error(
          `@agora/durable: topology 'tenant' worker needs a transport that can serve handlers (handle()); the selected transport ("${config.transport}") cannot.`,
        );
      }
      return new WorkerRuntime({
        transport: transport as unknown as WorkerTransport,
        partition: tenant.partition,
        ...(config.namespace !== undefined ? { namespace: config.namespace } : {}),
        ...(config.instanceId !== undefined ? { instanceId: config.instanceId } : {}),
        ...(config.capabilities !== undefined ? { capabilities: config.capabilities } : {}),
        registry: this.#buildWorkerRegistry(transport),
      });
    });
  }

  /**
   * Build the descriptor/heartbeat registry for a tenant worker: a real {@link RedisWorkerRegistry} when
   * the transport can mint a writer for its advertisement keys (design §7.2) — BullMQ's Redis, the db
   * and queue transports' key table, the event-emitter's in-memory board — else the
   * {@link NoopWorkerRegistry}.
   */
  #buildWorkerRegistry(transport: Transport): WorkerRegistry {
    const redis = descriptorRedisFrom(transport);
    if (redis) return new RedisWorkerRegistry(redis, { ownsConnection: true });
    return new NoopWorkerRegistry();
  }

  /** Build the tenant transport ONCE and memoize it, so the ProxyRunGateway and the WorkerRuntime share
   *  one broker connection (and one set of P4 consumers). Held on {@link #transport} for clean shutdown. */
  /**
   * The pod's `tenant` block, with what `@adonis-agora/authkit-client` supplies (its `tenantOf`, by
   * shape) where a field is missing: explicit fields win. Throws, naming both fixes, when no
   * `partition` resolves. Resolved once.
   */
  #tenantIdentity(
    config: TenantConfig,
  ): Promise<DurableTenantIdentity<NonNullable<TenantConfig['tenant']>>> {
    this.#tenantIdentityPromise ??= resolveDurableTenant(
      config.tenant,
      this.app.container as never,
    );
    return this.#tenantIdentityPromise;
  }

  /**
   * The control plane's URL, for asking it for this pod's message key over HTTPS: `tenant.url`, else
   * what authkit-client knows of `urn:agora:durable`. `undefined`: ask over the broker.
   */
  async #controlPlaneUrl(config: TenantConfig): Promise<string | undefined> {
    const explicit = (config.tenant as { url?: unknown } | undefined)?.url;
    if (typeof explicit === 'string' && explicit.length > 0) return explicit;
    if (typeof explicit === 'function') return (await (explicit as () => unknown)()) as string;
    // authkit-client's answer, only when it already supplied the token or partition (never a call of
    // its own: an app with every field explicit does not ask authkit).
    const { auto } = await this.#tenantIdentity(config);
    if (!auto || typeof auto.url !== 'function') return undefined;
    try {
      const url = await auto.url();
      return typeof url === 'string' && url.length > 0 ? url : undefined;
    } catch {
      return undefined;
    }
  }

  #tenantTransport(config: TenantConfig): Promise<Transport & { close?: () => Promise<void> }> {
    if (!this.#tenantTransportPromise) {
      this.#tenantTransportPromise = (async () => {
        const { tenant } = await this.#tenantIdentity(config);
        // The pod's top-level `partition` / `instanceId` are the transport's defaults: a tenant pod
        // must consume the `<name>@<tenant>` queues the control plane dispatches its work to, even
        // when the transport entry doesn't repeat the partition (an explicit one there wins).
        // The pod asks the control plane for its message key with the token its requests carry.
        const source =
          tenant.token !== undefined
            ? resolveTenantToken(tenant.token, (Class) => this.app.container.make(Class))
            : undefined;
        const token =
          source === undefined
            ? undefined
            : async () => (typeof source === 'string' ? source : await source());
        const resetToken =
          typeof source === 'function' && typeof source.reset === 'function'
            ? (): boolean | undefined => {
                const reset = source.reset?.();
                return typeof reset === 'boolean' ? reset : undefined;
              }
            : undefined;
        const controlPlaneUrl = await this.#controlPlaneUrl(config).catch(() => undefined);
        const transport = await this.#resolveTransport(config, {
          app: this.app,
          partition: tenant.partition,
          tenant: {
            partition: tenant.partition,
            ...(token ? { token } : {}),
            ...(resetToken ? { resetToken } : {}),
            ...(controlPlaneUrl
              ? { url: async () => controlPlaneUrl, urlHint: controlPlaneUrl }
              : {}),
          },
          ...(config.instanceId !== undefined ? { instanceId: config.instanceId } : {}),
          ...(config.schema !== undefined ? { schema: config.schema } : {}),
        });
        transport.useNamespace?.(config.namespace ?? 'default');
        // A transport whose behaviour depends on serving a store-less pod adapts to it here.
        transport.useTenantTopology?.();
        this.#transport = transport;
        return transport;
      })();
    }
    return this.#tenantTransportPromise;
  }

  // ---------------------------------------------------------------------------
  // boot — auto-registration + responder bring-up (store topologies)
  // ---------------------------------------------------------------------------

  /**
   * Auto-register the `app/workflows` convention so users never call `engine.register(...)` by hand
   * (mirrors `@adonisjs/queue`'s `app/jobs`), then serve `app/steps` for the embedded worker
   * (`standalone` only), then bring up the {@link RunRequestResponder} on a P4-capable transport.
   *
   * Prefers the **build-time barrel** generated by the Assembler `init` hook
   * (`@adonis-agora/durable/hooks/workflows` → `.adonisjs/durable/workflows.js`): registering from it
   * avoids any runtime `readdir`. When that barrel is absent it FALLS BACK to the runtime directory scan.
   *
   * A `tenant` pod owns no engine, so boot is a no-op for it (a worker pod registers `app/steps` on the
   * container-bound {@link WorkerRuntime} from the `durable:worker` command instead).
   */
  async boot() {
    // `node ace agora:doctor` reads these after boot. Registered here rather than in `register()`,
    // which AdonisJS does not await.
    await registerDoctorChecks(this.app.container, durableDoctorChecks).catch(() => undefined);
    // A warmed-up app (`node ace codegen` & co. — `app.boot()` + `app.warmUp()`, then `terminate()`)
    // never starts, so its providers' `shutdown()` never runs. Resolving the engine here would build
    // the transport and store — opening the broker / Redis / database connections nothing would ever
    // close — and the command would never exit (`@adonisjs/queue` 0.7 stopped resolving its own manager
    // in warmup for the same reason). Everything stays bound and lazily resolvable on demand.
    if (this.#isWarmup()) return;
    const config = this.app.config.get<DurableConfig>('durable', {});
    const topology = config.topology ?? 'standalone';
    if (topology === 'tenant') {
      // A web pod with no partition (none set, none from authkit-client) fails its boot here, naming
      // both fixes. A worker fails when `durable:worker` builds its runtime; other ace commands never.
      if (this.app.getEnvironment?.() === 'web') await this.#tenantIdentity(config as TenantConfig);
      return;
    }
    const workflowRoots = discoveryRoots(config.workflowsPath, 'app/workflows');
    // Each convention is governed by its own option: `workflowsPath: false` skips workflow discovery
    // only, `stepsPath` alone decides app/steps. A control plane always brings up its responder.
    // With nothing to do at all, the engine stays unbuilt (lazily resolvable on demand).
    const servesSteps =
      topology === 'standalone' && discoveryRoots(config.stepsPath, 'app/steps').length > 0;
    // Resolved (and validated: a web boot fails here) now; the channel opens in `ready()` or when a
    // worker loop starts, never in a one-off ace command.
    if (config.consoleCommands) await this.#prepareConsoleCommands(config);
    if (workflowRoots.length === 0 && !servesSteps && topology !== 'control-plane') return;
    const engine = await this.app.container.make(WorkflowEngine);
    if (workflowRoots.length > 0) await this.#discoverWorkflows(engine, workflowRoots);

    // Embedded worker: only `standalone` serves step bodies in-process (design §3). A `control-plane` is
    // a pure coordinator — its step bodies run on separate tenant worker pods — so it does NOT serve
    // app/steps.
    if (servesSteps) await this.#registerSteps(config);

    await this.#startResponder();
    if (topology === 'control-plane') this.#registerMessageKeyRoute();
  }

  /**
   * The control plane's HTTPS route for tenant pods' message-key requests (`POST
   * /__durable/message-key`, the token as a bearer): asked there, the token never crosses the broker
   * for it. Registered once the router is committed (after every provider's `boot()`), only where
   * the app has a router (a web server).
   */
  #registerMessageKeyRoute(): void {
    const container = this.app.container as unknown as { hasBinding?(b: string): boolean };
    if (typeof container.hasBinding === 'function' && !container.hasBinding('router')) return;
    const booted = (this.app as { booted?(fn: () => Promise<void>): unknown }).booted;
    if (typeof booted !== 'function') return;
    booted.call(this.app, async () => {
      const router = (await this.app.container.make('router').catch(() => undefined)) as
        | { post(path: string, handler: (ctx: never) => unknown): unknown }
        | undefined;
      if (!router || typeof router.post !== 'function') return;
      router.post(
        MESSAGE_KEY_PATH,
        messageKeyRoute(
          async () =>
            (await this.app.container
              .make(DURABLE_RUN_REQUEST_RESPONDER)
              .catch(() => null)) as RunRequestResponder | null,
        ) as never,
      );
    });
  }

  /** Register the `app/workflows` convention (barrel or scan), then bridge its event triggers. */
  async #discoverWorkflows(
    engine: WorkflowEngine,
    workflowRoots: readonly string[],
  ): Promise<void> {
    // Instantiate workflows through the container, so a workflow class gets constructor dependency
    // injection exactly like an `@adonisjs/queue` job. A class with no dependencies is unaffected —
    // the container simply calls `new Ctor()`.
    const workflowFactory = (ctor: { new (): unknown }) => this.app.container.make(ctor);

    const barrel = await this.#loadGeneratedWorkflowsBarrel();
    // `appRoot` lets the barrel's path-less modules derive their origin from the app's own
    // `package.json` (a built app's `build/package.json` carries the same name).
    const registered = barrel
      ? await registerWorkflowsFromBarrel(engine, barrel, workflowFactory, {
          appRoot: this.app.makePath(),
        })
      : // Fallback: no generated barrel — scan every configured directory at runtime.
        await registerWorkflowsFromDir(
          engine,
          workflowRoots.map((root) => this.app.makePath(root)),
          workflowFactory,
        );
    void this.#reportUnattributedWorkflows(registered).catch(() => undefined);
    void this.#reportUnservedOnErrorRoutes(engine).catch(() => undefined);

    // Event-triggered workflows (`static on` / `@OnEvent`): bridge the Adonis emitter into the
    // engine. Registered AFTER discovery so every trigger (incl. the engine's `onEvent`
    // subscribers) is in place.
    const triggers = engine.discoveredEventTriggers;
    if (triggers.length > 0) {
      const emitter = await this.#resolveEmitter();
      this.#detachEventTriggers = attachEventTriggerBridge(triggers, {
        engine,
        ...(emitter !== undefined ? { emitter } : {}),
      });
    }
  }

  /**
   * Says, once at boot, which discovered workflows came back with no origin — neither an explicit
   * `static workflow.origin` nor a `package.json` `name` derivable from their files (see
   * `src/origin.ts`). Their runs carry no origin (the console's `app` bucket) rather than a guess.
   */
  async #reportUnattributedWorkflows(registered: readonly WorkflowMeta[]): Promise<void> {
    const unattributed = registered.filter((meta) => !meta.origin).map((meta) => meta.name);
    if (unattributed.length === 0) return;
    const message = `durable: could not derive an origin for ${unattributed.length} workflow(s): ${unattributed.join(', ')}. Their runs will carry no origin; set \`static workflow = { origin }\` to attribute them.`;
    const logger = (await this.app.container.make('logger').catch(() => undefined)) as
      | { warn?: (message: string) => void }
      | undefined;
    if (typeof logger?.warn === 'function') logger.warn(message);
    else console.warn(message);
  }

  /**
   * Says, once after boot, which onError routes name a handler workflow nothing can run, so a typo is
   * caught before the first failure goes nowhere. Routes unserved at boot are checked again after
   * {@link UNSERVED_ROUTES_RECHECK_MS}, so a handler whose workers start after this process is not
   * reported.
   */
  async #reportUnservedOnErrorRoutes(engine: WorkflowEngine): Promise<void> {
    if ((await engine.unservedOnErrorRoutes().catch(() => [])).length === 0) return;
    await new Promise<void>((resolve) => setTimeout(resolve, UNSERVED_ROUTES_RECHECK_MS).unref());
    const unserved = await engine.unservedOnErrorRoutes().catch(() => []);
    if (unserved.length === 0) return;
    const list = unserved
      .map(({ workflow, route }) => `${workflow} → ${route.workflow} (code ${route.code ?? '*'})`)
      .join(', ');
    const message = `durable: ${unserved.length} onError route(s) name a handler workflow that is not registered here and has no live worker: ${list}.`;
    const logger = (await this.app.container.make('logger').catch(() => undefined)) as
      | { warn?: (message: string) => void }
      | undefined;
    if (typeof logger?.warn === 'function') logger.warn(message);
    else console.warn(message);
  }

  /**
   * Whether the app boots only to be assembled and inspected (`warmup` mode, e.g. `node ace codegen`).
   * `getMode` is called optionally: `@adonisjs/core` releases inside the peer range that predate it (and
   * naive test doubles of ApplicationService) don't carry it — those always run in `run` mode.
   */
  #isWarmup(): boolean {
    return (this.app as { getMode?: () => string }).getMode?.() === 'warmup';
  }

  /** The bridge disposer, released on shutdown so a hot-reload doesn't leak listeners. */
  #detachEventTriggers: (() => void) | undefined;

  /** The AdonisJS app emitter, when resolvable (missing = emitter triggers are inert). */
  async #resolveEmitter(): Promise<EmitterLike | undefined> {
    try {
      return (await this.app.container.make('emitter')) as EmitterLike;
    } catch {
      return undefined;
    }
  }

  /**
   * Start the opt-in embedded worker loop (`config.worker.embedded`) inside THIS process, so an app
   * whose only background work is a cadence ships one image and one process instead of a second
   * container idling to fire it. The loop is the same one `node ace durable:work` drives.
   *
   * Two gates, both load-bearing:
   *
   *   1. **`web` environment only.** `ready()` runs in every environment. Without this, `node ace
   *      migration:run` would quietly become a worker, and `node ace durable:work` would run the
   *      command's loop AND an embedded one in the same process — every phase ticked twice.
   *   2. **Not a `tenant`.** A tenant pod owns no engine; `ready()` has already returned for it.
   *
   * Deliberately NOT awaited: `runWorkerLoop` only returns when the loop stops, so awaiting it here
   * would block app boot forever. The promise is kept on the instance and awaited in `shutdown()`.
   */
  async #startEmbeddedWorker(config: DurableConfig) {
    if (!config.worker?.embedded) return;
    // `getEnvironment` is called optionally: naive test doubles of ApplicationService may not carry
    // it, and an app double without it is not a web process worth starting a loop in.
    if (this.app.getEnvironment?.() !== 'web') return;

    const engine = await this.app.container.make(WorkflowEngine);
    // Same merge the command performs: `config.schedules` wins over a colocated `static schedule`
    // on a `key` collision.
    // `resolveSchedules` calls the lazy `() => import('#workflows/…')` entries — now, after boot.
    const schedules = mergeSchedules(
      await resolveSchedules(config.schedules ?? []),
      engine.discoveredSchedules,
    );
    const logger = await this.#resolveLogger();

    let stop!: () => void;
    const stopSignal = new Promise<void>((resolve) => {
      stop = resolve;
    });
    this.#stopEmbeddedWorker = stop;

    logger.info(
      `durable: embedded worker started (interval ${config.worker.intervalMs ?? 1000}ms, ${schedules.length} schedule(s))`,
    );
    this.#embeddedWorkerLoop = runWorkerLoop(engine, {
      intervalMs: config.worker.intervalMs ?? 1000,
      ...(config.worker.maxIdleIntervalMs !== undefined
        ? { maxIdleIntervalMs: config.worker.maxIdleIntervalMs }
        : {}),
      drainTimeoutMs: this.#drainTimeoutMs,
      stopSignal,
      schedules,
      logger,
    }).catch((error: unknown) => {
      // `runWorkerLoop` collects per-phase errors itself, so reaching here means the loop died
      // outright. Surface it — a silently dead loop means schedules simply stop firing.
      logger.error(`durable: embedded worker loop stopped with an error: ${String(error)}`);
    });
  }

  /**
   * The app's logger for the embedded loop. Falls back to a console-backed logger when the container
   * has no `logger` binding (a bare test double): loop errors are never swallowed, but the per-tick
   * info line stays quiet outside a real app.
   */
  async #resolveLogger(): Promise<WorkerLogger> {
    try {
      const logger = (await this.app.container.make('logger')) as Partial<WorkerLogger>;
      if (typeof logger?.info === 'function' && typeof logger?.error === 'function') {
        return logger as WorkerLogger;
      }
    } catch {
      // No `logger` binding — fall through to the console-backed logger below.
    }
    return { info: () => {}, error: (message: string) => console.error(message) };
  }

  /**
   * Answer the console commands another app's federated console sends over this app's control plane
   * (`consoleCommands`): its actions on this app's runs are run here, by this engine — once the
   * command authenticates. Explicit options are used as given; otherwise `@adonis-agora/crypto`
   * booted here seals them and `@adonis-agora/authkit-client`'s calls between apps verify a token,
   * with no line of config. With no way to authenticate, the boot fails (web) and says how to fix it.
   */
  async #prepareConsoleCommands(config: DurableConfig) {
    const logger = await this.#resolveLogger();
    // Always called ON the logger: a detached `logger.warn` loses `this` and throws.
    const warn = (line: string): void => {
      const target = logger as { warn?: (l: string) => void; error(l: string): void };
      if (typeof target.warn === 'function') target.warn(line);
      else target.error(line);
    };
    const web = this.app.getEnvironment?.() === 'web';
    // A misconfiguration fails the boot where the console is served from (web); elsewhere it is one
    // error line, and this process answers nothing (an ace command never fails for it).
    const fail = (message: string): void => {
      if (web) throw new ConsoleAuthConfigError(message);
      logger.error(message);
    };
    const options: DurableConsoleCommandsConfig =
      typeof config.consoleCommands === 'object' && config.consoleCommands !== null
        ? config.consoleCommands
        : {};
    const topology = config.topology ?? 'standalone';
    const resolveVerifier = (option: NonNullable<ControlPlaneConfig['verifyTenant']>) =>
      resolveTenantVerifier(option, (Class) => this.app.container.make(Class));
    // The control plane's own `verifyTenant`: the fallback token verifier there (safe: every verb
    // needs a console capability a tenant token does not carry).
    const fallbackOption =
      topology === 'control-plane' ? (config as ControlPlaneConfig).verifyTenant : undefined;
    const container = this.app.container as never;
    const siblingCrypto = await cryptoRuntimeOf(container);
    const cryptoRuntime = options.crypto === undefined ? siblingCrypto : undefined;
    const authkitClient = await authkitClientOf(container);
    const authkit = options.verifyTenant === undefined ? authkitClient : undefined;
    const resolution = resolveAppConsoleAuth({
      secret: options.secret,
      crypto: options.crypto,
      verifyTenant:
        options.verifyTenant === false
          ? false
          : options.verifyTenant !== undefined
            ? (resolveVerifier(options.verifyTenant) as ConsoleTokenVerifier)
            : undefined,
      fallbackVerifier:
        fallbackOption && options.verifyTenant === undefined
          ? (resolveVerifier(fallbackOption) as ConsoleTokenVerifier)
          : undefined,
      appKey: await this.#appKey(),
      // The prefix the command key pair is derived from (the label shows its public key's short id).
      prefix: controlPlanePrefix(config.controlPlane),
      cryptoRuntime,
      authkit,
      log: (level, line) => (level === 'warn' ? warn(line) : logger.info(line)),
    });
    for (const line of resolution.warnings) warn(line);
    if (!resolution.auth) {
      fail(resolution.error ?? APP_UNAUTHENTICATED);
      return;
    }
    const auth = resolution.auth;
    // This app's partition, which a classic tenant token must be for: set, else its crypto
    // partition, else its namespace.
    const partition =
      options.partition ??
      siblingCrypto?.partition ??
      (config.namespace !== undefined && config.namespace !== '' && config.namespace !== 'default'
        ? config.namespace
        : undefined);
    // Which runs a command may touch on a control plane: every app's unless listed.
    const apps = options.apps;
    const actions = options.actions === true;
    const engine = await this.app.container.make(WorkflowEngine);
    let started = false;
    const start = async (): Promise<void> => {
      if (started) return;
      started = true;
      await this.#startConsoleChannel({
        engine,
        resolution,
        auth,
        apps,
        partition,
        actions,
        ownNamespace: config.namespace ?? 'default',
        confineRuns: topology === 'control-plane',
        logger,
        warn,
        authkit: authkitClient,
      });
    };
    this.#startConsoleCommands = start;
    // A worker process (`durable:work`, in the console environment) answers once its loop starts.
    startConsoleChannelWithWorker(engine, start);
  }

  /** Opens the console channel prepared at boot: subscribes, logs the mode, checks the key. */
  async #startConsoleChannel(input: {
    engine: WorkflowEngine;
    resolution: AppConsoleResolution;
    auth: NonNullable<AppConsoleResolution['auth']>;
    apps: DurableConsoleCommandsConfig['apps'];
    partition: string | undefined;
    actions: boolean;
    ownNamespace: string;
    confineRuns: boolean;
    logger: WorkerLogger;
    warn: (line: string) => void;
    authkit: Awaited<ReturnType<typeof authkitClientOf>>;
  }): Promise<void> {
    const { engine, resolution, auth, apps, partition, actions, logger, warn } = input;
    const refusedReasons = new Set<string>();
    const controlPlane = this.#controlPlane;
    let answering: boolean;
    try {
      answering =
        !!controlPlane &&
        answerConsoleCommands(
          controlPlane,
          storeDashboardEngine(engine),
          (line) => logger.info(line),
          {
            auth,
            ...(apps !== undefined ? { apps } : {}),
            ...(partition !== undefined ? { partition } : {}),
            ownNamespace: input.ownNamespace,
            actions,
            confineRuns: input.confineRuns,
            onError: (error) => {
              // Once per reason: a flood of junk on Redis is one line, not one per message.
              const reason =
                error instanceof ConsoleChannelError && error.reason
                  ? error.reason
                  : (error as { code?: unknown } | null)?.code === CAPABILITIES_REQUIRED
                    ? 'capabilities-required'
                    : error instanceof Error
                      ? error.message
                      : String(error);
              if (refusedReasons.has(reason)) return;
              if (refusedReasons.size < 100) refusedReasons.add(reason);
              warn(`[@adonis-agora/durable] console commands: refused a command (${reason})`);
            },
          },
        );
    } catch (err) {
      // The control plane refused (no atomic claim, no authentication): it answers no command at all.
      logger.error(
        `[@adonis-agora/durable] consoleCommands is on, but ${err instanceof Error ? err.message : String(err)}`,
      );
      return;
    }
    if (!answering) {
      logger.error(
        '[@adonis-agora/durable] consoleCommands is on, but the control plane cannot carry console commands (use controlPlanes.redis)',
      );
      return;
    }
    this.#consoleAnswering = resolution;
    logger.info(
      `[@adonis-agora/durable] console commands: ${resolution.modes.join(' + ')}; ${actions ? 'actions on' : 'actions off (set consoleCommands.actions to let the console act)'}`,
    );
    // The key is made sure of at boot, never failing it: created where crypto is embedded, checked
    // (and created when its token may) on a crypto tenant; a failure logs one line and the next
    // command tries again.
    void resolution.checkKey?.().catch(() => undefined);
    // Token mode: the console seals to this app's public key. Published to authkit's key directory
    // when the authkit client has one (in the background, never failing the boot), so the console
    // needs no `publicKey` line; else configured there from `node ace durable:console-key`. Never
    // printed here, never handed out over Redis.
    const prefix = (controlPlane as { prefix?: unknown }).prefix;
    // With crypto active, crypto is enough: nothing is published (a console then picks crypto,
    // §13a) and nothing is said (§13e; the doctor shows it) — unless crypto commands must carry a
    // token too (explicit crypto + verifyTenant, migrating), as config does.
    const appKey = auth.appKey;
    const publish =
      appKey !== undefined && (auth.crypto === undefined || auth.crypto.requireToken === true);
    if (publish && typeof prefix === 'string') {
      const published = publishConsoleKey(input.authkit, consoleCommandPublicKey(appKey, prefix));
      if (!published && auth.secret === undefined && auth.crypto === undefined) {
        // Token mode is this app's only way to be reached, and no console can find its key.
        warn(
          "[@adonis-agora/durable] console commands: token mode is this app's only way to be reached, but authkit-client's `service` is not configured, so its key is not in authkit's key directory: configure it, or give each console controlPlane.publicKey (`node ace durable:console-key` prints it)",
        );
      }
    }
  }

  /** This app's key (see `appKeyOf`): what token-mode commands are sealed to. */
  #appKey(): Promise<string | { release(): string } | undefined> {
    return consoleAppKey(this.app);
  }

  /**
   * Bring up the operator-side {@link RunRequestResponder} so tenant pods can round-trip read/control/
   * start to this control plane — but only when the transport actually carries the P4 methods (in-process
   * transports do not). The capability gate here means the responder binding is never resolved on a
   * non-P4 transport, so a legacy container double never sees it.
   */
  async #startResponder() {
    // Idempotent (singleton) — also guarantees the transport exists before the capability probe.
    await this.app.container.make(WorkflowEngine);
    if (!hasResponderCapability(this.#transport)) return;
    const responder = (await this.app.container.make(
      DURABLE_RUN_REQUEST_RESPONDER,
    )) as RunRequestResponder | null;
    if (!responder) return;
    responder.start();
    this.#responder = responder;
  }

  /**
   * Auto-register the `app/steps` convention: every `@Step` class / `defineStep(...)` handler is
   * served BY NAME on the app's transport, so `ctx.step('name', input)` (or a typed ref) routes to it
   * with no manual `transport.handle(...)`. Opt-out with `config.stepsPath = false`. Prefers the
   * build-time barrel (`@adonis-agora/durable/hooks/steps`), falling back to a runtime directory scan.
   * A transport that can't serve handlers (no `handle`) is skipped.
   */
  async #registerSteps(config: DurableConfig) {
    const stepRoots = discoveryRoots(config.stepsPath, 'app/steps');
    if (stepRoots.length === 0) return;
    const server = this.#transport as (Transport & Partial<StepServer>) | null;
    if (!server || typeof server.handle !== 'function') return;
    // Same container factory as `app/workflows`: a class whose `@Step` methods use constructor-
    // injected services (an `app/steps` class, or a workflow class serving its own steps) gets them.
    const stepClassFactory = (ctor: { new (): object }) => this.app.container.make(ctor);
    const barrel = await this.#loadGeneratedStepsBarrel();
    if (barrel) {
      await registerStepsFromBarrel(server as StepServer, barrel, stepClassFactory);
      return;
    }
    const dirs = stepRoots.map((root) => this.app.makePath(root));
    await registerStepsFromDir(server as StepServer, dirs, stepClassFactory);
  }

  /** Best-effort import of the build-time steps barrel; `null` when absent (fall back to the scan). */
  async #loadGeneratedStepsBarrel(): Promise<StepsBarrel | readonly RootedBarrel[] | null> {
    const path = this.app.makePath('.adonisjs/durable/steps.js');
    try {
      const mod = (await import(pathToFileURL(path).href)) as {
        steps?: StepsBarrel | readonly RootedBarrel[];
      };
      return mod.steps ?? null;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === 'ERR_MODULE_NOT_FOUND' || code === 'ENOENT') return null;
      throw err;
    }
  }

  /**
   * Best-effort import of the build-time workflows barrel the Assembler `init` hook generates. Returns
   * the barrel's `workflows` export when present, or `null` when the file doesn't exist (the hook
   * isn't registered) — the signal for `boot()` to fall back to the runtime scan. Only a genuine
   * "module not found" is swallowed; any other import error propagates (a broken generated barrel
   * should surface, not silently degrade).
   */
  async #loadGeneratedWorkflowsBarrel(): Promise<WorkflowsBarrel | readonly RootedBarrel[] | null> {
    const path = this.app.makePath('.adonisjs/durable/workflows.js');
    try {
      const mod = (await import(pathToFileURL(path).href)) as {
        workflows?: WorkflowsBarrel | readonly RootedBarrel[];
      };
      return mod.workflows ?? null;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === 'ERR_MODULE_NOT_FOUND' || code === 'ENOENT') return null;
      throw err;
    }
  }

  /** Resolve the configured state store (a key of `config.stores`), or the in-memory default. */
  async #resolveStore(
    config: DurableConfig,
    ctx: StoreContext,
    namespace: string | undefined,
  ): Promise<StateStore> {
    const name = config.store;
    if (!name) return new InMemoryStateStore();
    const factory = config.stores?.[name];
    if (!factory) {
      throw new Error(
        `@agora/durable: config.store is "${name}", but config.stores.${name} is not defined`,
      );
    }
    const store = await factory(ctx);
    // Autoschema (default on): provision the store's tables at boot. Idempotent
    // (`CREATE TABLE IF NOT EXISTS`); the store resolves its Lucid db from the container's
    // `'lucid.db'` alias, which is available at boot. `autoSchema: false` opts out (manage via a
    // migration with `createDurableTables`). The in-memory store omits `ensureSchema` — the optional
    // call is then a no-op.
    if (config.autoSchema !== false) {
      await store.ensureSchema?.();
    }
    // `scopeReads`: a tenant-boundary view of the store, fenced to this engine's namespace.
    if (config.scopeReads === true && namespace !== undefined) {
      const scopeable = store as StateStore & {
        withScope?: (scope: { namespace?: string | undefined }) => StateStore;
      };
      if (typeof scopeable.withScope === 'function') {
        return scopeable.withScope({ namespace });
      }
    }
    return store;
  }

  /** Resolve the configured transport (a key of `config.transports`), or the in-memory default. */
  async #resolveTransport(
    config: DurableConfig,
    ctx: TransportContext,
    name: string | undefined = config.transport,
  ): Promise<Transport> {
    if (!name) return new InMemoryTransport();
    const factory = config.transports?.[name];
    if (!factory) {
      throw new Error(
        `@agora/durable: config.transport is "${name}", but config.transports.${name} is not defined`,
      );
    }
    return factory({ ...ctx, name });
  }

  /**
   * Resolve the configured admission backend. `config.admission` may be a ready
   * {@link AdmissionBackend} (used as-is) or an {@link AdmissionFactory} thunk (called at boot so its
   * peer dependency loads lazily). Omitted → `null`, and the engine keeps its in-process default.
   */
  async #resolveAdmission(
    config: DurableConfig,
    ctx: AdmissionContext,
  ): Promise<AdmissionBackend | null> {
    const admission = config.admission;
    if (!admission) return null;
    return typeof admission === 'function' ? admission(ctx) : admission;
  }

  /**
   * Resolve the configured control plane. `config.controlPlane` may be a ready {@link ControlPlane}
   * instance (used as-is) or a {@link ControlPlaneFactory} thunk (called at boot so its peer
   * dependency loads lazily). Omitted → no control plane (the engine runs local-only).
   */
  async #resolveControlPlane(
    config: DurableConfig,
    ctx: ControlPlaneContext,
  ): Promise<(ControlPlane & { close?: () => Promise<void> }) | null> {
    const cp = config.controlPlane;
    if (!cp) return null;
    return typeof cp === 'function' ? cp(ctx) : cp;
  }

  /**
   * Once everything is booted, bridge engine lifecycle events onto the `@adonis-agora/diagnostics` bus —
   * but only when diagnostics is actually installed (its emit slot is populated at module load).
   * Gating on the slot avoids eagerly constructing the engine when diagnostics is absent; when it is
   * present, this makes durable runs visible to `onDiagnostic`, Telescope, the relays and OTel with
   * zero config. No hard dependency on `@adonis-agora/diagnostics`. A `tenant` pod owns no engine, so this
   * is a no-op for it.
   */
  async ready() {
    if (this.#isWarmup()) return;
    // The console channel opens once booted, where the app answers: the web server (and tests).
    // A console/REPL process (an ace command) does not subscribe; `durable:work` opens it when its
    // loop starts (see `startConsoleChannelWithWorker`).
    const environment = this.app.getEnvironment?.();
    if (environment !== 'console' && environment !== 'repl') {
      await this.#startConsoleCommands?.();
    }
    const config = this.app.config.get<DurableConfig>('durable', {});
    const topology = config.topology ?? 'standalone';
    if (topology === 'tenant') {
      // The control plane records this pod's runs; the pod records only what happens inside a
      // step, in the run's trace, so the two views join (see `withRunTrace`).
      enableRunTraceScope();
      this.#runTraceScopeEnabled = true;
      return;
    }
    // Before the diagnostics gate below: the embedded worker must start whether or not
    // `@adonis-agora/diagnostics` is installed, and that gate returns early when it is not.
    await this.#startEmbeddedWorker(config);
    const emit = (globalThis as Record<symbol, unknown>)[DIAGNOSTICS_EMIT];
    if (typeof emit !== 'function') return;
    const engine = await this.app.container.make(WorkflowEngine);
    if (topology !== 'control-plane') {
      this.#detachDiagnostics = attachDurableDiagnostics(engine);
      return;
    }
    // A control plane records the lifecycle of every tenant's runs, each attributed to its app.
    const ownNamespace = config.namespace;
    const detachBridge = attachDurableDiagnostics(engine, {
      tenants: {
        namespaceOf: async (runId) => (await engine.getRun(runId))?.namespace,
        ...(ownNamespace !== undefined ? { own: [ownNamespace] } : {}),
      },
    });
    // Registered whether or not Telescope has loaded yet: the recorder reads its runtime per entry,
    // so a Telescope that boots after this still gets the tagged entries.
    const detachWatcher = registerControlPlaneWatcher();
    this.#detachDiagnostics = () => {
      detachBridge();
      detachWatcher();
    };
  }

  async shutdown() {
    this.#shuttingDown = true;
    // The embedded loop goes first and is AWAITED: it drains in-flight executions, and a tick
    // still running would otherwise find the transport closed underneath it a few lines below.
    const embedded = this.#embeddedWorkerLoop !== null;
    this.#stopEmbeddedWorker?.();
    this.#stopEmbeddedWorker = null;
    await this.#embeddedWorkerLoop;
    this.#embeddedWorkerLoop = null;
    // Every store-backed process drains, not only one running the embedded loop: a web process with
    // the in-process dispatcher may be mid-turn, and closing the transport under that turn strands
    // it until its lease expires. The embedded loop already drained (within the same budget), so it
    // is not drained twice. `drain` releases the leases of runs still executing when time runs out,
    // so another instance recovers them at once.
    const engine = this.#engine;
    this.#engine = null;
    // Diagnostics deliveries (`transports.durable()`) still creating their runs finish first, so no
    // listener call is lost to the closing store, whichever provider shuts down first.
    if (engine) await stopDiagnosticsDeliveries(engine).catch(() => undefined);
    if (engine && !embedded) await engine.drain(this.#drainTimeoutMs).catch(() => undefined);
    // Stop republishing tenant events before the transport connections drop.
    this.#responder?.stop();
    this.#responder = null;
    this.#detachDiagnostics?.();
    this.#detachDiagnostics = null;
    if (this.#runTraceScopeEnabled) {
      enableRunTraceScope(false);
      this.#runTraceScopeEnabled = false;
    }
    this.#detachEventTriggers?.();
    this.#detachEventTriggers = undefined;
    // Release the transport's broker workers / queues / connections so a deploy hands off cleanly.
    await this.#transport?.close?.();
    this.#transport = null;
    for (const pooled of this.#pooledTransports.splice(0)) await pooled.close?.();
    this.#tenantTransportPromise = null;
    // Tear down the control plane's subscriber connection (Redis pub/sub) on the way out.
    await this.#controlPlane?.close?.();
    this.#controlPlane = null;
    await this.#wakeBus?.close().catch(() => undefined);
    this.#wakeBus = null;
  }
}

/** The boot line saying which transports were built at boot and which are built on demand. */
function describeTransports(built: {
  boot: string[];
  pending: string[];
  onDemand: string[];
  recordsPending: boolean;
}): string {
  const list = (names: string[]): string => names.map((name) => `"${name}"`).join(', ');
  const parts = [`transports built at boot: ${list(built.boot) || 'the in-memory one'}`];
  if (built.pending.length > 0)
    parts.push(`built for steps still pending on them: ${list(built.pending)}`);
  if (built.onDemand.length > 0)
    parts.push(`built when a step first pins one: ${list(built.onDemand)}`);
  const line = parts.join('; ');
  return built.recordsPending
    ? line
    : `${line} (this store does not record a pinned step's transport: list a transport in \`transportPool\` to keep consuming its results after a restart)`;
}

/** Normalize the config's retention ages (duration strings or ms) into the engine's ms map. */
function parseRetention(
  retention: NonNullable<DurableConfig['retention']>,
): Partial<Record<'completed' | 'failed' | 'cancelled' | 'dead', number>> {
  const out: Partial<Record<'completed' | 'failed' | 'cancelled' | 'dead', number>> = {};
  for (const status of ['completed', 'failed', 'cancelled', 'dead'] as const) {
    const age = retention[status];
    if (age !== undefined) out[status] = parseDuration(age);
  }
  return out;
}

/** The console-command prefix of a configured control plane (`controlPlanes.redis({ prefix })`). */
function controlPlanePrefix(plane: unknown): string {
  const prefix = (plane as { prefix?: unknown } | null | undefined)?.prefix;
  return typeof prefix === 'string' && prefix !== '' ? prefix : 'durable';
}
