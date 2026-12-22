import type { AdmissionBackend } from './admission.js';
import type {
  AdmissionContext,
  AdmissionFactory,
  RedisAdmissionConfig,
} from './admissions/factory.js';
import { admissions } from './admissions/factory.js';
import type {
  ControlPlaneConfig,
  StandaloneConfig,
  TenantConfig,
  TenantVerifier,
  TenantVerifierOption,
  VerifiedTenant,
} from './config_types.js';
import type { ConsoleCryptoOptions } from './control-plane-redis/console-auth.js';
import type {
  ControlPlaneContext,
  ControlPlaneFactory,
  RedisControlPlaneConfig,
} from './control-planes/factory.js';
import { controlPlanes } from './control-planes/factory.js';
import type { ControlPlane, RunDispatcher, RunScope, TerminalRunStatus } from './interfaces.js';
import type { QueueConfig } from './queue.js';
import type { ScheduledWorkflow } from './scheduler.js';
import { describeStackUse, durableStackUses } from './stack.js';
import type { LucidStoreConfig, StoreContext, StoreFactory } from './stores/factory.js';
import { stores } from './stores/factory.js';
import type { DurableTenancyOption } from './tenancy.js';
import type {
  DbTransportConfig,
  EventEmitterTransportConfig,
  MemoryTransportConfig,
  QueueTransportConfig,
  TransportContext,
  TransportFactory,
} from './transports/factory.js';
import { transports } from './transports/factory.js';
import type { WorkflowRef } from './workflow-ref.js';

/**
 * The **shared** fields of `config/durable.ts`, common to every {@link DurableConfig} topology. Everything
 * here is optional — by default the engine uses an in-process
 * state store + transport (single-process, no extra infra). Pick a `transport`/`store` by name from
 * the `transports`/`stores` maps to run cross-process or persist durably; build the entries with the
 * {@link transports} / {@link stores} factories so each peer dependency (`@adonisjs/queue`,
 * `@adonisjs/lucid`) is imported lazily, only when that driver is actually selected.
 *
 * ```ts
 * import { defineConfig, transports, stores } from '@adonis-agora/durable'
 * import { redis } from '@adonisjs/queue'
 *
 * export default defineConfig({
 *   transport: 'queue',
 *   transports: {
 *     // production single-process, no external infra:
 *     'event-emitter': transports.eventEmitter(),
 *     queue: transports.queue({ adapter: redis({ host: '127.0.0.1' }) }),
 *     db: transports.db({ connection: 'pg' }),
 *   },
 *   store: 'lucid',
 *   stores: {
 *     lucid: stores.lucid({ connection: 'pg' }),
 *   },
 * })
 * ```
 */
/**
 * Opt-in embedded worker loop — see {@link BaseDurableConfig.worker}. A dedicated `durable:work` pod
 * stays the right shape for a fleet that scales workers independently of web traffic; this is for the
 * app whose background work does not justify a second container.
 */
export interface EmbeddedWorkerConfig {
  /** Start the worker loop in this process (web environment only). Default `false`. */
  embedded?: boolean;
  /** Poll interval in ms between ticks. Default 1000 — the same default as `durable:work`. */
  intervalMs?: number;
  /**
   * The longest wait in ms between ticks while there is nothing to do: the wait doubles from
   * `intervalMs` up to this after each idle tick, never past the next known timer or schedule, and
   * ends when work arrives. At or below `intervalMs` keeps the fixed tick. Default 5000.
   */
  maxIdleIntervalMs?: number;
  /** Shutdown budget in ms: the wait for the tick in flight plus `engine.drain`. Default 10_000. */
  drainTimeoutMs?: number;
}

/**
 * How this app answers another app's federated console (`consoleCommands` in `config/durable.ts`):
 * which console it trusts, which apps' runs that console may act on, and whether it may act at all.
 *
 * Nothing to set when `@adonis-agora/crypto` is booted in this app: commands then arrive sealed with
 * its `console-durable` key (no grant needed: an app opens its own console keys), and when
 * `@adonis-agora/authkit-client` has calls between apps configured, the token they carry is verified
 * too. Otherwise set `secret`, `verifyTenant` or `crypto`; the app accepts every one that resolves.
 * With none, the boot fails (web) and says which line to add.
 */
export interface DurableConsoleCommandsConfig {
  /**
   * Whether the console may act: cancel, retry, signal, update, requeue, continue, republish,
   * complete/fail a task, pause/resume/trigger a schedule. Reads (schedules, worker health,
   * lifecycle links, events) are answered either way. Default `false`: every action answers `403`.
   */
  actions?: boolean;
  /**
   * Token mode: checks the token each command carries — `authkitTenantVerifier({ issuer, resource:
   * 'urn:agora:durable' })`, or your own `(request) => { partition, capabilities, clientId? } | null`
   * (any IdP, a JWT library, API keys). The token's `partition` must be this app's ({@link partition}), and its
   * capabilities cap what the console may do: `durable:runs:write` (cancel, retry, signal, update,
   * requeue, continue, republish), `durable:tasks:write` (complete or fail a task),
   * `durable:schedules:write` (pause, resume, trigger) and `durable:read` (schedules, worker health,
   * lifecycle links, events); `durable:console:*` (or `durable:*`) for all. Without `crypto`,
   * commands arrive sealed to a key derived from `APP_KEY`, whose public half the console is
   * configured with (`node ace durable:console-key` prints it). When not set, authkit's app-call
   * tokens are verified (when `@adonis-agora/authkit-client` has `service` configured), and a
   * `control-plane` also uses its own `verifyTenant`. `false` turns both off. A function, a class
   * implementing `TenantVerifierContract`, or a lazy import of one.
   */
  verifyTenant?: TenantVerifierOption | false;
  /**
   * Sealed with `@adonis-agora/crypto` (or any KMS with `encrypt`/`decrypt`): commands arrive
   * encrypted with a key (`console-durable` by default) that this app may `decrypt` and the console
   * may `encrypt`. Automatic when `@adonis-agora/crypto` is booted here: set it only for another
   * cipher (`() => crypto.client!`, a KMS wrapper with `owns` for its ciphertext format), or `false`
   * to turn the automatic mode off. With an explicit `verifyTenant` too, each command must also carry
   * a valid token; otherwise whoever may encrypt with the key is the console.
   */
  crypto?: ConsoleCryptoOptions | false;
  /**
   * Shared-secret mode (no authkit, no crypto): the secret this app and the console share (the
   * console's `apps.<key>.controlPlane.secret`), at least 16 characters. Every command and answer carries an HMAC
   * under it. Whoever holds it may run every console action on this app's runs (with `actions`).
   */
  secret?: string | { release(): string };
  /**
   * This app's partition: a classic tenant token (`verifyTenant`) must be for it. Defaults to this
   * app's `@adonis-agora/crypto` partition, else its `namespace` (when set and not `'default'`). An
   * authkit app-call token is bound to this app by its audience instead. On a `control-plane`, a
   * token for a tenant app is accepted only when {@link apps} lists it, confined to its runs.
   */
  partition?: string;
  /**
   * On a `control-plane`: the tenant apps (partitions) whose runs, schedules and worker groups a
   * command may touch, and whose own tenant tokens are accepted (each confined to its app's runs).
   * `'*'`: every app. Omitted: the control plane's own runs only — acting across tenants takes an
   * explicit list.
   */
  apps?: string[] | '*';
}

export interface BaseDurableConfig {
  /**
   * Which topology this engine runs as (spec §3): `'standalone'` (default — control-plane + embedded
   * worker), `'control-plane'` (pure coordinator), or `'tenant'` (store-less thin pod). Selected
   * explicitly, never inferred. Omit it and {@link defineConfig} defaults to `'standalone'`, so a
   * config that omits it behaves identically. The concrete per-topology shape is a member
   * of the {@link DurableConfig} union; this base only declares the discriminant for shared reads.
   */
  topology?: 'standalone' | 'control-plane' | 'tenant';
  /**
   * How every broker transport and the control plane seal their messages, unless a transport's own
   * `messages` says otherwise (see "Encrypting messages"). `seal: true` sends them encrypted (the
   * app's `APP_KEY`; between tenant pods and their control plane, per-tenant keys the control plane
   * owns). Default `false`
   * in 1.x: sent plain, while sealed messages are always opened. Turn it on once every process runs
   * 1.2.1 or later; it becomes the default in the next major. `acceptPlain: false` (with
   * `seal: true`) refuses plain messages.
   */
  messages?: { seal?: boolean; acceptPlain?: boolean } | undefined;
  /**
   * Name of the transport (a key of {@link transports}) the engine dispatches over. Omit for the
   * in-process transport (single-process, no extra infra).
   */
  transport?: string;
  /** Named transports, built with the {@link transports} factory. */
  transports?: Record<string, TransportFactory>;
  /**
   * More transports (keys of {@link transports}) to build at boot ALONGSIDE {@link transport}, in
   * failover order: the engine dispatches on `transport` first and falls over to these on a dispatch
   * error. Each one gets the same consumer deferral, namespace and shutdown as `transport`.
   *
   * Pinning does not need it: a step pins any key of `transports` with
   * `ctx.step(step, input, { transport: 'db' })`, and one not built yet is built the first time a
   * step pins it (with the same treatment), joining the pool after these. List a transport here for
   * failover, or to build it at every boot (a store that does not record a pinned step's transport
   * needs that to consume its results after a restart). Store-backed topologies only; a `tenant` pod
   * uses its one `transport`.
   */
  transportPool?: string[];
  /**
   * Name of the state store (a key of {@link stores}) for runs/checkpoints/timers. Omit for the
   * in-memory store (single-process).
   */
  store?: string;
  /** Named state stores, built with the {@link stores} factory. */
  stores?: Record<string, StoreFactory>;
  /**
   * Whether the provider provisions the selected store's schema at boot by calling its
   * `ensureSchema()` (idempotent `CREATE TABLE IF NOT EXISTS`). Default `true` — the lib manages its
   * own tables, matching the rest of the ecosystem (agent/authz/telescope). Set `false` to manage the
   * schema yourself via a migration (`createDurableTables(db, connection)`) — e.g. when the app's DB
   * user may not run DDL at boot, or you want explicit, reviewed schema changes. The in-memory store
   * has no schema, so this is a no-op for it.
   */
  autoSchema?: boolean;
  /**
   * The database schema every durable table lives in (a database on MySQL): the Lucid store's, the
   * db transport's and the worker-key table's, each of which can override it with its own `schema`.
   * Every statement names it, so the app's connection keeps its own default schema; boot creates it
   * when it creates the tables. Do NOT get the same effect with a connection `searchPath`: behind
   * PgBouncer in transaction mode a `SET search_path` leaks to other clients. Not supported on SQLite.
   */
  schema?: string;
  /**
   * Cross-instance broadcast for lifecycle events + cancellation. Omit for single-instance. Either a
   * ready {@link ControlPlane} instance, or a {@link ControlPlaneFactory} built with the
   * {@link controlPlanes} factory (e.g. `controlPlanes.redis({ connection: 'main' })`) so the peer
   * dependency (`@adonisjs/redis`) is imported lazily, only when selected.
   */
  controlPlane?: ControlPlane | ControlPlaneFactory;
  /**
   * Backend for the remote-step flow-control gate (`ctx.step(name, input, { queue })`). Omit for the
   * in-process default, whose concurrency/rate caps count **per engine instance**. Either a ready
   * {@link AdmissionBackend}, or an {@link AdmissionFactory} built with the {@link admissions} factory
   * (e.g. `admissions.redis({ connection: 'main' })`) so the peer dependency (`@adonisjs/redis`) is
   * imported lazily, only when selected — which makes the caps GLOBAL across every replica.
   */
  admission?: AdmissionBackend | AdmissionFactory;
  /**
   * Flow-control queues, registered on the engine at boot — the declarative form of
   * `engine.registerQueue(...)`, same {@link QueueConfig} shape (`{ name, concurrency?, rateLimit?,
   * retryMs?, fairness?, order? }`). Reference one from a step with `ctx.step(step, input, { queue:
   * name })`. Caps count per engine instance unless {@link admission} is a shared backend. Two entries
   * with the same `name` throw at boot; a later `engine.registerQueue` of the same name replaces it.
   */
  queues?: QueueConfig[];
  /**
   * The fleet-default dead-letter workflow (a name, or a workflow class / ref): a run that goes `dead`
   * (past `maxRecoveryAttempts`) is handed to it — started with a `DeadLetter` input
   * (`{ deadRunId, workflow, input, error }`) under the run id `dlq:<deadRunId>`, in the dead run's
   * namespace. A workflow's own `deadLetter()` method or `static workflow.deadLetterWorkflow` wins.
   */
  deadLetterWorkflow?: WorkflowRef;
  /**
   * Build the public callback URL for a `ctx.webhook()` token, e.g.
   * ``(token) => `https://api.example.com/durable/webhooks/${token}` ``. It populates the `url` field
   * of the object `ctx.webhook()` returns, so a step can hand a third party a ready callback address.
   * Omit to leave `url` undefined and build it yourself from the token.
   */
  webhookUrl?: (token: string) => string;
  /**
   * Supply the current W3C `traceparent` to stamp on every dispatched remote task, so a worker (the
   * Python SDK included) continues the same distributed trace. When `@adonis-agora/diagnostics/otel`
   * is installed the provider wires this automatically from the active span — set it here only to
   * override that, or to bridge a tracer durable does not know about. Omit to send none.
   */
  traceparent?: () => string | undefined;
  /**
   * Persist a `running` checkpoint the moment a **local** step's body begins, so an in-flight step is
   * visible in the dashboard and the REST/CLI listings before it finishes — not only once it settles.
   * Default `true`. `{ afterMs }` writes it only for a body still running after `afterMs` (a faster
   * step writes one checkpoint instead of two, a slow one still shows as running). Set `false` on hot
   * paths with many short local steps to halve their checkpoint writes; the live `step.started` event
   * still fires either way, so you only lose the visibility that survives a page reload.
   */
  trackStepStart?: boolean | { afterMs: number };
  /**
   * How an instance learns about work another instance created. `'poll'` (default, as before): other
   * instances find it on their next poll (or through the control plane's `enqueued` message when one
   * is configured). `'push'` (opt-in): without a control plane, a Postgres store carries "there is
   * work" over `LISTEN/NOTIFY` on one extra, dedicated database connection per long-running process
   * (it needs session-mode pooling or a direct connection: not PgBouncer in transaction mode); an
   * idle worker then polls as a safety net every 30 s at most (`worker.maxIdleIntervalMs`). Timers a
   * turn of this process parked on are woken in-process either way.
   */
  wakeups?: 'push' | 'poll';
  /** Recovery lease duration in ms. Default 30s. */
  leaseMs?: number;
  /**
   * Unique id for this engine instance. Defaults to a random id. Must be unique per process: run
   * leases are held by this id, so two processes sharing one could execute the same run at once.
   */
  instanceId?: string;
  /**
   * Worker-pool partition for this engine. Stamped on every run it creates; the poll/recovery paths
   * only act on runs in this namespace, and a non-`'default'` namespace also segments the transport's
   * queue names. Set distinct values to safely share ONE state store + broker across
   * non-interchangeable pools (e.g. local dev vs a cluster).
   *
   * Absent, it depends on the topology. A `standalone` engine (the default topology) is in `'default'`: it
   * drives only the default pool (runs stamped `'default'`, and legacy rows stored without a
   * namespace, which every shipped store reads back as `'default'`) — byte-identical to a
   * single-pool deployment. A `control-plane` engine with no namespace is the OPERATOR: it drives,
   * recovers and resumes the runs of every pool, which is what lets one control plane serve many
   * tenant pools. There is no standalone operator: a process that must drive every pool is a
   * `control-plane`.
   */
  namespace?: string;
  /** Cap crash-recovery pickups before dead-lettering a poison run. Omit for unlimited. */
  maxRecoveryAttempts?: number;
  /**
   * How long (ms) a run may stay unresumable because its workflow version is registered nowhere (a
   * renamed or deleted workflow) before it is dead-lettered. Default 24h; `0` skips it forever.
   */
  unregisteredWorkflowGraceMs?: number;
  /** Attempts per saga compensation on run failure. Default 1. */
  compensationRetries?: number;
  /**
   * Upper bound (ms) on awaiting one dispatched saga compensation's worker result when its step def
   * has no liveness `timeoutMs`. On timeout the attempt fails like any other undo failure (retried
   * up to `compensationRetries`, then skipped loudly). Default 300 000 (5 min).
   */
  compensationTimeoutMs?: number;
  /**
   * Retention policy: hard-delete terminal runs once their last activity is older than the given
   * age, per terminal status — duration strings (`'30d'`) or ms. Swept by the `durable:work` tick
   * (`sweepRetention`, throttled to one pass a minute). Omit to keep everything forever. Pair with
   * `engine.onEvict(...)` to archive a run before it is deleted.
   *
   * `policies` adds SCOPED rules next to the per-status ages — each deletes terminal runs in its
   * `statuses` that match its `scope` (namespace / tags / workflows / search attributes) once older
   * than `maxAge`: `{ statuses: ['completed'], maxAge: '1d', scope: { tags: ['chat'] } }`. A
   * policy can bound by count instead (or as well): `maxCount: 200` keeps the 200 newest runs (by
   * start time) of its status set within its scope and deletes the rest; with both bounds a run goes
   * once it is past either. A policy with neither throws at boot.
   */
  retention?: {
    completed?: string | number;
    failed?: string | number;
    cancelled?: string | number;
    dead?: string | number;
    policies?: Array<{
      statuses: TerminalRunStatus[];
      maxAge?: string | number;
      maxCount?: number;
      scope: RunScope;
    }>;
  };
  /**
   * How long an in-flight run must sit untouched, with the stranded signature, before
   * `engine.onStalled` listeners are paged. Duration string or ms; default `'15m'`. The sweep only
   * runs when a listener is registered.
   */
  stalledAfter?: string | number;
  /** Where a freshly-started run executes. Defaults to in-process (microtask). */
  runDispatcher?: RunDispatcher;
  /**
   * Whether THIS process executes the runs it starts. `true` (the default): a started (or requeued,
   * or recovered) run executes in-process right away. `false`: those runs stay `pending` until a
   * driving instance's poll (`node ace durable:work`, or a `control-plane`) picks them up. For web
   * pods whose workflow bodies are heavy: pair it with `consumers: 'never'` so the pod also claims no
   * broker jobs (and so settles no step results). What still executes on such a pod is a resume it
   * is asked for directly — an `engine.signal` / webhook it handles, a compensating cancel — under the
   * run's lease, like on any instance.
   *
   * An explicit {@link runDispatcher} wins over `drive: false` (it already decides where a run goes,
   * and an enqueueing dispatcher drives nothing in-process either). `drive: false` together with
   * `worker.embedded: true` is a contradiction and throws at boot. `node ace durable:work` drives
   * through its poll whatever the value, so the same config file serves web and worker pods. A
   * `control-plane` already never drives in-process; a `tenant` pod has no engine, so it ignores this.
   */
  drive?: boolean;
  /**
   * Shutdown budget (ms) for the engine's in-flight executions: on app shutdown the provider stops
   * picking up work and waits up to this long for the runs executing in this process before it
   * closes the transport and control plane. A run that does not finish in time is left to crash
   * recovery on another instance. Default `10_000`. A `worker.drainTimeoutMs`, when set, takes
   * precedence (it is the same budget); with the embedded worker on, that loop's drain is the one
   * shutdown drain, never repeated.
   */
  drainTimeoutMs?: number;
  /**
   * When this process's transport starts its broker **consumer** loops. `'auto'` (default): a
   * `console`/`repl` process defers consumption — it can dispatch runs and read the store, but never
   * claims broker jobs — because those queues are point-to-point and a one-off `node ace` process
   * that subscribes competes with the real worker fleet: it claims step jobs it dies with, steals
   * results addressed to the long-lived engine, and (with jobs queued) never exits. `durable:work`
   * re-enables consumption for itself via `engine.startConsumers()`, so the worker command behaves
   * identically under either value. `'always'`: every booted process consumes eagerly (the pre-0.17
   * behavior) — for a console script that must round-trip remote steps inline. `'never'`: no booted
   * process consumes — a pure producer that can dispatch runs and read the store but never claims
   * broker jobs — for processes that never execute steps (e.g. a web fleet sharing one Redis with
   * `durable:work`), so deliveries stop racing the worker fleet. `durable:work` re-enables
   * consumption for itself via `engine.startConsumers()`, so the worker command behaves identically
   * under every value. Web and test processes consume eagerly (unless `'never'`); in-process
   * transports (memory/event-emitter) are unaffected.
   */
  consumers?: 'auto' | 'always' | 'never';
  /**
   * Answer the console commands another app's durable console sends over this app's control plane
   * (the federated console: `apps` in that app's `config/durable_dashboard.ts`). With it on, an action
   * taken there on one of this app's runs — cancel, retry, signal, resume, approve a task, schedule
   * pause/trigger — is run by THIS app's engine, by exactly one of its instances. Needs a control
   * plane that carries console commands (`controlPlanes.redis`).
   *
   * Redis is not a trust boundary, so the commands are authenticated: automatically when
   * `@adonis-agora/crypto` is booted here (`true` is then enough), else with `secret`, `verifyTenant`
   * or `crypto` (see {@link DurableConsoleCommandsConfig}). With none, the boot fails (web) naming
   * the line to add. Actions also need `actions: true`; reads are answered either way. Default: off.
   */
  consoleCommands?: boolean | DurableConsoleCommandsConfig;
  /**
   * Opt-in self-heal window (ms) for a remote step with no `timeoutMs` whose dispatched job was LOST
   * — the worker crashed mid-step, or the transport dropped the job (a store flush/eviction, or a
   * broker moving a stalled job to `failed`). By design, the reconcile re-drive re-suspends a
   * still-`pending` step rather than re-dispatching it (so a slow-but-live worker is never
   * double-run) — which means a genuinely lost dispatch would otherwise hang forever. When set, a
   * reconcile pass that finds a remote step still `pending` PAST this window re-dispatches it
   * (bounded by {@link BaseDurableConfig.remoteRedispatchMax}). Off by default: re-dispatch can
   * double-run a step whose original job is merely slow, so **this window MUST exceed the longest
   * legitimate run of that step, and the step MUST be idempotent**. Prefer a per-step `timeoutMs`
   * where you can (tighter, heartbeat-aware); this is the store-driven net for no-timeout steps that
   * must survive a lost dispatch. The engine's `redispatchPending(runId)` is the manual counterpart
   * for an operator to re-drive a stuck run by hand.
   *
   * Setting it REPLACES the default evidence-gated {@link BaseDurableConfig.lostStepRecoveryMs}: silence
   * alone re-dispatches, with no broker or fleet evidence asked. Use it where that evidence cannot be
   * had (the `queue` transport, a group served by Python workers). Workers of this version beat
   * automatically while a step runs, which renews the lease, so for them the window only has to cover
   * a crashed worker's silence; for a worker that does not, it still has to exceed the step's run.
   */
  remoteRedispatchMs?: number;
  /**
   * Max times one lost remote step is re-dispatched (by {@link BaseDurableConfig.lostStepRecoveryMs}
   * or {@link BaseDurableConfig.remoteRedispatchMs}) before it is failed (`code: 'remote_step_lost'`),
   * so the run fails / dead-letters instead of re-dispatching forever. Default 10.
   */
  remoteRedispatchMax?: number;
  /**
   * Window (ms) of the LOST-STEP RECOVERY, on by default (600 000, 10 min; `0` turns it off). While a
   * remote step with no `timeoutMs` runs, its worker sends automatic liveness beats (every 15 s at the
   * default window), whatever the step's code does, so a long step that never calls
   * `log.heartbeat()` still reads as alive. A step `pending` with no heartbeat for this window is
   * re-dispatched (same stepId, next attempt, bounded by {@link BaseDurableConfig.remoteRedispatchMax})
   * only with positive evidence nobody runs it: every live worker of its group sends liveness beats
   * (an older or Python worker may be running it silently) and the broker no longer holds the job (the
   * `bullmq` transport looks the job up in Redis, the `db` transport its task row; the `queue`
   * transport cannot tell). Without that evidence nothing is re-dispatched and the step shows in
   * `durable:runs --stale` / `engine.onStalled`. It runs in the run's own replay under the run lease,
   * so two engine replicas never re-dispatch the same step, and a late result of the lost attempt is
   * dropped by the settle. Steps must be idempotent on their stepId, as for any re-delivery.
   * {@link BaseDurableConfig.remoteRedispatchMs}, when set, replaces it (silence alone, no evidence);
   * a step with `timeoutMs` keeps its in-memory window.
   */
  lostStepRecoveryMs?: number;
  /**
   * Fallback re-drive window (ms) for a run suspended on an EVENT (a child, a signal, a
   * `waitForEvent`, a remote step with no `timeoutMs`) whose wake-up was lost — the delivering pod
   * crashed or rolled mid-handoff. The timer pass re-drives it after this window: an idempotent
   * replay that re-suspends a still-pending wait, so it is a self-heal, never a double dispatch. Also
   * the wake a recovered run with a remote step still in flight is parked on. Default 300 000 (5 min);
   * `0` disables it (a lost wake-up then strands the run until someone re-drives it). A non-finite or
   * negative value falls back to the default.
   */
  reconcileMs?: number;
  /**
   * How long (ms) a run parked `blocked` (no capable, protocol-compatible live worker) waits before
   * the next re-check of the fleet. Lower values pick the run up sooner once a worker appears, at the
   * cost of more registry reads. Default 5000. A non-finite or sub-1 value falls back to the default.
   */
  blockedPollMs?: number;
  /**
   * A turn that suspends on a timer due within this many ms (a `ctx.sleep`, a deadline) arms an
   * in-process wake for it on the instance that suspended it, so the run resumes when the timer is due
   * instead of on the next timer poll; with a run queue the wake is enqueued instead. A hint only: the
   * lease arbitrates and the timer poll still resumes the run if this process goes away. Never armed
   * under a custom engine `clock`; `drain()` disarms it. `0` turns it off. Default 300 000 (5 min).
   */
  timerWakeHorizonMs?: number;
  /**
   * Opt-in liveness window (ms) for a remote (polyglot) workflow TURN. A dispatched turn with no
   * decision and no run-scoped heartbeat for this long is presumed lost and re-driven: a fresh turn
   * is dispatched with the same history (the worker's replay is deterministic), and a late decision
   * of the old one is dropped. Each heartbeat pushes the deadline forward (one write per half
   * window), so a worker still replaying a long turn is never re-driven — the Python `durable-worker`
   * and the bundled TS transports beat every 5s while a turn runs. A `RemoteWorkflowExecutor`'s own
   * `timeoutMs` is the per-workflow version; when both are set the shorter wins. Unset (the default)
   * waits for the decision with no deadline.
   */
  remoteAdvanceSilenceMs?: number;
  /**
   * How often (ms) `engine.waitForRun` and the blocking `Workflow.start()` re-read the run while they
   * wait, so they see a run that settles on another pod without a control plane. Default 250; `0`
   * leaves the wait on lifecycle events alone.
   */
  waitForRunPollMs?: number;
  /**
   * How often (ms) a dispatched `ctx.step` with `timeoutMs` re-reads its checkpoint while the
   * instance that dispatched it awaits the result. With several instances, the result can reach
   * another one, which records it; a control plane makes the wait end at once, and this re-read ends
   * it without one. Default 1000; `0` leaves it to the control plane (or to `timeoutMs`).
   */
  remoteResultPollMs?: number;
  /**
   * The most due timers one timer pass loads and resumes, most overdue first; a larger backlog
   * drains over the next ticks. Every worker runs the pass each tick, and each walks its batch in a
   * shuffled order so instances don't contend for the same leases row by row. Default 500.
   */
  timerBatchSize?: number;
  /**
   * How many workflow bodies parked on dispatched `ctx.step` calls this instance keeps in memory, so
   * a step's result continues the body instead of replaying it (sticky continuations). Least recently
   * used out first. Default 2000; `0` turns it off.
   */
  stickyRuns?: number;
  /** How long a parked body may wait in memory before it is dropped (the run then replays). Default 5 min. */
  stickyIdleMs?: number;
  /**
   * Ask a transport that can (BullMQ) to send a dispatched step's result back to the instance holding
   * the body parked on it. Default `true` while sticky continuations are on.
   */
  routeReplies?: boolean;
  /**
   * How long a buffered event (a `publishEvent` that matched no waiter) is kept for a later
   * `waitForEvent` — a duration string (`'7d'`) or ms. Omit to keep it until consumed. When set, an
   * expired event is never delivered, and the worker tick's retention phase deletes expired rows
   * across every name (through the store's `pruneBufferedEvents`).
   */
  eventBufferTtl?: string | number;
  /**
   * Confine the store's run reads to {@link BaseDurableConfig.namespace} — a tenant-boundary view in
   * which `getRun`, `listRuns`, the counts and the recovery/timer scans only see this namespace's
   * runs (writes are unaffected). Default `false`: the operator view that sees every namespace. Needs
   * `namespace` set and a store with `withScope` (the Lucid and in-memory stores have it); otherwise
   * it has no effect.
   */
  scopeReads?: boolean;
  /**
   * Recurring workflows to start on a schedule (fixed interval via `everyMs`, or cron via `cron` +
   * `timezone`). The `durable:work` worker loop fires any due windows on every tick (the 5th phase,
   * after timeouts are swept). `engine.start` is idempotent by each schedule's time-bucket run id, so
   * racing worker instances start every window **exactly once**. Cron schedules need the optional
   * `cron-parser` peer dependency. Omit (or leave empty) to register no schedules.
   *
   * Schedules can also be declared **on the workflow class** via `static schedule` (colocation) — those
   * are discovered by `app/workflows` auto-discovery and merged with this list, and fired identically.
   * On a `key` collision, an entry here **wins** (an explicit config override of the colocated one).
   */
  schedules?: ScheduledWorkflow[];
  /**
   * Fire the PERSISTED schedules managed at runtime through `engine.schedules` (create / upsert /
   * pause / resume / delete / list / trigger) on every worker tick. Off by default, so a deployment
   * that never uses them never touches the `durable_schedules` table. Safe with any number of
   * workers: each window's run id is deterministic and advancing a schedule is a compare-and-set.
   */
  persistedSchedules?: boolean;
  /**
   * Tenancy: scope runs by the customer (organization, clinic, …) they belong to. `'inherit'`
   * (default) follows `tenancy.enabled` in `config/context.ts`; `false` turns it off here; an object
   * sets `enabled`, the `kinds` durable honours, `nullRows` (what a tenant sees of runs with no
   * tenant: `'tenantless'`, default, or `'shared'`) and `namespace` (route a tenant to its own pool).
   * Not the worker pool: that is `namespace`.
   */
  tenancy?: DurableTenancyOption;
  /**
   * Run the worker loop **inside this process** instead of a separate `node ace durable:work` pod.
   * The loop is the same one the command drives (pending, recovery, timers, timeouts, schedules), so
   * an app that only needs a cadence — a nightly sync, an hourly cleanup — ships one image and one
   * process rather than a second container idling 24h to fire it.
   *
   * The loop starts in `ready()` and **only in the `web` environment**. That gate is what keeps a
   * console process from silently becoming a worker: without it, `node ace migration:run` would spin
   * up a loop, and `node ace durable:work` would run *two* — the command's and the embedded one — in
   * the same process, double-ticking every phase.
   *
   * Shutdown is wired to the provider, not to `process`: the web environment already turns SIGTERM
   * into `app.terminate()`, which stops the loop, drains in-flight executions, and only then closes
   * the transport and control plane. A deploy hands off exactly as it does for a dedicated worker.
   *
   * Omit for the default: no embedded loop, schedules fire only from `durable:work`.
   */
  worker?: EmbeddedWorkerConfig;
  /**
   * Directory (relative to the app root) the provider scans at boot for workflow classes
   * (`BaseWorkflow` subclasses) to auto-register on the engine — the
   * `app/workflows` convention, mirroring `@adonisjs/queue`'s
   * `app/jobs`. Default `'app/workflows'`. Set `false` to disable discovery entirely (register by
   * hand with `engine.register(...)`). A missing directory is fine — nothing to register. It governs
   * workflow discovery only: `app/steps` ({@link stepsPath}) and the run-request responder still boot.
   *
   * A modular app lists several directories (`['app/orders/flows', 'app/billing/flows']`): every
   * root is scanned, and the same workflow name + version defined by two different classes in two
   * roots throws at boot naming both files. An empty array is the same as `false`.
   */
  workflowsPath?: string | readonly string[] | false;
  /**
   * Directory (relative to the app root) the provider scans at boot for `@Step`-decorated classes and
   * `defineStep(...)` handlers to auto-register on the app's transport — the `app/steps` convention,
   * mirroring `app/workflows`. Each discovered handler is served by name so `ctx.step('name', input)`
   * (or a typed ref) routes to it with zero manual `transport.handle(...)`. Default `'app/steps'`. Set
   * `false` to disable (register by hand). A missing directory is fine — nothing to register.
   *
   * Accepts several directories too, like {@link workflowsPath}; the same step name defined by two
   * different handlers in two roots throws at boot naming both files. An empty array is the same as
   * `false`.
   */
  stepsPath?: string | readonly string[] | false;
}

/**
 * Shape of `config/durable.ts` — a **topology-discriminated union** (spec §5). TypeScript narrows the
 * accepted config on the `topology` literal, so each topology gets exactly the right fields and an
 * invalid combination is a compile error. The headline invariant: a `tenant` config may not name a
 * store (`store?: never` on {@link TenantConfig}), making store-less isolation a compile-time fact.
 * A config with no `topology` lands on {@link StandaloneConfig} — the default.
 */
export type DurableConfig = StandaloneConfig | ControlPlaneConfig | TenantConfig;

/**
 * Identity helper giving `config/durable.ts` full type-checking. Overloaded so the return type
 * **narrows on `topology`**: pass a `tenant` config and you get a {@link TenantConfig} back, etc. The
 * `topology` is defaulted to `'standalone'` at runtime, so a config that omits it still boots as the single-process standalone engine.
 */
export function defineConfig(config: TenantConfig): TenantConfig;
export function defineConfig(config: ControlPlaneConfig): ControlPlaneConfig;
export function defineConfig(config?: StandaloneConfig): StandaloneConfig;
export function defineConfig(config: DurableConfig): DurableConfig;
export function defineConfig(config: DurableConfig = { topology: 'standalone' }): DurableConfig {
  // `role` was renamed to `topology` in 1.0. Refuse the old key: ignoring it would boot a
  // control-plane or tenant config as `standalone`, silently.
  if ('role' in (config as object)) {
    throw new Error(
      "@adonis-agora/durable: `role` was renamed to `topology` in config/durable.ts (same values: 'standalone' | 'control-plane' | 'tenant'). Rename the key.",
    );
  }
  if ((config as { topology?: unknown }).topology === 'tenant') {
    // `partition` moved into the `tenant` block in 1.0 (`tenant: { partition, token }`), the same
    // place every Agora lib reads it. Refuse the old key instead of booting a pod with no partition.
    if ('partition' in (config as object)) {
      throw new Error(
        '@adonis-agora/durable: `partition` moved into the `tenant` block in config/durable.ts: `tenant: { partition, token }`.',
      );
    }
    // `tenant` may be left out: authkit-client supplies `partition`/`token` at boot (a missing one
    // fails the boot there, naming both fixes). One given here must still be a non-empty string.
    const partition = (config as { tenant?: { partition?: unknown } }).tenant?.partition;
    if (partition !== undefined && (typeof partition !== 'string' || partition.length === 0)) {
      throw new Error(
        "@adonis-agora/durable: `tenant.partition` must be a non-empty string in config/durable.ts (or leave it out and let @adonis-agora/authkit-client's `service` supply it).",
      );
    }
  }
  // Default the discriminant so downstream (provider, gateway) can branch on a always-present `topology`
  // without re-deriving it. `...config` wins, so an explicit topology is preserved.
  // What the selected drivers run on, for telescope's Architecture page. The provider refines it
  // at register, once the app's `database` config names the default Lucid connection.
  const resolved = { topology: 'standalone', ...config } as DurableConfig;
  return describeStackUse(resolved, durableStackUses(resolved));
}

export type {
  AdmissionContext,
  AdmissionFactory,
  ControlPlaneConfig,
  ControlPlaneContext,
  ControlPlaneFactory,
  DbTransportConfig,
  EventEmitterTransportConfig,
  LucidStoreConfig,
  MemoryTransportConfig,
  QueueTransportConfig,
  RedisAdmissionConfig,
  RedisControlPlaneConfig,
  StandaloneConfig,
  StoreContext,
  StoreFactory,
  TenantConfig,
  TenantVerifier,
  TransportContext,
  TransportFactory,
  VerifiedTenant,
};
export { admissions, controlPlanes, stores, transports };
