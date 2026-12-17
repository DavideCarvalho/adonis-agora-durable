/**
 * API client for the `@adonis-agora/durable` dashboard SPA. Talks JSON over `fetch` to the routes
 * mounted by `packages/adonis/providers/dashboard_provider.ts` (default base `/durable`, JSON API at
 * `<base>/api`).
 *
 * This is a from-scratch port of `@dudousxd/nestjs-durable-dashboard`'s `durable-client.ts`, kept
 * behaviourally identical wherever the AdonisJS engine exposes the same data (deliberate: every UI
 * component under `src/app/` was ported unedited and imports these exact names/shapes). Divergences
 * from the NestJS client are called out inline. Two notes on fields that are optional on the wire:
 *
 * 1. `WorkflowRun.origin` — the engine stores the origin it attributes at start (the `origin` column),
 *    so a run carries one when its registration declared or derived one; older and unattributed runs
 *    have none and bucket under the console's `app` facet. An exact `origin` filter narrows the store
 *    query server-side; the `app` bucket (no origin) filters the loaded page client-side, since an
 *    exact match cannot express absence.
 *    A suspended run's list row carries `waiting` too (the engine's `listSignalWaiters` scan is wired
 *    into `GET /runs`, see `packages/adonis/src/dashboard/handlers.ts`'s `listRuns`).
 * 2. `WorkerHeartbeat.status` (rss/cpu/concurrency telemetry) — present when the worker's heartbeat
 *    carries a `WorkerStatus` payload (the BullMQ, queue and db transports pass it through as the
 *    worker wrote it). A beat without one (a worker runtime's compact `{ ts }` beat) reads as liveness
 *    only, and the worker card shows no resource-usage details.
 */

// ── Wire types (independent of `@adonis-agora/durable`'s own `Date`-typed engine interfaces — the
// dashboard's `handlers.ts` serializes every `Date` to an ISO string before it reaches this client). ──

// `cancelling`: a compensating cancel is undoing the saga; the run ends `cancelled` (same as the
// NestJS console's union).
export type RunStatus =
  | 'pending'
  | 'running'
  | 'suspended'
  | 'blocked'
  | 'cancelling'
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'dead';

export type StepKind = 'local' | 'remote' | 'sleep' | 'signal';

export interface StepError {
  message: string;
  code?: string;
  /** Structured, JSON-serializable detail of the failure (e.g. validation issues). */
  details?: unknown;
  retryable?: boolean;
  stack?: string;
}

export interface StepEvent {
  at: number;
  level: 'debug' | 'info' | 'warn' | 'error';
  message: string;
  subId?: string;
  name?: string;
  group?: string;
  status?: 'ok' | 'failed' | 'skipped';
  phase?: string;
  process?: string;
  data?: unknown;
}

export interface StepCheckpoint {
  runId?: string;
  seq: number;
  name: string;
  kind: StepKind;
  status: 'pending' | 'running' | 'completed' | 'failed';
  input?: unknown;
  output?: unknown;
  error?: StepError;
  attempts: number;
  workerGroup?: string;
  events?: StepEvent[];
  wakeAt?: number;
  /** Shared `all:<firstSeq>` tag grouping a `ctx.all`/`ctx.gather` fan-out's sibling checkpoints. */
  parallelGroup?: string;
  enqueuedAt?: string;
  startedAt: string;
  finishedAt: string;
  /** The fields the console's `redact` hook hid on this step (names only). */
  redactedFields?: string[];
}

/** What a suspended run is parked on — populated on `GET /runs` list rows via the server's bulk
 *  signal-waiter scan (see module doc). Absent on a server too old to have it (or a store-less
 *  `tenant` pod that can't do the scan), in which case `deriveRunState` falls back to its other
 *  signals (timeline, worker health) instead of the "awaiting" detail line. */
export interface RunWaiting {
  /** `run` is a `ctx.waitForRun`, whose `name` is the run waited for. */
  on: 'signal' | 'webhook' | 'child' | 'breakpoint' | 'run';
  name: string;
}

export interface WorkflowRun {
  id: string;
  workflow: string;
  workflowVersion: string;
  status: RunStatus;
  namespace?: string;
  input?: unknown;
  output?: unknown;
  error?: StepError;
  wakeAt?: number;
  recoveryAttempts?: number;
  tags?: string[];
  searchAttributes?: Record<string, string | number | boolean>;
  /** The package that declared the workflow. NOTE: always `undefined` today (gap #1). */
  origin?: string;
  /** The organization (tenant) the run belongs to, when the app turned tenancy on. */
  tenantId?: string;
  tenantKind?: string;
  createdAt: string;
  updatedAt: string;
  waiting?: RunWaiting;
  /** The fields the console's `redact` hook hid on this run (names only; run detail). */
  redactedFields?: string[];
}

/** The console's "Organization" control (`GET /tenants`). */
export interface TenantPicker {
  /** `off`: tenancy off. `none`: the viewer has no organization. `fixed`: one. `pick`: several. */
  mode: 'off' | 'none' | 'fixed' | 'pick';
  /** The viewer may see every organization (and "All organizations" is offered). */
  all: boolean;
  selected: string | null;
  tenants: Array<{ id: string; label: string }>;
}

/** The organization picked in this page's URL (`?tenant=`), sent with every API call. */
export function selectedTenant(): string | undefined {
  if (typeof window === 'undefined') return undefined;
  const value = new URLSearchParams(window.location.search).get('tenant');
  return value && value !== '*' ? value : undefined;
}

/** `path` with the picked organization appended as `tenant=` (no-op when none is picked). */
export function withTenant(path: string): string {
  const tenant = selectedTenant();
  if (tenant === undefined) return path;
  return `${path}${path.includes('?') ? '&' : '?'}tenant=${encodeURIComponent(tenant)}`;
}

/** The console's app selector (`GET /apps`): this app, and the other apps it also shows. */
export interface AppPicker {
  local: { label: string };
  apps: Array<{
    id: string;
    label: string;
    /** How the console reaches the app: `federated` = it reads the app's own store. Older servers omit it. */
    mode?: 'control-plane' | 'federated' | undefined;
    /** Who runs actions on its runs: `app` = sent to the app; `none` = browse only; `here` = this server. */
    actions?: 'here' | 'app' | 'none' | undefined;
  }>;
  selected: string | null;
  /**
   * What this viewer may do (`durable:runs:write`, …), when the console's `authorize` narrows it.
   * Absent: everything. The console disables what it does not include; the server refuses it anyway.
   */
  capabilities?: string[] | undefined;
}

/** The other app picked in this page's URL (`?app=`), sent with every API call; none = this app. */
export function selectedApp(): string | undefined {
  if (typeof window === 'undefined') return undefined;
  const value = new URLSearchParams(window.location.search).get('app');
  return value || undefined;
}

/** `path` with the picked organization (`tenant=`) and the picked app (`app=`) appended. */
export function withScope(path: string): string {
  const scoped = withTenant(path);
  const app = selectedApp();
  if (app === undefined) return scoped;
  return `${scoped}${scoped.includes('?') ? '&' : '?'}app=${encodeURIComponent(app)}`;
}

export interface RunDetail {
  run: WorkflowRun;
  timeline: StepCheckpoint[];
  children?: string[];
  /** The fans drawn as one node each: their members are absent from `timeline`. */
  fans?: FanSummary[] | undefined;
  /** How many children the run has, when `children` lists only the first of them. */
  childCount?: number | undefined;
  /** Runs this run's settling started (`@OnWorkflowCompleted` / `@OnWorkflowFailed` subscribers). */
  triggered?: string[] | undefined;
  /** The run whose settling started this one, with its status and the trace id of its span when
   *  the server read them. */
  triggeredBy?: LifecycleSource | undefined;
  /** The workflows a settled run's lifecycle event goes to; absent when there are none. */
  lifecycleSubscribers?: string[] | undefined;
  /** Who starts whom through lifecycle events, for this run's workflow, when anyone does. */
  workflowLifecycle?: WorkflowLifecycleLinks | undefined;
  /** Where a settled run's lifecycle event stands for each subscriber. */
  lifecycleDeliveries?: LifecycleDelivery[] | undefined;
  /** The runs this suspended run waits for through `ctx.waitForRun`. */
  waitsFor?: RunWaitLink[] | undefined;
  /** The runs waiting for this one through `ctx.waitForRun`. */
  awaitedBy?: RunWaitLink[] | undefined;
  /** The fields the store encrypts at rest (the console shows them decrypted). Absent: none known. */
  encryptedAtRest?: { run: string[]; step: string[] } | undefined;
}

/** The run whose settling started a run. */
export interface LifecycleSource {
  runId: string;
  kind: 'completed' | 'failed';
  status?: RunStatus | undefined;
  namespace?: string | undefined;
  /** The W3C trace id of the source run's span, when it recorded one. */
  traceId?: string | undefined;
}

/** One end of a `ctx.waitForRun` wait: the other run, the waiting run's `seq`, and the other run's
 *  status when the server could read it. */
export interface RunWaitLink {
  runId: string;
  seq: number;
  status?: RunStatus | undefined;
  namespace?: string | undefined;
}

/**
 * Where a settled run's lifecycle event stands for one subscriber: `started` (its run exists),
 * `owed` (still pending), `failed` (its last delivery failed; a republish retries it), `coalesced`
 * (routed into a debounce/batch accumulator) or `not-started`.
 */
export interface LifecycleDelivery {
  subscriber: string;
  state: 'started' | 'owed' | 'failed' | 'coalesced' | 'not-started';
  /** The subscriber's run when `started`; the accumulator run when `coalesced` and derivable. */
  runId?: string | undefined;
  status?: RunStatus | undefined;
  namespace?: string | undefined;
  /** Epoch ms the subscriber became owed. */
  owedSince?: number | undefined;
  /** Epoch ms the sweep drops an owed subscriber no live instance has. */
  orphanAt?: number | undefined;
  /** Why a `failed` subscriber could not be started, when the server knows it. */
  error?: string | undefined;
}

/**
 * One workflow that starts when another settles (`GET /workflows/:name/lifecycle`). `local` is what
 * the answering instance registers, with what its subscription does to the payload; an entry only
 * live workers announce (a Python subscriber) states none of that.
 */
export interface LifecycleSubscriptionLink {
  /** The other end: the subscriber on `startsOnSettle`, the settling workflow on `startedBy`. */
  workflow: string;
  kind: 'completed' | 'failed';
  /** Registered on the answering instance. */
  local: boolean;
  /** Announced by at least one live worker. */
  announced: boolean;
  /** The subscription filters payloads with `where`. */
  where: boolean;
  /** The subscription maps the payload to the run's input with `input`. */
  input: boolean;
  /** The subscriber coalesces events: debounced or batched, and whether per `key`. */
  coalesce?: { mode: 'debounce' | 'batch'; keyed: boolean } | undefined;
}

/** Who starts whom through lifecycle events, for one workflow. */
export interface WorkflowLifecycleLinks {
  workflow: string;
  /** Workflows that start when this one settles. */
  startsOnSettle: LifecycleSubscriptionLink[];
  /** Workflows whose settling starts this one. */
  startedBy: LifecycleSubscriptionLink[];
}

/**
 * `GET /workflows/:name/lifecycle`: the workflow's lifecycle links plus, when the dashboard reads its
 * process's metrics, how many runs each subscriber in `startsOnSettle` was started for and how many
 * starts failed, since that process started.
 */
export interface WorkflowLifecyclePage extends WorkflowLifecycleLinks {
  triggerCounts?: Record<string, { triggered: number; failed: number }> | undefined;
}

/** What republishing a run's lifecycle event did (`POST /runs/:id/republish-lifecycle`). */
export interface RepublishLifecycleResult {
  runs: number;
  /** Subscriber runs it started; one that already existed is not counted. */
  started: number;
  failed: { runId: string; subscriber: string; error: string }[];
}

/**
 * A parallel fan the server summarized instead of listing (`GET /runs/:id` does it for a fan wider
 * than 50 members unless asked for `?full=true`): one node, its progress, and its first failures.
 */
export interface FanSummary {
  /** The fan's `parallelGroup`. */
  group: string;
  /** The members' common step name, or `child runs` for a fan of child workflows. */
  label: string;
  firstSeq: number;
  lastSeq: number;
  /** Members started so far: steps, or child runs (a folded checkpoint counts as the children it stands for). */
  size: number;
  /** The fan's declared size, when its group carries it — more than `size` while waves are still
   *  to be sent, and for good when a failFast fan stopped early. */
  total?: number | undefined;
  /** `total - size`: members not started yet, or never to start once the run has finished. */
  notStarted?: number | undefined;
  /** The fan stops at its first failure. */
  failFast: boolean;
  /** Members by status. A child that failed counts as `failed`. */
  counts: Partial<Record<StepCheckpoint['status'], number>>;
  startedAt?: string | undefined;
  finishedAt?: string | undefined;
  /** The first failed members, so a failure shows without paging. */
  failures: StepCheckpoint[];
}

/** One page of a summarized fan's members, in seq order; `meta.total` counts every matching member. */
export type FanPage = OffsetPage<StepCheckpoint>;

export interface FanPageOptions {
  /** 1-based page. */
  page?: number | undefined;
  /** Members per page (the server caps it at 500). */
  size?: number | undefined;
  /** Only failed members (a failed step, or a child that failed). */
  failed?: boolean | undefined;
}

/** This deployment's durable role — the AdonisJS engine has three (NestJS's `DurableTopology` only
 *  distinguishes `control-plane`/`tenant`; `standalone` is the single-process default here). */
export interface DurableTopology {
  role: 'control-plane' | 'standalone' | 'tenant';
  tenant?: string;
  /** How the served app protects run data (the header's badges). Absent on an older server or app:
   *  no badge is shown. */
  protection?: ConsoleProtection | undefined;
}

/** How a broker transport seals its messages. `secret` signs them only; `plain` does neither. */
export type MessagesMode = 'app-key' | 'secret' | 'crypto' | 'tenant-key' | 'plain';

/** What `GET /topology` says about the served app's protection: names and modes, no key material. */
export interface ConsoleProtection {
  /** One per broker transport (pool members included), then the control plane. Empty: no broker. */
  messages: Array<{ transport: string; mode: MessagesMode; acceptPlain: boolean }>;
  /** The state store's encryption at rest. Absent: not known (a tenant pod). */
  store?: { codec: boolean; coverage: 'payloads' | 'extended' | null } | undefined;
  /** Whether the console's `redact` hooks hide run / step fields. */
  redact: { run: boolean; checkpoint: boolean };
}

/** One ticked schedule with its live control state — `GET /schedules`' `data` rows, verbatim (the server
 *  serializes the engine's `ScheduleInfo` as-is: the fire instants stay epoch ms, not ISO strings,
 *  unlike a run row's `createdAt`). Exactly one of `cron`/`everyMs` is set per schedule. */
export interface ScheduleInfo {
  key: string;
  workflow: string;
  cron?: string;
  everyMs?: number;
  timezone?: string;
  overlap?: 'allow' | 'skip';
  namespace?: string;
  /** Effective pause state: the runtime override when one was issued, else the config's `paused`. */
  paused: boolean;
  /** Whether the current pause state came from a runtime (console) override. */
  pausedAtRuntime: boolean;
  /** Epoch ms the current window fired (its deterministic bucket). */
  lastFireAt: number;
  /** Epoch ms of the next fire. */
  nextFireAt: number;
  /** The current window's deterministic run id (what "Run now" would start). */
  currentWindowRunId: string;
  /** The current window's run status, when that run exists. */
  lastRunStatus?: RunStatus;
}

/** Outcome of `POST /runs/:id/updates/:name` — the workflow's registered validator arbitrated
 *  server-side. The rejected arm never reaches a caller of {@link durableClient.update}: the server
 *  spells a rejection as a 422 whose body carries it, thrown as a {@link DurableActionError}. */
export interface UpdateResult {
  accepted: boolean;
  reason?: string;
  /** `null` = accepted and buffered (no live waiter yet — the run consumes it when it reaches
   *  `ctx.onUpdate`), same reliable-delivery convention as a task completion's `delivered: false`. */
  run?: RunResult | null;
}

/** A `ctx.task` completion/failure's answer: `delivered: false` means no waiter was live YET — the
 *  outcome was BUFFERED and the run consumes it when it reaches the task's wait (reliable delivery,
 *  see `handlers.ts`'s `completeTaskRun`), which is a success, not a miss. */
export interface TaskDelivery {
  result: RunResult | null;
  delivered: boolean;
}

// ── Fleet compat (`GET /compat` — `packages/adonis/src/dashboard/compat.ts`'s response, verbatim) ──

/** How one live worker's descriptor negotiated against the control plane (design §7.4). */
export type CompatOutcome = 'compatible' | 'degraded' | 'incompatible';

/** One live worker pod, negotiated against the control plane. */
export interface CompatPod {
  instanceId: string;
  runtime?: string;
  sdk?: string;
  protocol: number;
  protocolRange: [number, number];
  capabilities: string[];
  outcome: CompatOutcome;
  /** Highest common protocol major, or `null` when the ranges do not overlap (incompatible). */
  negotiatedProtocol: number | null;
  incompatible: boolean;
  /** The red-flag reason — precise, structured copy. Absent when compatible. */
  reason?: string;
  missingOnRemote: string[];
  missingOnLocal: string[];
}

/** One routing token's live workers, with the group-level rollups the panel colours by. */
export interface CompatGroup {
  token: string;
  pods: CompatPod[];
  incompatible: boolean;
  degraded: boolean;
}

/** A run parked `blocked` (no compatible worker can take it), with its human reason and — when a
 *  diagnostics event was captured — the structured delta (missing capabilities, protocol ranges). */
export interface CompatBlockedRun {
  id: string;
  workflow: string;
  namespace?: string;
  status: RunStatus;
  reason: string;
  code?: string;
  requires: string[];
  token?: string;
  missingCapabilities?: string[];
  controlPlaneRange?: [number, number];
  workerRanges?: Record<string, [number, number]>;
  updatedAt: string;
}

/** The fleet health / protocol-compatibility report: per-group compatibility + blocked runs. */
export interface CompatReport {
  controlPlane: {
    instanceId: string;
    protocol: number;
    protocolRange: [number, number];
    capabilities: string[];
  };
  groups: CompatGroup[];
  blocked: CompatBlockedRun[];
  incompatibleCount: number;
  blockedCount: number;
}

/** How a worker decides its concurrency. NOTE: not carried by the AdonisJS engine's heartbeat today
 *  (gap #2) — kept for forward compatibility, always absent on {@link WorkerHeartbeat.status}. */
export interface WorkerConcurrencyStatus {
  mode: 'fixed' | 'adaptive';
  limit: number;
  min?: number;
  max?: number;
}

export interface WorkerAdjust {
  at: number;
  from: number;
  to: number;
  reason: 'ram_ceiling' | 'cpu_ceiling' | 'backpressure' | 'grow' | 'shrink';
}

/** A live snapshot of a worker's execution state. NOTE: gap #2 — always absent today. */
export interface WorkerStatus {
  runtime?: 'node' | 'python';
  concurrency: WorkerConcurrencyStatus;
  inFlight: number;
  rssBytes?: number;
  rssLimitBytes?: number;
  rssPct?: number;
  cpuPct?: number;
  throughputPerMin?: number;
  p95Ms?: number;
  lastAdjust?: WorkerAdjust;
}

export interface WorkerHeartbeat {
  group: string;
  instanceId: string;
  lastBeatAt: number;
  status?: WorkerStatus;
}

export interface GroupHealth {
  group: string;
  depth: number;
  liveWorkers: WorkerHeartbeat[];
  kind?: 'workflow' | 'step';
  /** The broker queue the group shares with other groups (BullMQ `taskQueues: 'grouped'`). */
  queue?: string;
  /** That shared queue's depth across all its groups. */
  queueDepth?: number;
  /** Jobs still on the group's own queue while it drains after a switch to a shared queue. */
  drainingDepth?: number;
  /** `depth` was counted from a sample of the shared queue and may undercount. */
  depthSampled?: boolean;
}

export interface RunResult {
  runId: string;
  status: RunStatus;
  output?: unknown;
  error?: StepError;
}

export interface EngineEvent {
  type:
    | 'run.started'
    | 'run.completed'
    | 'run.failed'
    | 'run.suspended'
    | 'step.started'
    | 'step.completed'
    | 'step.failed'
    | 'step.progress'
    | 'capability.unavailable'
    | 'protocol.incompatible'
    | 'run.routed'
    | 'run.unrouted'
    | 'run.triggered'
    | 'run.trigger_failed'
    | 'singleton.admitted';
  runId: string;
  workflow?: string;
  namespace?: string;
  seq?: number;
  /** The step name; the handler on `run.routed`; the subscriber on `run.triggered` / `run.trigger_failed`. */
  name?: string;
  kind?: StepKind;
  durationMs?: number;
  event?: StepEvent;
  error?: StepError;
  /** Why a `run.unrouted` run's onError routes were not applied. */
  reason?: string;
  /** The run a `run.triggered` event started. */
  triggeredRunId?: string;
  at: string;
}

// ── Run-state refinement (ported verbatim from the NestJS client's derivation logic — field names
// line up 1:1 with the AdonisJS engine's own `WorkflowRun`/`StepCheckpoint`/`GroupHealth`). ──────────

export const STALE_PENDING_MS = 10 * 60 * 1000; // 10 min

/** A remote step checkpoint `pending` longer than {@link STALE_PENDING_MS} — likely a lost dispatch. */
export function isStalePending(cp: StepCheckpoint, nowMs: number): boolean {
  if (cp.kind !== 'remote' || cp.status !== 'pending') return false;
  const dispatchedAt = cp.enqueuedAt
    ? new Date(cp.enqueuedAt).getTime()
    : new Date(cp.startedAt).getTime();
  return nowMs - dispatchedAt > STALE_PENDING_MS;
}

export type RunDisplayStatus = RunStatus | 'sleeping' | 'awaiting' | 'no-worker' | 'queued';

export interface RunDisplayState {
  status: RunDisplayStatus;
  detail?: string;
}

/** A run still in flight on its own: executing, parked mid-run, or undoing its saga. */
export function isLiveStatus(status: RunStatus): boolean {
  return status === 'running' || status === 'suspended' || status === 'cancelling';
}

const SINGLETON_INFLIGHT = new Set<RunStatus>(['running', 'suspended', 'blocked', 'cancelling']);
/** Mirrors `SINGLETON_ADMITTED_TAG` in `@adonis-agora/durable`: the run holds a singleton slot. */
const SINGLETON_ADMITTED_TAG = 'durable:singleton:admitted';

/** Strip the route-by-handler `@partition` suffix so a run's `workflow` matches its `GroupHealth.group`. */
export function baseGroup(group: string): string {
  const at = group.lastIndexOf('@');
  return at === -1 ? group : group.slice(0, at);
}

function groupIsStalled(group: string, health: readonly GroupHealth[]): boolean {
  const base = baseGroup(group);
  const entries = health.filter((h) => baseGroup(h.group) === base);
  const anyBacklog = entries.some((h) => h.depth > 0);
  const anyWorker = entries.some((h) => h.liveWorkers.length > 0);
  return anyBacklog && !anyWorker;
}

function tokenDetail(token: string): string {
  if (token.startsWith('wh:')) return `webhook ${token}`;
  if (token.startsWith('child:')) return `child ${token.slice('child:'.length)}`;
  return `signal ${token}`;
}

export function singletonLeader(
  run: WorkflowRun,
  runs: readonly WorkflowRun[],
): WorkflowRun | undefined {
  const tag = run.tags?.find((t) => t.startsWith('singleton:'));
  if (!tag) return undefined;
  // A run holding a durable slot (the engine's reserved admission tag) is never queued, even while
  // it sleeps; another run's leader is the holder of the slot, not merely the oldest in-flight run.
  if (run.tags?.includes(SINGLETON_ADMITTED_TAG)) return undefined;
  const inflight = runs
    .filter((r) => SINGLETON_INFLIGHT.has(r.status) && r.tags?.includes(tag))
    .sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.id.localeCompare(b.id));
  return inflight.find((r) => r.tags?.includes(SINGLETON_ADMITTED_TAG)) ?? inflight[0];
}

function waitingDetail(waiting: RunWaiting): string {
  return `${waiting.on} ${waiting.name}`;
}

export function deriveRunState(
  run: WorkflowRun,
  ctx: {
    runs: readonly WorkflowRun[];
    health: readonly GroupHealth[];
    timeline?: readonly StepCheckpoint[];
  },
): RunDisplayState {
  if (run.status !== 'suspended') {
    if (run.status === 'pending' && groupIsStalled(run.workflow, ctx.health)) {
      return { status: 'no-worker', detail: run.workflow };
    }
    // `blocked` is first-class, NOT folded into the generic no-worker badge: a blocked run is
    // parked because no COMPATIBLE worker exists (protocol/capability mismatch — see the server's
    // `/compat` panel), which starting another worker of the same old build cannot fix. The
    // human reason lives on `run.error.message`; the workflow name is the fallback detail.
    if (run.status === 'blocked') {
      return { status: 'blocked', detail: run.error?.message ?? run.workflow };
    }
    return { status: run.status };
  }

  const leader = singletonLeader(run, ctx.runs);
  if (leader && leader.id !== run.id) {
    return { status: 'queued', detail: `behind leader ${leader.id.slice(0, 8)}` };
  }

  const pending = ctx.timeline?.find((s) => s.status === 'pending' || s.status === 'running');
  if (pending) {
    // The run failed and handed its failure to an onError handler, whose name the waiter's input holds.
    if (pending.name.startsWith(`signal:child:${run.id}.onError.`)) {
      const handler = (pending.input as { workflow?: unknown } | undefined)?.workflow;
      return {
        status: 'awaiting',
        detail: typeof handler === 'string' ? `failure handler ${handler}` : 'failure handler',
      };
    }
    if (pending.kind === 'signal') return { status: 'awaiting', detail: tokenDetail(pending.name) };
    if (pending.kind === 'sleep') return { status: 'sleeping' };
    if (pending.workerGroup && groupIsStalled(pending.workerGroup, ctx.health)) {
      return { status: 'no-worker', detail: baseGroup(pending.workerGroup) };
    }
    return { status: 'running' };
  }

  if (run.waiting) return { status: 'awaiting', detail: waitingDetail(run.waiting) };

  if (groupIsStalled(run.workflow, ctx.health))
    return { status: 'no-worker', detail: run.workflow };
  // With the timeline in hand, nothing is in flight and nothing names the wait: the run is parked,
  // not running. A list row has no timeline, and a suspended run there may well have a step out.
  if (ctx.timeline) return { status: 'suspended' };
  return { status: 'running' };
}

export function runDisplayStatus(run: WorkflowRun, timeline?: StepCheckpoint[]): RunDisplayStatus {
  if (run.status !== 'suspended') return run.status;
  if (timeline?.some((s) => s.status === 'pending' || s.status === 'running')) return 'running';
  if (run.wakeAt != null) return 'sleeping';
  if (timeline) return 'awaiting';
  return 'running';
}

// ── HTTP transport ─────────────────────────────────────────────────────────────────────────────────

/** `id` of the JSON data block the provider injects into `index.html` (`spa.ts`'s `CONFIG_ELEMENT_ID`). */
export const CONFIG_ELEMENT_ID = 'durable-dashboard-config';

/**
 * The deployment config the provider handed this page: `{ base, api }` in a
 * `<script type="application/json">` DATA block, not globals set by an inline script. The
 * difference is the whole bug it fixes: a host Content-Security-Policy of
 * `script-src 'self' 'nonce-…'` (shield's `@nonce`) refuses an un-nonced inline script without a
 * word, so the globals were never set, the URLs below fell back to `/durable/api`, and a console
 * mounted anywhere else answered 404 to all of its own requests while rendering perfectly. A data
 * block is never executed, so no policy can refuse it.
 */
function readConfig(): { base?: unknown; api?: unknown } {
  if (typeof document === 'undefined') return {};
  const element = document.getElementById(CONFIG_ELEMENT_ID);
  if (element === null) return {};
  try {
    const parsed: unknown = JSON.parse(element.textContent ?? '');
    return typeof parsed === 'object' && parsed !== null ? (parsed as { base?: unknown }) : {};
  } catch {
    return {};
  }
}

function uiBase(): string {
  // Checked with `typeof ... === 'string'` (not a truthy check): the provider sends `''` for a
  // root-mounted dashboard (`path: ''`), which is a deliberate, valid base — a truthy check would
  // silently fall through to the `/durable` default instead of honoring it.
  const injected = readConfig().base;
  if (typeof injected === 'string') return injected;
  return '/durable';
}

function apiBase(): string {
  const injected = readConfig().api;
  if (typeof injected === 'string') return injected;
  return `${uiBase()}/api`;
}

/** The `redirectTo` a `401` body carries when the console's `authorize` asked for a redirect. */
async function readRedirectTo(res: Response): Promise<string | undefined> {
  try {
    const body: unknown = await res.json();
    if (typeof body !== 'object' || body === null) return undefined;
    const target = (body as { redirectTo?: unknown }).redirectTo;
    return typeof target === 'string' && target !== '' ? target : undefined;
  } catch {
    return undefined;
  }
}

/** On a `401`, go where `authorize` asked (`redirectTo`), else reload the console page so the
 *  server answers the navigation itself (its access-denied page, or its own redirect). */
function redirectToAuthSurface(redirectTo: string | undefined): void {
  if (typeof window === 'undefined') return;
  window.location.href = redirectTo ?? (uiBase() || '/');
}

/**
 * The host app's CSRF token, when it sets one: shield publishes it as an `XSRF-TOKEN` cookie for a
 * browser client to echo back in `x-xsrf-token`. Without it every action POST is refused (shield
 * answers with a redirect). No cookie, no header: a host without shield needs none.
 */
function csrfHeader(): Record<string, string> {
  if (typeof document === 'undefined') return {};
  const match = /(?:^|;\s*)XSRF-TOKEN=([^;]*)/.exec(document.cookie);
  const token = match?.[1];
  if (!token) return {};
  return { 'x-xsrf-token': decodeURIComponent(token) };
}

/** What a request that the server answered with a redirect, not with the API's JSON, throws. */
const REDIRECTED =
  'The server redirected this request instead of answering it, usually because the session or its CSRF token expired. Reload the page and try again.';

/**
 * Send one API request. A write (anything but GET) carries the CSRF header and does not follow a
 * redirect: shield answers a refused token with a 302 to the page, which `fetch` would otherwise
 * follow to an HTML 200 the console then mistakes for success. A 401 goes to the auth surface.
 */
async function send(path: string, init?: RequestInit): Promise<Response> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const write = method !== 'GET' && method !== 'HEAD';
  const res = await fetch(apiBase() + withScope(path), {
    ...init,
    ...(write
      ? {
          headers: { ...(init?.headers as Record<string, string> | undefined), ...csrfHeader() },
          redirect: 'manual' as const,
        }
      : {}),
  });
  if (res.status === 401) {
    redirectToAuthSurface(await readRedirectTo(res));
    throw new Error('Not signed in; redirecting.');
  }
  if (res.type === 'opaqueredirect' || res.redirected || (res.status >= 300 && res.status < 400)) {
    throw new DurableActionError(res.status, REDIRECTED, undefined);
  }
  return res;
}

async function http<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await send(path, init);
  if (!res.ok) throw await actionError(res);
  return (await res.json()) as T;
}

/**
 * A refusal the console must READ, not just report: the human-in-the-loop verbs answer with
 * structured bodies — `POST /runs/:id/signal`'s 409 carries `waitingOn` (the tokens the run IS
 * parked on, offered as choices), `POST /runs/:id/updates/:name`'s 422 carries the validator's
 * `reason`. The plain {@link http} throws a bare status-line `Error` and drops the body; the verbs
 * below throw this instead, body attached. `message` prefers the body's own `error` copy.
 */
export class DurableActionError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly body: unknown,
  ) {
    super(message);
    this.name = 'DurableActionError';
  }
}

/** The 409 body's `waitingOn` token list, when `error` is a {@link DurableActionError} carrying one
 *  — what the deliver-signal dialog offers as selectable tokens after a typo'd/stale token. */
export function waitingOnTokens(error: unknown): string[] | undefined {
  if (!(error instanceof DurableActionError)) return undefined;
  if (typeof error.body !== 'object' || error.body === null) return undefined;
  const waitingOn = (error.body as { waitingOn?: unknown }).waitingOn;
  if (!Array.isArray(waitingOn)) return undefined;
  return waitingOn.filter((t): t is string => typeof t === 'string');
}

/** Same transport as {@link http}, but a non-OK answer throws a {@link DurableActionError} with the
 *  parsed body attached (401 still redirects to the auth surface first, like every other request). */
async function httpAction<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await send(path, init);
  if (!res.ok) throw await actionError(res);
  return (await res.json()) as T;
}

/** A non-2xx answer as a {@link DurableActionError}, its message the body's `error` when it has one. */
async function actionError(res: Response): Promise<DurableActionError> {
  let body: unknown;
  try {
    body = await res.json();
  } catch {
    body = undefined;
  }
  const copy =
    typeof body === 'object' &&
    body !== null &&
    typeof (body as { error?: unknown }).error === 'string'
      ? (body as { error: string }).error
      : `${res.status} ${res.statusText}`;
  return new DurableActionError(res.status, copy, body);
}

/** `POST` a JSON body (or none) through {@link httpAction}. `JSON.stringify` drops `undefined`
 *  properties, so an empty payload/arg/result never reaches the wire as `null`. */
function postAction<T>(path: string, body?: Record<string, unknown>): Promise<T> {
  return httpAction<T>(path, {
    method: 'POST',
    ...(body !== undefined
      ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }
      : {}),
  });
}

export interface RunFilterOptions {
  namespace?: string | string[] | undefined;
  /** One workflow narrows; several match ANY of them (the workflow picker's multi-select). */
  workflow?: string | string[] | undefined;
  /** See module doc note #1 — an exact match, narrowed server-side; it cannot select unattributed
   *  runs (the `app` bucket filters client-side). */
  origin?: string | undefined;
}

import { FilterQueryBuilder, type OffsetPage } from '@adonis-agora/filter-client';
import type { RunPredicates, RunValueField, RunValueRow } from './run-query-string.js';
// The console's filter shapes live in `run-query-string.ts` (built on the filter lib's builder
// classes); re-exported here because `./client` resolves to this file.
import { runQueryString } from './run-query-string.js';

export type { OffsetPage, OffsetPageMeta } from '@adonis-agora/filter-client';
export type { RunPredicates, RunValueField, RunValueRow } from './run-query-string.js';

/** `page`/`size` for a `/runs` page request. `page` is 1-based; the server defaults it to 1,
 *  defaults `size` to 50 and caps `size` at 200. Both optional. */
export interface RunPageOptions {
  page?: number;
  size?: number;
  /** Page by cursor (what the runs board does): `size` per page, `after` past the first. */
  cursor?: boolean;
  /** The previous page's `meta.nextCursor`. */
  after?: string;
}

/** The cursor envelope's `meta`: no total; `nextCursor` goes back as `after`. */
export interface RunsCursorMeta {
  nextCursor: string | null;
  prevCursor: string | null;
  hasNext: boolean;
  hasPrev: boolean;
}

/**
 * One page of `/runs`: `{ data, meta }` — the cursor `meta` when asked by cursor, else the offset one
 * (`{ total, perPage, currentPage, lastPage, firstPage }`).
 */
export interface RunsPage {
  data: WorkflowRun[];
  meta: RunsCursorMeta | OffsetPage<WorkflowRun>['meta'];
}

/** `GET /runs`' answer: the page, plus every run status for the chips. */
interface RunsListResponse extends RunsPage {
  statuses: RunStatus[];
}

/** Server-side ceiling on a bulk action's matched set (`handlers.ts`'s `bulkAction` lists with
 *  `size: 500`). A response whose `matched` equals this cap probably left runs untouched. */
export const BULK_MATCH_CAP = 500;

interface RunResponse {
  result: RunResult;
}

interface RetryWithInputResponse {
  result: { runId: string };
}

export const durableClient = {
  async runs(
    status?: RunStatus,
    tag?: string | string[],
    attr?: string[],
    opts?: RunFilterOptions,
  ): Promise<WorkflowRun[]> {
    const { data } = await durableClient.runsPage(status, tag, attr, opts);
    return data;
  },
  /** Same filters as {@link runs}, plus `page`/`size` paging, keeping the server's `meta` (the
   *  total and the last page) so the infinite-scrolling runs list knows when to stop. */
  async runsPage(
    status?: RunStatus,
    tag?: string | string[],
    attr?: string[],
    opts?: RunFilterOptions,
    page?: RunPageOptions,
  ): Promise<RunsPage> {
    const qs = runQueryString({ status, tag, attr, ...opts }, page ?? {});
    const res = await http<RunsListResponse>(qs ? `/runs?${qs}` : '/runs');
    return { data: res.data, meta: res.meta };
  },
  /**
   * The distinct values one filter field takes across the runs matching the OTHER active predicates,
   * most common first — what a value picker lists instead of asking an operator to type blind.
   *
   * Scoped by the rest of the filter on purpose: pick a tenant, and the tag picker offers that
   * tenant's tags. `limit` bounds the answer, which matters rather than being a nicety — tag and
   * search-attribute cardinality grows with the data, so the unbounded answer is a listing.
   *
   * `offset` walks that bound (the picker loads as it scrolls) and `search` narrows it, both over
   * the WHOLE matching set. Searching the fetched page instead would make the values the bound cut
   * unfindable — which is exactly when an operator starts typing.
   */
  async values(
    field: RunValueField,
    scope: RunPredicates = {},
    opts?: { limit?: number; offset?: number; search?: string },
  ): Promise<RunValueRow[]> {
    const qs = runQueryString(scope, {}, { field, ...opts });
    return http<RunValueRow[]>(`/runs/values?${qs}`);
  },
  run(id: string): Promise<RunDetail> {
    return http<RunDetail>(`/runs/${encodeURIComponent(id)}`);
  },
  /** One page of a summarized fan's members — the ones {@link run} left out of its timeline. */
  fanMembers(runId: string, group: string, opts: FanPageOptions = {}): Promise<FanPage> {
    const builder = new FilterQueryBuilder();
    if (opts.failed) builder.where('status', 'failed');
    if (opts.page !== undefined || opts.size !== undefined) {
      builder.page(opts.page ?? 1, opts.size ?? 100);
    }
    const qs = builder.toQueryString();
    const path = `/runs/${encodeURIComponent(runId)}/fans/${encodeURIComponent(group)}`;
    return http<FanPage>(qs ? `${path}?${qs}` : path);
  },
  /** Per-group worker health (queue backlog + live worker heartbeats) for the Workers panel. */
  async workers(): Promise<GroupHealth[]> {
    const res = await http<{ data: GroupHealth[] }>('/workers');
    return res.data;
  },
  topology(): Promise<DurableTopology> {
    return http<DurableTopology>('/topology');
  },
  /** The apps this console shows (the federated console's selector). */
  apps(): Promise<AppPicker> {
    return http<AppPicker>('/apps');
  },
  /** The organizations this viewer may pick (tenancy). */
  tenants(): Promise<TenantPicker> {
    return http<TenantPicker>('/tenants');
  },
  /** Record a switch to `tenant` (`'*'` = all organizations); the server audits it. */
  selectTenant(tenant: string): Promise<{ tenant: string }> {
    return http<{ tenant: string }>(`/tenants/${encodeURIComponent(tenant)}/select`, {
      method: 'POST',
    });
  },
  /** Fleet health / protocol compatibility (per-group negotiation + blocked runs) for the Compat
   *  panel. Bare `CompatReport`, unwrapped — the server's `compat` handler sends the body as-is. */
  compat(): Promise<CompatReport> {
    return http<CompatReport>('/compat');
  },
  async retry(id: string): Promise<RunResult> {
    const res = await http<RunResponse>(`/runs/${encodeURIComponent(id)}/retry`, {
      method: 'POST',
    });
    return res.result;
  },
  /** Fix-and-replay: re-run a dead/failed run with a corrected input. Returns the new run's id. */
  async retryWithInput(id: string, input: unknown): Promise<{ runId: string }> {
    const res = await http<RetryWithInputResponse>(
      `/runs/${encodeURIComponent(id)}/retry-with-input`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ input }),
      },
    );
    return res.result;
  },
  /** Bulk retry/cancel every run matching a filter. Returns how many matched + were acted on.
   *  The server acts on at most {@link BULK_MATCH_CAP} matches per call — `matched` hitting the
   *  cap is the "there may be more; run again to continue" signal. */
  bulk(
    action: 'retry' | 'cancel',
    filter: RunFilterOptions & {
      status?: RunStatus | undefined;
      tag?: string | string[] | undefined;
      attr?: string[] | undefined;
      /** `cancel` only — run each matched run's saga compensations before cancelling it. */
      compensate?: boolean | undefined;
    },
  ): Promise<{ matched: number; applied: number }> {
    const { compensate, ...predicates } = filter;
    const qs = runQueryString(predicates);
    const withCompensate = compensate ? `${qs ? `${qs}&` : ''}compensate=true` : qs;
    return http<{ matched: number; applied: number }>(
      `/bulk/${action}${withCompensate ? `?${withCompensate}` : ''}`,
      {
        method: 'POST',
      },
    );
  },
  async cancel(id: string, opts?: { compensate?: boolean }): Promise<RunResult> {
    const qs = opts?.compensate ? '?compensate=true' : '';
    const res = await http<RunResponse>(`/runs/${encodeURIComponent(id)}/cancel${qs}`, {
      method: 'POST',
    });
    return res.result;
  },
  async continue(id: string): Promise<RunResult> {
    const res = await http<RunResponse>(`/runs/${encodeURIComponent(id)}/continue`, {
      method: 'POST',
    });
    return res.result;
  },
  /** Who starts whom through lifecycle events, for one workflow. */
  workflowLifecycle(workflow: string): Promise<WorkflowLifecyclePage> {
    return http<WorkflowLifecyclePage>(`/workflows/${encodeURIComponent(workflow)}/lifecycle`);
  },
  /** Publish a settled run's lifecycle event again, to the subscribers it has not started yet (or
   *  only `subscriber`). */
  async republishLifecycle(id: string, subscriber?: string): Promise<RepublishLifecycleResult> {
    const res = await http<{ result: RepublishLifecycleResult }>(
      `/runs/${encodeURIComponent(id)}/republish-lifecycle`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(subscriber !== undefined ? { subscriber } : {}),
      },
    );
    return res.result;
  },
  /** Re-dispatch a run's stuck `pending` remote steps. Returns the run's status plus how many steps
   *  were re-dispatched. */
  async redispatch(
    id: string,
  ): Promise<{ runId: string; status: RunStatus; redispatched: number }> {
    const res = await http<{ result: { runId: string; status: RunStatus; redispatched: number } }>(
      `/runs/${encodeURIComponent(id)}/redispatch`,
      { method: 'POST' },
    );
    return res.result;
  },
  /**
   * Deliver an external signal payload on `token` — the human-in-the-loop verb for a run parked on
   * `ctx.waitForSignal`. Guarded server-side: unless `force`, the token must be one the run is
   * CURRENTLY waiting on; the 409 (a {@link DurableActionError}) carries `waitingOn`, the tokens it
   * IS parked on — see {@link waitingOnTokens}. Omit `payload` to deliver nothing (`undefined`).
   */
  async signal(
    id: string,
    token: string,
    payload?: unknown,
    opts?: { force?: boolean },
  ): Promise<RunResult> {
    const res = await postAction<RunResponse>(`/runs/${encodeURIComponent(id)}/signal`, {
      token,
      payload,
      ...(opts?.force ? { force: true } : {}),
    });
    return res.result;
  },
  /** Deliver a validated update to a run's `ctx.onUpdate(name)` point. The workflow's registered
   *  validator arbitrates server-side — a rejection throws a 422 {@link DurableActionError} whose
   *  message is the validator's reason, and nothing is delivered. */
  async update(id: string, name: string, arg?: unknown): Promise<UpdateResult> {
    const res = await postAction<{ result: UpdateResult }>(
      `/runs/${encodeURIComponent(id)}/updates/${encodeURIComponent(name)}`,
      { arg },
    );
    return res.result;
  },
  /** Complete a `ctx.task` the run dispatched to an external system. `delivered: false` = buffered
   *  (no live waiter yet — the run consumes it at the task's wait), not a failure. */
  completeTask(id: string, name: string, result?: unknown): Promise<TaskDelivery> {
    return postAction<TaskDelivery>(
      `/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(name)}/complete`,
      { result },
    );
  },
  /** Fail a `ctx.task` with a human reason. Same buffered-delivery semantics as {@link completeTask}. */
  failTask(id: string, name: string, error: string): Promise<TaskDelivery> {
    return postAction<TaskDelivery>(
      `/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(name)}/fail`,
      { error },
    );
  },
  /** Every ticked schedule with live control state + fire windows, sorted by key (`GET /schedules`,
   *  walked page by page). 404s on a topology without runtime schedule control (a store-less
   *  `tenant` pod) — the Schedules view gates on the topology role before asking. */
  async schedules(): Promise<ScheduleInfo[]> {
    const all: ScheduleInfo[] = [];
    for (let page = 1; ; page += 1) {
      const qs = new FilterQueryBuilder().page(page, 200).toQueryString();
      const res = await http<OffsetPage<ScheduleInfo>>(`/schedules?${qs}`);
      all.push(...res.data);
      if (res.meta.currentPage >= res.meta.lastPage) return all;
    }
  },
  /** Pause/resume one schedule fleet-wide at runtime (`POST /schedules/:key/pause|resume`). */
  setSchedulePaused(key: string, paused: boolean): Promise<{ key: string; paused: boolean }> {
    return postAction<{ key: string; paused: boolean }>(
      `/schedules/${encodeURIComponent(key)}/${paused ? 'pause' : 'resume'}`,
    );
  },
  /** Fire a schedule's current window NOW (`POST /schedules/:key/trigger`). Returns the started
   *  (or already-running deterministic) run, so the console can navigate straight to it. */
  async triggerSchedule(key: string): Promise<RunResult> {
    const res = await postAction<RunResponse>(`/schedules/${encodeURIComponent(key)}/trigger`);
    return res.result;
  },
  /** Live-tail a run's lifecycle events over SSE. Calls `onEvent` per event; returns a closer. */
  streamRun(id: string, onEvent: (event: EngineEvent) => void): () => void {
    // A runtime without EventSource (a server render, a DOM shim) gets no live tail; the poll stays.
    if (typeof EventSource === 'undefined') return () => {};
    const source = new EventSource(
      `${apiBase()}${withScope(`/runs/${encodeURIComponent(id)}/stream`)}`,
    );
    source.onmessage = (msg) => {
      try {
        onEvent(JSON.parse(msg.data) as EngineEvent);
      } catch {
        /* ignore malformed event */
      }
    };
    return () => source.close();
  },
};

export { groupSubProcesses, type SubProcess } from './group-subprocesses.js';
export {
  ALL_ORIGINS,
  type EmptyRunsNotice,
  emptyRunsNotice,
  filterByOrigin,
  hasNamedOrigin,
  isUnknownOrigin,
  knownOrigin,
  matchesOrigin,
  type OriginFacet,
  type OriginFilter,
  originFacets,
  originFilterKey,
  originLabel,
  sameOriginFilter,
  UNKNOWN_ORIGIN,
  UNKNOWN_ORIGIN_TITLE,
  unknownOriginCount,
} from './run-origin.js';
export {
  type CompensationSummary,
  compensationDisplayName,
  compensationSummary,
  splitCompensations,
} from './split-compensations.js';
export { classifyWaitToken, type WaitTarget, waitTargetsOf } from './waiting-actions.js';
