/** Keep in sync with this package's `version` in package.json. */
export const VERSION = '1.7.0';

// Re-export the configure hook from the package root so `node ace configure` finds it.
// AdonisJS imports the package MAIN and reads `configure` off the module namespace —
// the `./configure` subpath alone is never consulted.
export { configure } from '../configure.js';
// --- engine + core primitives -----------------------------------------------
export * from './admission.js';
export type {
  AdmissionContext,
  AdmissionFactory,
  RedisAdmissionConfig,
} from './admissions/factory.js';
// --- config-driven admission drivers ----------------------------------------
export { admissions } from './admissions/factory.js';
export { currentStep } from './ambient-step.js';
export {
  BaseWorkflow,
  setWorkflowEngineResolver,
  type WorkflowDispatchOptions,
  type WorkflowEngineResolver,
  type WorkflowStartOptions,
} from './base-workflow.js';
export * from './codec-state-store.js';
// --- ace command building blocks --------------------------------------------
// The pieces `durable:work` / `durable:runs` / `durable:runs:retry` are built from, exported so an app can
// compose its own command or scheduler on top of them without re-implementing the loop.
export {
  attachLiveness,
  DEFAULT_STALE_MS,
  filterStale,
  type ListRunsOptions,
  listRuns,
  parseDurationMs,
  type RunLister,
  type RunLiveness,
  renderRunsTable,
  retryRun,
  runTick,
  runWorkerLoop,
  type StalePendingStep,
  staleHint,
  type TickOptions,
  type TickResult,
  type WorkerLogger,
  type WorkerLoopOptions,
} from './commands/index.js';
export * from './concurrency.js';
export type {
  ControlPlaneConfig,
  StandaloneConfig,
  TenantConfig,
  TenantCredentialsContract,
  TenantIdentityConfig,
  TenantTokenOption,
  TenantTokenSource,
  TenantVerifier,
  TenantVerifierContract,
  TenantVerifierOption,
  TenantVerifierRequest,
  VerifiedTenant,
} from './config_types.js';
export * from './control-flow-signal.js';
export {
  CONSOLE_CRYPTO_KEY,
  ConsoleChannelError,
  type ConsoleCipher,
  type ConsoleCipherSource,
  type ConsoleCommandAuthOptions,
  type ConsoleCryptoOptions,
  type ConsoleSecret,
  type ConsoleSideOptions,
  type ConsoleTokenSource,
  type ConsoleTokenVerifier,
  consoleCommandPublicKey,
  UNAUTHORIZED_CONSOLE,
  UNSIGNED_CHANNEL,
  type VerifiedConsole,
} from './control-plane-redis/console-auth.js';
export {
  CONSOLE_AUTH_DOCS,
  ConsoleAuthConfigError,
  consoleKeyId,
} from './control-plane-redis/console-resolve.js';
export {
  type AdonisRedisPubSub,
  type IoredisPubSub,
  type IoredisSubscriber,
  RedisControlPlane,
  type RedisControlPlaneOptions,
  type RedisPubSub,
} from './control-plane-redis/redis-control-plane.js';
export type {
  ControlPlaneContext,
  ControlPlaneFactory,
  RedisControlPlaneConfig,
} from './control-planes/factory.js';
// --- config-driven control-plane drivers ------------------------------------
export { controlPlanes } from './control-planes/factory.js';
export { DuplicateDurableCopyError, type DurableCopy } from './copy-guard.js';
export type { DurableConfig, DurableConsoleCommandsConfig } from './define_config.js';
// --- AdonisJS integration ---------------------------------------------------
export { defineConfig } from './define_config.js';
export * from './diagnostics-bridge.js';
export {
  type BarrelModuleLoader,
  type BarrelTree,
  DuplicateDiscoveryError,
  type RootedBarrel,
} from './discovery-roots.js';
export * from './dispatch-routing.js';
export * from './duration.js';
export * from './engine.js';
export * from './entities.js';
export * from './errors.js';
export * from './event-accumulators.js';
export * from './event-trigger-bridge.js';
export * from './events.js';
export { childIdsOf, parentRunIdOf } from './fan-join.js';
// --- store-less cluster: handshake & capability negotiation -----------------
export * from './handshake/announced.js';
export * from './handshake/descriptor.js';
export * from './handshake/directory.js';
export * from './handshake/negotiate.js';
export * from './handshake/routing.js';
export * from './interfaces.js';
export * from './lifecycle-events.js';
export type {
  MessageCipherSource,
  MessagesCryptoOptions,
  TransportMessagesOptions,
} from './messages/resolve.js';
export {
  isMessageRejected,
  type MessageCipher,
  type MessageKind as SealedMessageKind,
  MessageRejectedError,
  type MessageRejection,
  type MessageSealer,
  type MessageSecret,
} from './messages/sealer.js';
export * from './metrics.js';
export { asHeartbeat, withScheduleOrigin } from './observability-scope.js';
export * from './on-error.js';
export * from './pollers.js';
export * from './protection.js';
export * from './protocol.js';
export * from './queue.js';
export { isRemoteEvent } from './remote-event.js';
export * from './remote-workflow-executor.js';
export * from './run-detail-summary.js';
export * from './run-facets.js';
export { capabilityAllows } from './run-gateway/capabilities.js';
// --- store-less cluster: RunGateway (read/control surface) ------------------
export type { DurableTopology, RunGateway, StartRunOptions } from './run-gateway/interface.js';
export {
  ProxyRunGateway,
  type ProxyRunGatewayOptions,
  type ProxyTransport,
  RunGatewayError,
  type RunGatewayErrorCode,
} from './run-gateway/proxy-run-gateway.js';
export {
  type ResponderTransport,
  RunRequestResponder,
  type RunRequestResponderOptions,
  trustedCustomerTenant,
  UNSUPPORTED_RUN_REQUEST,
} from './run-gateway/run-request-responder.js';
export {
  type RunGatewayEngine,
  StoreRunGateway,
  type StoreRunGatewayOptions,
} from './run-gateway/store-run-gateway.js';
export {
  type ContractClassMaker,
  resolveTenantToken,
  resolveTenantVerifier,
  type SharedSecretPartition,
  type SharedSecretVerifierOptions,
  sharedSecretVerifier,
  signTenantToken,
} from './run-gateway/tenant-auth.js';
export { tenantScopedGateway } from './run-gateway/tenant-scoped-gateway.js';
export * from './run-pagination.js';
export { enableRunTraceScope, runTraceId, withRunTrace } from './run-trace.js';
export * from './run-value-facets.js';
export * from './run-waiting.js';
export * from './scheduler.js';
export * from './schedules.js';
export * from './search-attributes.js';
export * from './search-attributes-schema.js';
export * from './singleton-admission.js';
export { resolveSingletonLimit, resolveSingletonQueueDepth } from './singleton-gate.js';
export * from './standard-schema.js';
export * from './step-discovery.js';
export {
  DURABLE_STEP_CONFIG,
  DURABLE_STEP_NAME,
  type StepConfig,
  type StepRef,
  stepConfigOf,
  stepNameOf,
} from './step-name-symbol.js';
export * from './step-ref.js';
export type { LucidStoreConfig, StoreContext, StoreFactory } from './stores/factory.js';
// --- config-driven state-store drivers --------------------------------------
export { stores } from './stores/factory.js';
export { LucidStateStore, type LucidStateStoreOptions } from './stores/lucid.js';
export {
  type CorruptJsonColumn,
  onCorruptJsonColumn,
} from './stores/lucid-mappers.js';
export {
  type CreateDurableTablesOptions,
  createDurableRunListIndexes,
  createDurableTables,
  DURABLE_JSON_COLUMNS,
  DURABLE_RUN_LIST_INDEXES,
  DURABLE_SCHEMA_META_TABLE,
  DURABLE_SCHEMA_REVISION,
  DURABLE_TABLES,
  type DurableSchemaLogger,
  dropDurableRunListIndexes,
  dropDurableTables,
  ensureBootIndexes,
  RUN_RETENTION_INDEX,
  RUN_RETENTION_INDEX_COLUMNS,
} from './stores/lucid-schema.js';
export {
  createPgWakeBus,
  type PgWakeBusOptions,
  type WakeBusLogger,
  wakeBusLogHooks,
  wakeChannel,
} from './stores/lucid-wake-bus.js';
export { type DurableMigrationReport, migrateDurableTo2 } from './stores/migrate-2.js';
export type {
  DurableTenancyOption,
  EngineTenancy,
  RunTenant,
  RunTenantFilter,
} from './tenancy.js';
export { contextEngineTenancy, runTenantOf, runVisible } from './tenancy.js';
export * from './tenant-group.js';
export { InMemoryStateStore } from './testing/in-memory-state-store.js';
export { InMemoryTransport } from './testing/in-memory-transport.js';
export * from './tokens.js';
export {
  type AdaptiveConcurrencyOptions,
  type BullMQDeps,
  BullMQTransport,
  type BullMQTransportOptions,
  type BullMQWorkerOptions,
  type ConcurrencyOption,
  createBullMQDeps,
} from './transports/bullmq/index.js';
export { DbTransport, type DbTransportOptions } from './transports/db.js';
export {
  createDurableTransportTables,
  dropDurableTransportTables,
  TRANSPORT_TABLES,
  type TransportTablesOptions,
} from './transports/db-schema.js';
export {
  EventEmitterTransport,
  type EventEmitterTransportOptions,
} from './transports/event-emitter.js';
export type {
  BullMQTransportConfig,
  DbTransportConfig,
  EventEmitterTransportConfig,
  MemoryTransportConfig,
  QueueTransportConfig,
  RedisTransportConfig,
  TransportContext,
  TransportFactory,
} from './transports/factory.js';
// --- config-driven transport drivers ----------------------------------------
export { transports } from './transports/factory.js';
export { QueueTransport, type QueueTransportOptions } from './transports/queue.js';
export {
  createRedisBrokerDeps,
  drainingBullMQ,
  type RedisBrokerOptions,
} from './transports/redis/broker.js';
export { getCurrentWorkflowCtx, workflowAls } from './workflow-als.js';
export * from './workflow-discovery.js';
export * from './workflow-events.js';
export * from './workflow-ref.js';
export * from './workflow-turn.js';
