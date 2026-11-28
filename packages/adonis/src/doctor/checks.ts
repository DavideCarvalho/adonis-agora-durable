import type { ApplicationService } from '@adonisjs/core/types';
import {
  DURABLE_TENANT_FIELDS,
  DURABLE_TENANT_RESOURCE,
  describeTenantSources,
  missingTenantFieldsMessage,
  resolveTenantIdentity,
  splitTenantError,
  type TenantIdentityFields,
} from '../authkit-tenant.js';
import {
  DUPLICATE_COPY_DOCS,
  DUPLICATE_COPY_FIX,
  type DurableCopyRegistry,
  durableCopies,
  durableCopyRegistry,
} from '../copy-guard.js';
import type { DurableConfig } from '../define_config.js';
import { type AgoraDoctorCheck, type AgoraDoctorResult, installedVersion } from './agora_doctor.js';
import { consoleCommandsDoctorChecks } from './console_commands.js';
import { messagesDoctorChecks } from './messages.js';

const DOCS = 'https://davidecarvalho.github.io/agora/docs/durable';

type AnyConfig = Record<string, unknown> & Partial<DurableConfig>;

function durableConfig(app: ApplicationService): AnyConfig | undefined {
  return app.config.get<AnyConfig | undefined>('durable', undefined);
}

function topologyOf(config: AnyConfig | undefined): string {
  return typeof config?.topology === 'string' ? config.topology : 'standalone';
}

/** `durable.config`: `config/durable.ts` resolves and uses no removed key. */
export function checkConfig(config: AnyConfig | undefined): AgoraDoctorResult {
  if (config === undefined) {
    return {
      status: 'warn',
      message: 'config/durable.ts is missing: the engine runs in memory with every default.',
      fix: 'Run `node ace configure @adonis-agora/durable` to create config/durable.ts.',
      docs: `${DOCS}/getting-started`,
    };
  }
  if ('role' in config) {
    return {
      status: 'error',
      message: `config/durable.ts sets \`role: ${JSON.stringify(config.role)}\`, which is not an option: the cluster shape is \`topology\`.`,
      fix: 'Rename `role` to `topology` in config/durable.ts.',
      docs: `${DOCS}/cluster/topology-and-config`,
    };
  }
  const topology = topologyOf(config);
  if (!['standalone', 'control-plane', 'tenant'].includes(topology)) {
    return {
      status: 'error',
      message: `\`topology: ${JSON.stringify(topology)}\` is not one of standalone, control-plane, tenant.`,
      fix: 'Set `topology` to standalone, control-plane or tenant in config/durable.ts.',
      docs: `${DOCS}/cluster/topology-and-config`,
    };
  }
  if (config.store !== undefined && config.stores?.[config.store] === undefined) {
    return {
      status: 'error',
      message: `\`store: '${config.store}'\` names no entry of \`stores\`.`,
      fix: `Add a '${config.store}' entry to \`stores\` in config/durable.ts, or change \`store\`.`,
      docs: `${DOCS}/stores`,
    };
  }
  if (config.transport !== undefined && config.transports?.[config.transport] === undefined) {
    return {
      status: 'error',
      message: `\`transport: '${config.transport}'\` names no entry of \`transports\`.`,
      fix: `Add a '${config.transport}' entry to \`transports\` in config/durable.ts, or change \`transport\`.`,
      docs: `${DOCS}/transports`,
    };
  }
  return { status: 'ok', message: `config/durable.ts is valid (topology ${topology}).` };
}

/**
 * `durable.transports`: which configured transports are built at boot (`transport` and
 * `transportPool`, the failover pool, in order) and which are built the first time a step pins one.
 */
export function checkTransports(config: AnyConfig | undefined): AgoraDoctorResult {
  if (topologyOf(config) === 'tenant') {
    return { status: 'skip', message: 'A tenant pod uses its one `transport`.' };
  }
  const configured = Object.keys(config?.transports ?? {});
  const pool = Array.isArray(config?.transportPool) ? (config.transportPool as unknown[]) : [];
  const missing = pool.filter((name) => typeof name !== 'string' || !configured.includes(name));
  if (missing.length > 0) {
    return {
      status: 'error',
      message: `\`transportPool\` lists ${missing.map((name) => `"${String(name)}"`).join(', ')}, not defined in \`transports\`: the engine fails to build.`,
      fix: 'Define each `transportPool` entry in `transports` in config/durable.ts, or remove it from `transportPool`.',
      docs: `${DOCS}/transports#transport-pools-and-failover`,
    };
  }
  const list = (names: string[]): string => names.map((name) => `"${name}"`).join(', ');
  const boot = [
    ...new Set([
      ...(typeof config?.transport === 'string' ? [config.transport] : []),
      ...(pool as string[]),
    ]),
  ];
  const onDemand = configured.filter((name) => !boot.includes(name));
  const atBoot =
    boot.length > 0 ? `Built at boot: ${list(boot)}.` : 'Built at boot: the in-memory transport.';
  return {
    status: 'ok',
    message:
      onDemand.length > 0
        ? `${atBoot} Built when a step first pins one (\`{ transport }\`), or at boot when a pending step names one: ${list(onDemand)}. A store that does not record a pinned step's transport (the Lucid and in-memory stores do) needs it in \`transportPool\` to consume its results after a restart.`
        : atBoot,
  };
}

/** `durable.verify-tenant`: a control plane that verifies the tenants calling it. */
export function checkVerifyTenant(
  config: AnyConfig | undefined,
  inProduction: boolean,
): AgoraDoctorResult {
  if (topologyOf(config) !== 'control-plane') {
    return { status: 'skip', message: 'Not a control plane.' };
  }
  if (config?.verifyTenant !== undefined) {
    return { status: 'ok', message: 'The control plane verifies tenant tokens.' };
  }
  return {
    status: inProduction ? 'error' : 'warn',
    message:
      "topology is 'control-plane' and verifyTenant is not set: any caller can act as a tenant.",
    fix: "Set `verifyTenant` in config/durable.ts (sharedSecretVerifier, or authkit-client's authkitTenantVerifier).",
    docs: `${DOCS}/cluster/authenticate-tenants`,
  };
}

/**
 * `durable.tenant-token`: a tenant pod knows its partition and presents a token, and says where
 * each comes from (`explicit`, or `authkit-client (auto)` when `@adonis-agora/authkit-client`'s
 * `tenantOf` supplies it).
 */
export async function checkTenantToken(
  config: AnyConfig | undefined,
  container?: Parameters<typeof resolveTenantIdentity>[1]['container'],
): Promise<AgoraDoctorResult> {
  if (topologyOf(config) !== 'tenant') return { status: 'skip', message: 'Not a tenant pod.' };
  const tenant = config?.tenant as TenantIdentityFields | undefined;
  const resolved = await resolveTenantIdentity(tenant, {
    container,
    resource: DURABLE_TENANT_RESOURCE,
    fields: DURABLE_TENANT_FIELDS,
  });
  const where = describeTenantSources(resolved.sources, DURABLE_TENANT_FIELDS);
  if (resolved.missing.length > 0) {
    const message = missingTenantFieldsMessage({
      lib: 'durable',
      configFile: 'config/durable.ts',
      resource: DURABLE_TENANT_RESOURCE,
      missing: resolved.missing,
      explicitForm: 'tenant: { partition, token }',
      authkitError: resolved.authkitError,
      autoDisabled: tenant?.auto === false,
    });
    return {
      status: 'error',
      message: resolved.missing.includes('partition')
        ? `${where}.`
        : `${where}: the control plane cannot tell who this pod is.`,
      ...(splitTenantError(message).fix !== undefined
        ? { fix: splitTenantError(message).fix }
        : {}),
      docs: `${DOCS}/cluster/authenticate-tenants`,
    };
  }
  return { status: 'ok', message: `${where}.` };
}

/** `durable.cron-parser`: cron schedules need cron-parser 5. */
export async function checkCronParser(
  config: AnyConfig | undefined,
  appRoot: string,
): Promise<AgoraDoctorResult> {
  const schedules = Array.isArray(config?.schedules) ? config.schedules : [];
  const usesCron = schedules.some((s) => typeof (s as { cron?: unknown }).cron === 'string');
  if (!usesCron && config?.persistedSchedules !== true) {
    return { status: 'skip', message: 'No cron schedules.' };
  }
  const version = await installedVersion('cron-parser', appRoot);
  if (version === null) {
    return {
      status: usesCron ? 'error' : 'warn',
      message: 'Cron schedules need the cron-parser package, which is not installed.',
      fix: 'Install it: npm install cron-parser',
      docs: `${DOCS}/authoring/scheduling`,
    };
  }
  const major = Number(version.split('.')[0]);
  if (major !== 5) {
    return {
      status: 'error',
      message: `cron-parser ${version} is installed; durable reads cron-parser 5.`,
      fix: 'Install cron-parser 5: npm install cron-parser@5',
      docs: `${DOCS}/authoring/scheduling`,
    };
  }
  return { status: 'ok', message: `cron-parser ${version}.` };
}

/** `durable.store-tables` (deep): with `autoSchema: false`, the run tables exist. */
export async function checkStoreTables(app: ApplicationService): Promise<AgoraDoctorResult> {
  const config = durableConfig(app);
  if (topologyOf(config) === 'tenant' || config?.store === undefined) {
    return { status: 'skip', message: 'No SQL store in this process.' };
  }
  if (config.autoSchema !== false) {
    return { status: 'skip', message: 'autoSchema creates the tables at boot.' };
  }
  const { WorkflowEngine } = await import('../engine.js');
  try {
    const engine = await app.container.make(WorkflowEngine);
    await engine.listRuns({ page: 1, size: 1 });
    return { status: 'ok', message: 'The durable tables answer.' };
  } catch (error) {
    return {
      status: 'error',
      message: `Reading durable_workflow_runs failed: ${error instanceof Error ? error.message.split('\n')[0] : String(error)}`,
      fix: 'Create the tables with a migration that calls createDurableTables(db, connection), then run it.',
      docs: `${DOCS}/stores/lucid`,
    };
  }
}

/** The store surface the schema check reads (the Lucid store has it). */
interface SchemaInspectable {
  schemaName: string | undefined;
  inspectSchema(optionalTables?: string[]): Promise<{
    schema: string | undefined;
    schemaExists: boolean;
    missingTables: string[];
    optionalPresent: string[];
    writeError: string | undefined;
  }>;
}

/**
 * `durable.schema` (deep): with a `schema` on the SQL store (its own or the top-level one), the
 * schema exists, the durable tables are in it, and the connection can write there. Skipped (and so
 * silent) without one.
 */
export async function checkSchema(app: ApplicationService): Promise<AgoraDoctorResult> {
  const config = durableConfig(app);
  const factory = config?.store !== undefined ? config.stores?.[config.store] : undefined;
  if (topologyOf(config) === 'tenant' || factory === undefined) {
    return { status: 'skip', message: 'No SQL store in this process.' };
  }
  let store: Partial<SchemaInspectable>;
  try {
    store = (await factory({
      app,
      ...(config?.schema !== undefined ? { schema: config.schema } : {}),
    })) as Partial<SchemaInspectable>;
  } catch (error) {
    if (config?.schema === undefined) return { status: 'skip', message: 'No `schema` is set.' };
    return {
      status: 'error',
      message: `The store could not be built with schema "${config.schema}": ${error instanceof Error ? error.message : String(error)}`,
      fix: 'Use a valid schema name on a Postgres or MySQL connection.',
      docs: `${DOCS}/stores/lucid#database-schema`,
    };
  }
  if (typeof store.inspectSchema !== 'function' || store.schemaName === undefined) {
    return { status: 'skip', message: 'No `schema` is set.' };
  }
  // The db transport and worker-key tables are created by the transport on first use, so they may
  // not be there yet; when some are, they must be complete. Looked up in the store's schema on its
  // connection (a transport given a schema of its own is not inspected).
  const { TRANSPORT_TABLES, WORKER_KEYS_TABLE } = await import('../transports/db-schema.js');
  const transportTables = [...Object.values(TRANSPORT_TABLES), WORKER_KEYS_TABLE];
  const { schema, schemaExists, missingTables, optionalPresent, writeError } =
    await store.inspectSchema(transportTables);
  if (!schemaExists) {
    return {
      status: 'error',
      message: `The schema "${schema}" does not exist.`,
      fix: `Boot once with autoSchema on (it creates the schema), or run CREATE SCHEMA "${schema}" (CREATE DATABASE on MySQL) and the durable migrations.`,
      docs: `${DOCS}/stores/lucid#database-schema`,
    };
  }
  if (missingTables.length > 0) {
    return {
      status: 'error',
      message: `The schema "${schema}" lacks ${missingTables.join(', ')}.`,
      fix: `Boot once with autoSchema on, or run the durable migrations with the same \`schema\`.`,
      docs: `${DOCS}/stores/lucid#database-schema`,
    };
  }
  if (writeError !== undefined) {
    return {
      status: 'error',
      message: `The connection cannot write to the schema "${schema}": ${writeError.split('\n')[0]}`,
      fix: `Grant the connection's role USAGE on the schema and INSERT/UPDATE/DELETE on its tables.`,
      docs: `${DOCS}/stores/lucid#database-schema`,
    };
  }
  // Only the worker-key table: what the queue transport creates on its own.
  const workerKeysOnly = optionalPresent.length === 1 && optionalPresent[0] === WORKER_KEYS_TABLE;
  if (
    optionalPresent.length > 0 &&
    !workerKeysOnly &&
    optionalPresent.length < transportTables.length
  ) {
    const missing = transportTables.filter((t) => !optionalPresent.includes(t));
    return {
      status: 'error',
      message: `The schema "${schema}" has some db transport tables but lacks ${missing.join(', ')}.`,
      fix: 'Boot the db transport once with autoCreate on, or run the durable transport migrations (they read `schema` from config/durable.ts).',
      docs: `${DOCS}/transports/db#the-tables`,
    };
  }
  const transport =
    optionalPresent.length === 0
      ? 'the db transport tables are not created yet (the transport creates them on first use)'
      : workerKeysOnly
        ? 'so is the worker-key table'
        : 'so are the db transport tables';
  return {
    status: 'ok',
    message: `The durable tables are in the schema "${schema}" and writable; ${transport}.`,
  };
}

/** `durable.console-gate`: the console has an `authorize`. */
export function checkConsoleGate(
  dashboard: Record<string, unknown> | undefined,
  inProduction: boolean,
): AgoraDoctorResult {
  if (dashboard === undefined) {
    return { status: 'skip', message: 'The durable console is not configured.' };
  }
  if (dashboard.enabled === false) return { status: 'skip', message: 'The console is disabled.' };
  if (dashboard.authorize !== undefined) {
    return { status: 'ok', message: 'The console has an authorize.' };
  }
  return {
    status: inProduction ? 'error' : 'warn',
    message: inProduction
      ? 'The console has no authorize: it denies every request in production.'
      : 'The console has no authorize: it is open here and denies every request in production.',
    fix: 'Set `authorize` in config/durable_dashboard.ts.',
    docs: `${DOCS}/observability/dashboard`,
  };
}

/** `durable.single-copy`: one install of `@adonis-agora/durable` is loaded in this process. */
export function checkSingleCopy(
  registry: DurableCopyRegistry = durableCopyRegistry(),
): AgoraDoctorResult {
  const copies = durableCopies(registry);
  if (copies.length <= 1) {
    const only = copies[0];
    return {
      status: 'ok',
      message: only ? `One copy loaded (${only.version}).` : 'One copy loaded.',
    };
  }
  return {
    status: 'error',
    message: `${copies.length} copies of @adonis-agora/durable are loaded: ${copies.map((c) => `${c.version} at ${c.root}`).join('; ')}.`,
    fix: DUPLICATE_COPY_FIX,
    docs: DUPLICATE_COPY_DOCS,
  };
}

/** The lost-step recovery an engine runs (see `WorkflowEngine.lostStepRecovery`). */
export interface LostStepRecoverySetting {
  mode: 'evidence' | 'lease' | 'off';
  windowMs?: number | undefined;
  max: number;
}

function minutes(ms: number): string {
  return ms % 60_000 === 0 ? `${ms / 60_000} min` : `${Math.round(ms / 1000)} s`;
}

/** One line for the `durable:work` boot banner and the doctor. */
export function describeLostStepRecovery(setting: LostStepRecoverySetting): string {
  if (setting.mode === 'off') return 'lost-step recovery off';
  const window = minutes(setting.windowMs ?? 0);
  return setting.mode === 'lease'
    ? `lost-step recovery: remoteRedispatchMs lease, ${window} of silence alone, max ${setting.max} re-dispatches`
    : `lost-step recovery: after ${window} of silence, with evidence (live workers beat + broker lost the job), max ${setting.max} re-dispatches`;
}

/**
 * The lost-step recovery `config/durable.ts` asks for, without an engine: `lostStepRecoveryMs`
 * (default 10 min, `0` off), replaced by `remoteRedispatchMs` when that is set.
 */
export function lostStepRecoveryOf(config: AnyConfig | undefined): LostStepRecoverySetting {
  const max = Math.max(1, Number(config?.remoteRedispatchMax ?? 10) || 10);
  const lease = Number(config?.remoteRedispatchMs ?? 0);
  if (Number.isFinite(lease) && lease > 0) return { mode: 'lease', windowMs: lease, max };
  const raw = config?.lostStepRecoveryMs;
  const window = raw === undefined || !Number.isFinite(raw) || raw < 0 ? 600_000 : Number(raw);
  return window > 0 ? { mode: 'evidence', windowMs: window, max } : { mode: 'off', max };
}

/**
 * `durable.lost-step-recovery`: how a remote step whose job was lost (a crashed worker, a Redis
 * eviction) gets back on its feet. Informational, except a warning when it is off with nothing else
 * in its place.
 */
export function checkLostStepRecovery(config: AnyConfig | undefined): AgoraDoctorResult {
  const setting = lostStepRecoveryOf(config);
  const docs = `${DOCS}/reliability/failure-modes`;
  if (setting.mode === 'off') {
    return {
      status: 'warn',
      message:
        'Lost-step recovery is off (`lostStepRecoveryMs: 0`, no `remoteRedispatchMs`): a remote step whose job is lost stays pending until someone re-drives it, and an `overlap: "skip"` schedule stops firing meanwhile.',
      fix: 'Remove `lostStepRecoveryMs: 0` from config/durable.ts (the default recovers with evidence after 10 min), or watch `durable:runs --stale`.',
      docs,
    };
  }
  return {
    status: 'ok',
    message: `${describeLostStepRecovery(setting)}.${
      setting.mode === 'evidence'
        ? ' The `bullmq` and `db` transports can show a job is gone; with the `queue` transport, or a Python worker live on a group, a silent step is only reported stale (`durable:runs --stale`).'
        : ''
    }`,
    docs,
  };
}

/** The checks `@adonis-agora/durable`'s provider registers. */
export const durableDoctorChecks: AgoraDoctorCheck[] = [
  {
    id: 'durable.config',
    lib: 'durable',
    title: 'Config is valid',
    run: (app) => checkConfig(durableConfig(app)),
  },
  {
    id: 'durable.transports',
    lib: 'durable',
    title: 'Transports built at boot and on demand',
    run: (app) => checkTransports(durableConfig(app)),
  },
  {
    id: 'durable.lost-step-recovery',
    lib: 'durable',
    title: 'Lost-step recovery',
    run: (app) => checkLostStepRecovery(durableConfig(app)),
  },
  {
    id: 'durable.single-copy',
    lib: 'durable',
    title: 'One copy of the package',
    run: () => checkSingleCopy(),
  },
  {
    id: 'durable.verify-tenant',
    lib: 'durable',
    title: 'Control plane verifies tenants',
    run: (app) => checkVerifyTenant(durableConfig(app), app.inProduction),
  },
  {
    id: 'durable.tenant-token',
    lib: 'durable',
    title: 'Tenant pod presents a token',
    run: (app) => checkTenantToken(durableConfig(app), app.container as never),
  },
  {
    id: 'durable.cron-parser',
    lib: 'durable',
    title: 'cron-parser for cron schedules',
    run: (app) => checkCronParser(durableConfig(app), app.makePath()),
  },
  {
    id: 'durable.store-tables',
    lib: 'durable',
    title: 'Durable tables exist',
    cost: 'deep',
    run: (app) => checkStoreTables(app),
  },
  {
    id: 'durable.schema',
    lib: 'durable',
    title: 'Durable tables in their schema',
    cost: 'deep',
    run: (app) => checkSchema(app),
  },
  ...consoleCommandsDoctorChecks,
  ...messagesDoctorChecks,
];

/** The check the durable console's provider registers. */
export const durableConsoleDoctorChecks: AgoraDoctorCheck[] = [
  {
    id: 'durable.console-gate',
    lib: 'durable',
    title: 'Console access in production',
    run: (app) =>
      checkConsoleGate(
        app.config.get<Record<string, unknown> | undefined>('durable_dashboard', undefined) ?? {},
        app.inProduction,
      ),
  },
];
