# @adonis-agora/durable-eslint-plugin

## 1.0.5

### Patch Changes

- [#770](https://github.com/DavideCarvalho/adonis-agora-durable/pull/770) [`19df579`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19df579c905fab53f83de1d42b45ba61c7d363bb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Update `@typescript-eslint/utils` to 8.79.

## 1.0.4

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.76.0 ([#695](https://github.com/DavideCarvalho/adonis-agora-durable/issues/695))

## 1.0.3

### Patch Changes

- [#712](https://github.com/DavideCarvalho/adonis-agora-durable/pull/712) [`3a6edcf`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3a6edcf9ca138758932eb22d2c6bb50e2aef7146) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - chore(deps): refresh dependency versions within patch/minor ranges.

## 1.0.2

### Patch Changes

- [#625](https://github.com/DavideCarvalho/adonis-agora-durable/pull/625) [`3e566cf`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3e566cf477823255c7069757691a47a0be1d48a5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Type `configs.recommended` as ESLint's `Linter.Config` instead of `Record<string, unknown>`, and type the default export as an ESLint `Plugin` too. Spreading the preset, passing it to `extends`, and registering the plugin by hand now typecheck in a typed flat config (`Linter.Config[]`, `defineConfig`). Runtime behaviour is unchanged.

## 1.0.1

### Patch Changes

- [#624](https://github.com/DavideCarvalho/adonis-agora-durable/pull/624) [`29d5fd4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/29d5fd48ee023afadb62db6f08770b96a45622ef) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Ship a TanStack Intent agent skill (`durable-linting`) with the plugin: flat-config setup, what each rule flags, and how the rules decide what counts as a workflow body.

## 1.0.0

### Major Changes

- [#487](https://github.com/DavideCarvalho/adonis-agora-durable/pull/487) [`d01974a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d01974ad24e271371a7288c642c29fe4ca71982e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - 1.0. The breaking changes, with before/after snippets, are in [Migrating to 1.0](https://davidecarvalho.github.io/agora/docs/durable/migrating-to-1-0).
  
  `@adonis-agora/durable`:
  
  - **`Wf.start` throws when the run does not complete.** Outside a workflow, a run that ends `failed`, `cancelled` or `dead` now throws the same `FatalError` `ctx.child` throws (`run "<runId>" failed: <reason>`, with the run error's `code` and `details`) instead of resolving with `undefined`. `Wf.start` also takes `timeoutMs` (new `WorkflowStartOptions` type), which bounds the wait.
  - **The Redis control plane channel includes the namespace.** `controlPlanes.redis` / `RedisControlPlane` broadcast on `<prefix>-<namespace>-control` when the engine has a namespace, matching the `bullmq` transport's names and the NestJS and Python workers. A namespace-less or `default` engine stays on `<prefix>-control`. Wire change: deploy every pod of a namespace together, and drop a `prefix: 'durable-<namespace>'` workaround. A message about a run (cancel, enqueue nudge, the run's lifecycle events) is published on the channel of that run's namespace, so a console with no namespace reaches a namespaced worker at once; messages with no run stay on the publisher's channel. A process that mounts the durable dashboard, or an engine with no namespace, observes every namespace (it also pattern-subscribes to `<prefix>-*-control`); any other namespaced engine observes only its own channel. `controlPlanes.redis({ observe: 'all' | 'own' })` overrides it, and `engine.observeAllNamespaces()` is what the dashboard provider calls. New `namespace` option (it picks the channel an instance listens on), an optional `ControlPlane.useNamespace` hook the engine calls, and an optional `target` argument to `ControlPlane.publishControl`.
  - **The dashboard update route is `POST <path>/api/runs/:id/updates/:name`** (was `update/:name`), matching the Aviary dashboard API. No alias.
  - **The transports' `group` option is removed** from `transports.queue`, `transports.db`, `transports.eventEmitter` and the `QueueTransport`, `DbTransport` and `EventEmitterTransport` constructors. It had no effect; use `partition` for separate worker pools.
  - **`RunSchedulesOptions.sleep` is removed.** It was no longer called.
  - **`@adonis-agora/filter` is now a range dependency** (`>=0.11.2 <2.0.0 || >=1.0.0-rc.0 <2.0.0`, was pinned to `0.11.2`), so an app that installs filter 1.x shares its copy with durable instead of getting a second one nested inside it.
  - **`ProxyRunGateway` no longer reads the pre-0.50 unknown-verb reply** (an `unknown run-request verb` message with no `code`), nor an empty `ok` reply, as "the control plane does not know this verb". It relies on the `unsupported-request` code every 0.50+ control plane sends, so upgrade a control plane older than 0.50 before its tenant pods.
  
  `@adonis-agora/durable-dashboard`: the console's `update` call targets `POST <path>/api/runs/:id/updates/:name`, which only a 1.0 server answers.
  
  `@adonis-agora/durable-eslint-plugin`: no breaking changes; released as 1.0 with the rest of the family.

### Patch Changes

- [`11aed5f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/11aed5f4e221e7d5667433d985b8c56fd473a457) Thanks [@github-actions[bot]](https://github.com/github-actions%5Bbot%5D)! - fix(deps): update typescript-eslint monorepo to v8.72.2 ([#518](https://github.com/DavideCarvalho/adonis-agora-durable/issues/518))

- [`75f7480`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/75f7480edf993e8cb4ae37c039aadb17aea7c852) Thanks [@github-actions[bot]](https://github.com/github-actions%5Bbot%5D)! - fix(deps): update typescript-eslint monorepo to v8.73.0 ([#580](https://github.com/DavideCarvalho/adonis-agora-durable/issues/580))

## 1.0.0-rc.2

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.73.0 ([#580](https://github.com/DavideCarvalho/adonis-agora-durable/issues/580))

## 1.0.0-rc.1

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.72.2 ([#518](https://github.com/DavideCarvalho/adonis-agora-durable/issues/518))

## 1.0.0-rc.0

### Major Changes

- [#487](https://github.com/DavideCarvalho/adonis-agora-durable/pull/487) [`d01974a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d01974ad24e271371a7288c642c29fe4ca71982e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - 1.0. The breaking changes, with before/after snippets, are in [Migrating to 1.0](https://davidecarvalho.github.io/agora/docs/durable/migrating-to-1-0).
  
  `@adonis-agora/durable`:
  
  - **`Wf.start` throws when the run does not complete.** Outside a workflow, a run that ends `failed`, `cancelled` or `dead` now throws the same `FatalError` `ctx.child` throws (`run "<runId>" failed: <reason>`, with the run error's `code` and `details`) instead of resolving with `undefined`. `Wf.start` also takes `timeoutMs` (new `WorkflowStartOptions` type), which bounds the wait.
  - **The Redis control plane channel includes the namespace.** `controlPlanes.redis` / `RedisControlPlane` broadcast on `<prefix>-<namespace>-control` when the engine has a namespace, matching the `bullmq` transport's names and the NestJS and Python workers. A namespace-less or `default` engine stays on `<prefix>-control`. Wire change: deploy every pod of a namespace together, and drop a `prefix: 'durable-<namespace>'` workaround. A message about a run (cancel, enqueue nudge, the run's lifecycle events) is published on the channel of that run's namespace, so a console with no namespace reaches a namespaced worker at once; messages with no run stay on the publisher's channel. A process that mounts the durable dashboard, or an engine with no namespace, observes every namespace (it also pattern-subscribes to `<prefix>-*-control`); any other namespaced engine observes only its own channel. `controlPlanes.redis({ observe: 'all' | 'own' })` overrides it, and `engine.observeAllNamespaces()` is what the dashboard provider calls. New `namespace` option (it picks the channel an instance listens on), an optional `ControlPlane.useNamespace` hook the engine calls, and an optional `target` argument to `ControlPlane.publishControl`.
  - **The dashboard update route is `POST <path>/api/runs/:id/updates/:name`** (was `update/:name`), matching the Aviary dashboard API. No alias.
  - **The transports' `group` option is removed** from `transports.queue`, `transports.db`, `transports.eventEmitter` and the `QueueTransport`, `DbTransport` and `EventEmitterTransport` constructors. It had no effect; use `partition` for separate worker pools.
  - **`RunSchedulesOptions.sleep` is removed.** It was no longer called.
  - **`@adonis-agora/filter` is now a range dependency** (`>=0.11.2 <2.0.0 || >=1.0.0-rc.0 <2.0.0`, was pinned to `0.11.2`), so an app that installs filter 1.x shares its copy with durable instead of getting a second one nested inside it.
  - **`ProxyRunGateway` no longer reads the pre-0.50 unknown-verb reply** (an `unknown run-request verb` message with no `code`), nor an empty `ok` reply, as "the control plane does not know this verb". It relies on the `unsupported-request` code every 0.50+ control plane sends, so upgrade a control plane older than 0.50 before its tenant pods.
  
  `@adonis-agora/durable-dashboard`: the console's `update` call targets `POST <path>/api/runs/:id/updates/:name`, which only a 1.0 server answers.
  
  `@adonis-agora/durable-eslint-plugin`: no breaking changes; released as 1.0 with the rest of the family.

## 0.4.1

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.72.1 ([#434](https://github.com/DavideCarvalho/adonis-agora-durable/issues/434))

## 0.4.0

### Minor Changes

- [#301](https://github.com/DavideCarvalho/adonis-agora-durable/pull/301) [`96f9921`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/96f99219266c411820e1f1130fd4878385c6719f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Drop Node 20, which reached end-of-life on 2026-04-30, and Node 22, which AdonisJS 7 does not support (it requires Node >=24): `engines.node` is now `>=24`. The supported Node lines are 24 and 26, and CI runs the test suite on each of them.

## 0.3.6

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.71.2 ([#292](https://github.com/DavideCarvalho/adonis-agora-durable/issues/292))

## 0.3.5

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.71.1 ([#269](https://github.com/DavideCarvalho/adonis-agora-durable/issues/269))

## 0.3.4

### Patch Changes

- fix(deps): update typescript-eslint monorepo to v8.71.0 ([#236](https://github.com/DavideCarvalho/adonis-agora-durable/issues/236))

## 0.3.3

### Patch Changes

- [`6627c3b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6627c3b3d989b3719df1fb2fabe0b8037f952fc7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Point the rule docs URL at a page that exists
  
  Every rule reported the docs link as `DavideCarvalho/adonis-durable/tree/main/...`. The repo
  slug redirects, but `main` is not this repo's branch, so the redirect lands on a 404 — the
  URL shown next to every lint error this plugin emits.
  
  Uses `tree/HEAD` rather than naming a branch, so a rename cannot break it the same way
  again. `.changeset/config.json` carried the same stale slug and is corrected with it.

## 0.3.2

### Patch Changes

- [`0260c94`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/0260c9452d1b3f8728c9cb13f8e49adf43096241) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Correct the checkpoint-boundary comments on `isInWorkflowBody`
  
  Its doc block and the inline note beside the `isCheckpointedCallback` call named the
  boundary as `ctx.step`/`ctx.task`. The boundary is `ctx.localStep`, `ctx.task` and
  `ctx.sideEffect`; `ctx.step` is the dispatched step and deliberately is not one, which the
  file already says a few lines above and which both rule suites assert. Comments only — no
  rule behaviour changes.

## 0.3.1

### Patch Changes

- [#138](https://github.com/DavideCarvalho/adonis-agora-durable/pull/138) [`4916be2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4916be2b7129d6bceba2e7d2fc9c302b00d2c283) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Routine dependency refresh.
  
  `@adonis-agora/durable`'s optional `vitest` peer now accepts `^5.0.0` too (`^3.0.0 || ^4.0.0 || ^5.0.0`). The testing kit is exercised against vitest 5 in CI and the range only widens, so nothing that resolved before stops resolving. The package's stale `zod` devDependency (`3.25.76`) is realigned with the `zod@4.5.4` it already declares — and pnpm already resolved — as a runtime dependency; no published dependency range changes.
  
  `@adonis-agora/durable-eslint-plugin` picks up `@typescript-eslint/utils@8.69.0`.

## 0.3.0

### Minor Changes

- [#115](https://github.com/DavideCarvalho/adonis-agora-durable/pull/115) [`19fcf54`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19fcf5447f5112e51a4c2c701503c691c9f23aff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Two new rules, both on in the `recommended` preset: `rethrow-control-flow-signals` reports a `try/catch` inside a workflow body that swallows the engine's control-flow signals (suspend / continue-as-new) — a catch over awaited code must guard with `if (isWorkflowControlFlowSignal(e)) throw e` (offered as an editor suggestion) or rethrow unconditionally; `no-io-in-workflow-body` flags un-checkpointed I/O in the orchestration body — global `fetch(...)` calls and raw `engine.*` calls — which re-executes on every replay. `no-nondeterminism` also got sharper: it now catches bare `randomUUID` imports from `node:crypto` (incl. `import { randomUUID as uuid }` aliases and namespace/default imports), `process.env` reads (deploy-varying branches break replay), plain `Date()` calls, and same-file `const d = Date; d.now()` aliases.

## 0.2.2

### Patch Changes

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Report the real package version in the plugin's `meta`.

  `meta.version` was frozen at `0.1.0` while the package shipped `0.2.x`. ESLint surfaces `meta.version` in `--print-config` and in bug-report output, so a stale literal misidentifies which build produced a report. The version now comes from an exported `VERSION` constant, guarded by a new `test/version.spec.ts` that compares it against `package.json` (mirroring the one in `@adonis-agora/durable`), and `scripts/sync-version-literals.mjs` keeps it in sync on release.

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Declare `engines.node` as a supported RANGE again, and stop Renovate from re-pinning it.

  All three packages shipped an exact runtime string (`"node": "v22.23.2"` / `"node": "v26.7.0"`) instead of a range. `engines.node` states which runtimes a package supports, so an exact value warns on every consumer install on any other Node and fails hard under `engine-strict`. The values were rewritten by Renovate's global `rangeStrategy: "pin"`, so `renovate.json` now disables updates for the `engines` dep type — otherwise the fix is undone on the next cycle.

## 0.2.1

### Patch Changes

- [`878a628`](https://github.com/DavideCarvalho/adonis-durable/commit/878a628b3bd83b9f2e69f57e23e0af4a8d402988) - Build: `pnpm build` can no longer exit 0 having emitted no JavaScript. `tsc` ran with `incremental: true` against a `.tsbuildinfo` that records what it already wrote to `dist/`, so removing `dist/` and leaving the buildinfo behind (a plain `rm -rf dist`, then a build) made the compiler conclude every output was current and emit nothing. The `copy:stubs` half is a plain `cp`, so it still ran: the result was a `dist/` holding `assets/` and `stubs/` and zero `.js` files, from a build that reported success. Turbo then wrote that empty directory into its cache as a successful `build` and replayed it — `>>> FULL TURBO` — on every later run, including from an otherwise clean tree, so one such build poisoned the cache for good.

  The build now removes `dist/` before compiling and compiles through a `tsconfig.build.json` with `incremental: false`, so it keeps no state that can disagree with `dist/`, and a new post-condition fails the build outright if `dist/` ends up without JavaScript or without the package entrypoint. That check runs inside the `build` script rather than in CI, which is what makes it cover `prepack` — the path a manual `pnpm publish` takes, and the one place turbo was never involved. `build` and `typecheck` also stop sharing a single buildinfo file, so the two turbo tasks can no longer race on it or restore each other's incremental state from cache.

  No published version is known to be affected. CI builds from a cold checkout, so the trigger (removing `dist/` from a tree that already had a buildinfo) does not arise there, and `@adonis-agora/durable`'s spec that imports the built `dist/src/index.js` hard-fails under CI when the build is missing — both release workflows run the suite before publishing. The exposure was a developer machine and any cache shared from one. There is nothing to re-install or re-publish because of this.

## 0.2.0

### Minor Changes

- [`86819e0`](https://github.com/DavideCarvalho/adonis-durable/commit/86819e08666a307046e8845a7d9b9ed3685d7c53) - BaseWorkflow is the sole authoring form; `services/main`; dashboard login; signal/child/subscriber fixes

  **BREAKING — the `@Workflow` decorator is removed.** Author workflows with a
  `BaseWorkflow` subclass plus `static workflow = { name, version }`:

  ```ts
  // before
  @Workflow({ name: "charge", version: "1" })
  class ChargeWorkflow {
    async run(ctx: WorkflowCtx, input: Input) {}
  }

  // after
  export default class ChargeWorkflow extends BaseWorkflow {
    static workflow = { name: "charge", version: "1" };
    async run(ctx: WorkflowCtx, input: Input) {}
  }
  ```

  `workflowMeta()` now reads only the `static workflow` config; normalization is
  unchanged (version defaults to `'1'`). One authoring form means one thing to
  document, one thing to discover, and no decorator/metadata runtime.

  **Features**

  - `BaseWorkflow` with context-aware static `start`/`dispatch`. Call
    `ChargeWorkflow.start(input)` and it does the right thing by context: outside a
    workflow it enqueues on the engine and blocks until the run reaches a terminal
    state; inside one it starts a linked child and suspends the parent. `.dispatch`
    is the fire-and-forget twin, returning `{ runId }` without waiting.
  - `@adonis-agora/durable/services/main` — an idiomatic singleton import, so app
    code reaches the engine the way it reaches any other Adonis service.
  - Control-flow signal marker plus `isWorkflowControlFlowSignal`, so a workflow
    can tell a control-flow signal apart from a domain one.
  - Buffered events are now reliable: an event delivered before its waiter exists is
    no longer lost.
  - Dashboard built-in login screen via `dashboardAuth`.

  **Fixes**

  - Closed a lost-wake race in the signal waiter, and added the
    `removeSignalWaiter` SPI so a waiter can be torn down deterministically.
  - A child that fails to _start_ now surfaces the failure to the parent instead of
    stranding it. The parent used to wait forever on a child that never existed:
    the start was fire-and-forget, so nothing ever notified the parent. The child
    start is now deferred and its rejection is reported to the parent as a failed
    child result.
  - The Redis control plane now heals a silently-dead subscriber connection. A
    subscriber whose socket died without an error event stopped delivering messages
    while still looking healthy, and every wake-up routed through it was lost. A
    ping watchdog now detects the dead connection and forces a reconnect.
  - `BaseWorkflow.start` waits for terminal (matching the linked-child path), the
    steps hook is configurable, and the dashboard token comparison is
    constant-time.

  **eslint-plugin** — `no-nondeterminism` identifies a workflow's `run` body by the
  new authoring form (a `BaseWorkflow` subclass, or any class with a
  `static workflow` config) instead of the removed `@Workflow` decorator. Without
  this the rule would silently stop guarding every workflow in a 0.8 codebase.
