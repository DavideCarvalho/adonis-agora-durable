# @adonis-agora/durable-dashboard

## 1.1.2

### Patch Changes

- [#712](https://github.com/DavideCarvalho/adonis-agora-durable/pull/712) [`3a6edcf`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3a6edcf9ca138758932eb22d2c6bb50e2aef7146) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - chore(deps): refresh dependency versions within patch/minor ranges.

## 1.1.1

### Patch Changes

- [#642](https://github.com/DavideCarvalho/adonis-agora-durable/pull/642) [`6d44619`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6d44619779291cfd5a0e127feab2d34be7c81177) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console protection badges: the messages badge also reads in amber when a sealing transport still accepts plain messages (`acceptPlain`), the tone comes from the modes instead of the label, `encryptedAtRest.step` no longer lists heartbeat progress (the console never shows it), the OpenAPI contract documents `encryptedAtRest` and `redactedFields`, and the transport pool's `members` returns a copy.

## 1.1.0

### Minor Changes

- [#638](https://github.com/DavideCarvalho/adonis-agora-durable/pull/638) [`caaaaed`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/caaaaedfe9d53c99811549662feb1d65eb96b25e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console shows how the app it serves protects run data.
  
  **Header badges.** `Messages: sealed (tenant key)` / `sealed (app key)` / `sealed (crypto)` / `signed only (secret)` / `plain`, read from the sealer each broker transport (pool members included) and the control plane actually run with; several transports name the weakest mode, each one in the tooltip. `Store: encrypted (input/output)` / `encrypted (extended)` / `plain`, from a `CodecStateStore` and its `coverage`. `Redacted` while a `redact` hook is configured. Each tooltip explains the mode and links to its docs; plain broker messages read in amber.
  
  **Run detail.** A lock on each field the store encrypts at rest ("Encrypted at rest; the console shows it decrypted"), and "hidden by redact" on each field a `redact` hook changed or removed. `GET /api/runs/:id` adds `encryptedAtRest: { run, step }`, and `redactedFields` (names only) on the run and on each step a hook changed.
  
  **API.** `GET /api/topology` adds `protection: { messages: [{ transport, mode, acceptPlain }], store?: { codec, coverage }, redact: { run, checkpoint } }`: names and modes only, never a key, key id, secret, token or ciphertext. The federated console asks each app for its own (a new read-only `protection` console command); an app on an older version sends none and shows no badge. New: `engine.protection()`, `CodecStateStore#coverage`, `RedisControlPlane#messageSealer`, and the `AT_REST_COVERAGE` marker for a codec decorator of your own.

## 1.0.0

### Major Changes

- [#499](https://github.com/DavideCarvalho/adonis-agora-durable/pull/499) [`32e2dc7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/32e2dc7e21cf7f3da92ae4b0df968a898c0788eb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's access works like every other `@adonis-agora` console.
  
  **`authorize` takes the shared contract** (`ConsoleAuthorize`): an inline function, an authorizer class (built by the container, so `@inject()` works) or a lazy import of one. It may return `{ redirectTo: '/login' }`: a page navigation is redirected there (`302`), an API call gets `401 { error: 'unauthenticated', redirectTo }`.
  
  ```ts
  authorize: (ctx) => ctx.auth.user?.isAdmin === true,
  authorize: ConsoleAccess,
  authorize: () => import('#policies/console_access'),
  ```
  
  **Without `authorize`, the console is open outside production and answers `403` to every request in production.** One warning is logged at boot: ``[@adonis-agora/durable] console has no `authorize` configured: it is open outside production and denies every request in production. Set `authorize` in config/durable_dashboard.ts.``
  
  **Token access is replaced by `authorizeByToken`.** `DURABLE_DASHBOARD_TOKEN`, the `x-durable-token` header, the `?token=` query param and `defaultAuthorize` are removed. For scripts:
  
  ```ts
  import { authorizeByToken, defineConfig } from '@adonis-agora/durable/dashboard'
  
  export default defineConfig({
    authorize: authorizeByToken({ token: env.get('CONSOLE_TOKEN') }),
  })
  ```
  
  It reads only `Authorization: Bearer <token>` and throws at config time when the token is empty.
  
  **`dashboardAuth` and `allowUnauthenticated` are removed**, with the login page, `POST <path>/session`, `<path>/login`, `<path>/logout`, the session roles and their exports (`resolveDashboardAuth`, `performLogin`, `performSession`, `readSession`, `signSessionCookie`, `verifySessionCookie`, `SESSION_COOKIE_NAME`, `renderLoginPage`). Gate operators with your app's own sign-in in `authorize`. The console no longer shows a logout menu.
  
  Denials are uniform: `403 { error: 'forbidden' }`, `401 { error: 'unauthenticated' }` (was `unauthorized`), and the access-denied page for page navigations. A throwing `authorize` is a `403`. The audit actor is `ctx.auth.user`'s `email`, `name` or `id`, `bearer` for a token caller, else `anonymous`.
  
  `resolveConfig(config, { inProduction })` returns the resolved gate; `ConsoleAuthorize`, `ConsoleAuthorizer`, `ConsoleAuthorizerClass`, `ConsoleAuthorizeResult` and `authorizeByToken` are exported from `@adonis-agora/durable/dashboard`.
  
  See the 1.0 migration guide for before/after examples.

- [#519](https://github.com/DavideCarvalho/adonis-agora-durable/pull/519) [`b0675e5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b0675e5ed48a9e2e61b7c3e404539829363ec8b4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's list routes speak the `@adonis-agora/filter` wire format. `GET /api/runs`, `GET /api/runs/:id/fans/:group` and `GET /api/schedules` take filters in `filter[...]` (a filter field sent bare is a `400`, as are unknown fields and operators), `sort` checked against an allow-list (`-createdAt` only on runs, `seq` only on fan members; `key`, `workflow`, `nextFireAt`, `lastFireAt` on schedules), and `page` / `size`, and answer `{ data, meta: { total, perPage, currentPage, lastPage, firstPage } }`. `GET /api/runs` keeps `statuses` next to them and now reports the total (`countRuns`, or a full listing on a port without one). Fan members page by `page` / `size` instead of `offset` / `limit` and filter with `filter[status]=failed` instead of `failed=true`. Schedules gain `filter[workflow]`, `filter[namespace]`, `filter[paused]`. The scope of `POST /api/bulk/:action` and `GET /api/runs/values` is `filter[...]` too (values keeps `groupByCount[limit]` / `[offset]`). `GET /api/workers` answers `{ data }` instead of the bare array, `GET /api/health` `{ data }` instead of `{ groups }`. The console uses `@adonis-agora/filter-client` 1.0 rc. The dev tools `durable_list_fan_members` and `durable_list_schedules` page with `page` / `limit`. Requires `@adonis-agora/filter` 1.0.0-rc.5 or newer. The OpenAPI document declares the new parameters and envelopes.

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

### Minor Changes

- [#486](https://github.com/DavideCarvalho/adonis-agora-durable/pull/486) [`ab26861`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ab26861edb93aefad8aa949f32913b6d3681c519) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel now persists a new run status, `cancelling`.
  
  `engine.cancel(runId, { compensate: true })` marks the run `cancelling` before it returns, and returns that status. The run keeps it while the saga's compensations run, then becomes `cancelled`. While it is `cancelling`:
  
  - A repeat `cancel()`, with or without `compensate`, returns `cancelling` and leaves the undo alone. Before, a second cancel without `compensate` marked the run `cancelled` and skipped the compensations still running.
  - Crash recovery re-drives it on any instance, so an undo whose pod died is finished elsewhere.
  - It keeps its singleton and concurrency slot, `waitForRun` keeps waiting, `engine.requeue()` returns it unchanged, and an `overlap: 'skip'` schedule doesn't fire over it.
  - The dashboard and the API show it as its own status, with a filter chip.
  
  A failed write of the cancel request now fails `cancel()` instead of being ignored, and leaves the run as it was.
  
  **Breaking:** `RunStatus` has a new member, `cancelling`. Exhaustive `switch`es over `RunStatus` need a case for it. A custom `StateStore` must return `cancelling` runs from `listIncompleteRuns` and `listOrphanedRuns` (the new `RECOVERABLE_RUN_STATUSES` lists them, and the state-store conformance suite checks it), or recovery won't finish a crashed compensating cancel.

- [#520](https://github.com/DavideCarvalho/adonis-agora-durable/pull/520) [`094fc6f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/094fc6fabe9f4bca4f6d3cf410b0acf20e3c2275) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console shell: the durable console is rebuilt on the Agora console kit, the shell every `@adonis-agora` console now shares.
  
  - Left sidebar with the brand (the console switcher), nav grouped as MONITOR (Runs, Workers) and OPERATIONS (Schedules, hidden on a tenant deployment), and a footer with the signed-in user, a theme toggle and sign-out. Below 768px the sidebar becomes a drawer.
  - Topbar with the page title, the organization picker, the run-id quick open and ⌘K search across consoles.
  - Workers is now its own page (pods, partitions, starved queues, protocol compatibility, blocked runs) instead of a header popover. The status chips are the Runs page toolbar.
  - Light mode. The theme is remembered per console in localStorage.
  - Fonts are bundled (Space Grotesk, JetBrains Mono); the page no longer loads Google Fonts.
  - Every page and region has its own error boundary with a retry button, shaped skeletons and empty states.
  
  Server: the page's data block gains `search`, `viewer` and `signOut`. The new `viewer(ctx)` config option sets the user row; without it the console reads `ctx.auth.user` when the request is already authenticated. The new `signOut` option takes a POST action path, `{ href }` or `false`; without it the console uses the sign-out an account console announces on the `agora.consoles` registry (`account.signOut`). A POST sign-out carries the request's CSRF token.

- [`290b25e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/290b25e14f5af0de05ae352c40dac17e71344eb7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console follows the viewer's capabilities: actions the viewer may not run are disabled with the reason, using the shared console capability rules (write implies read; a `*` counts only as the last segment of a capability). Ships with the federated-console authentication changes.

- [#555](https://github.com/DavideCarvalho/adonis-agora-durable/pull/555) [`9c8ad7d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9c8ad7dfbc229de85f429cb4908f6e3d24660f71) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Workers page understands grouped BullMQ task queues: a partition whose handlers share one queue shows a "shared queue" badge and counts that queue's depth once, exact even when the per-handler split was sampled, and a starved handler's sampled depth reads `≥N`.

- [#505](https://github.com/DavideCarvalho/adonis-agora-durable/pull/505) [`4f26653`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4f26653ca10b7dde113a898a8c9d19f7ecdf3e44) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console joins the Agora console switcher. It registers itself in the app's `'agora.consoles'` registry (created by whichever console boots first), and its brand becomes a menu to the other Agora consoles the viewer may open, each checked with that console's own `authorize` (300 ms each, in parallel; `ctx.agoraProbe` is `true` while they run). Ctrl/Cmd-K searches every console the viewer may open; durable answers run ids and workflow names. New routes: `GET <path>/api/consoles` and `GET <path>/api/consoles/search?q=`, behind the console's `authorize`. `registerAgoraConsole` is exported from `@adonis-agora/durable/dashboard` for consoles an app mounts itself. Nothing changes for an app with a single console.

- [#507](https://github.com/DavideCarvalho/adonis-agora-durable/pull/507) [`a35cc88`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a35cc8801ee07cba60b4f0d414b549cbaa2623d9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Organizations (tenancy). With tenancy on in `@adonis-agora/context` (or `tenancy` in `config/durable.ts`), every run carries the active tenant (`tenantId`, `tenantKind`; `StartOptions.tenantId` to choose, `null` for none). Child runs, `continueAsNew`, retries, dead-letter runs and persisted schedules keep it, and a run resumed by a timer, a signal or recovery runs with its tenant active again. App-facing reads and control calls (`getRun`, `listRuns`, `cancel`, `signal`, `requeue`, `engine.schedules`, …) only reach the active tenant's runs (another tenant's run reads as missing). New `RunQuery.tenantId` / `tenantIds`, a `tenant` value axis, nullable `tenant_id` / `tenant_kind` columns on runs and schedules (added at boot, schema revision 6), optional `tenantId` / `tenantKind` on the start-run wire message (kept only when the pod's token grants `tenancy:*` or `tenancy:<id>`). Nothing changes until tenancy is turned on.
  
  The console shows the viewer's own organization; `authorize` may return `{ allowed: true, tenants: [...] | '*' }` to grant more, with an Organization picker (`?tenant=`, switches audited) and the organization on each row. The worker-pool filter is now labelled "Namespace".

- [#561](https://github.com/DavideCarvalho/adonis-agora-durable/pull/561) [`9d328ff`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9d328ff5444be6f53449798856dfd87abf2700f7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: one app's durable console can show the runs of other apps that keep their own store and engine. List them under `apps` in `config/durable_dashboard.ts` (each with that app's `store` and `controlPlane`); the console gets an app selector (`?app=<key>` in the URL), reads the picked app's runs from its store, and sends every action on them (cancel, retry, signal, resume, fix-and-replay, schedule pause/trigger, worker health) to that app's engine over its control plane, where exactly one instance runs it. The owning app opts in with `consoleCommands: true` in its `config/durable.ts`. `controlPlanes.redis` carries the new console commands; an `authorize` that grants `apps` as a list also hides the federated apps it does not name.

- [#560](https://github.com/DavideCarvalho/adonis-agora-durable/pull/560) [`b971790`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b971790241f443da1aa8b212addd5101c006a2ac) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The runs board pages by cursor, so loading more no longer re-reads the runs above or counts the table on every page.
  
  - `GET /runs` accepts `first`/`after` and answers `{ data, meta: { nextCursor, prevCursor, hasNext, hasPrev }, statuses }`. It seeks past the last run's `(createdAt, id)` with no `countRuns`. `page`/`size` keep the offset envelope and its `total`.
  - `RunQuery.after: { createdAt, id }` (new type `RunListPosition`) pages by position: strictly past it in `(createdAt DESC, id DESC)` order, `page` ignored. Both built-in stores implement it. `listRuns` now breaks ties on `createdAt` by `id`, so runs created in the same millisecond keep one order across pages. A store that ignores `after` ends the board's listing instead of repeating runs.
  - The board's infinite scroll follows `nextCursor`. Its header shows the loaded count (`120+ runs`) instead of a total.
  - New migration `add_durable_run_list_indexes` (published by `configure`), plus `createDurableRunListIndexes` / `dropDurableRunListIndexes`. It adds `(status, created_at, id)` on the runs table for the status chips, built `CONCURRENTLY` on Postgres. Opt-in: run it once on existing installs (see the Lucid store docs).

- [#581](https://github.com/DavideCarvalho/adonis-agora-durable/pull/581) [`c8fcbde`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8fcbdea1cd3384707f6e0d624e1c06422276dc0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the run detail header shows when the run was **Created** and last **Updated** (short date, full local time on hover), and each runs-list row's "updated … ago" stamp carries both full timestamps in its title.

- [#557](https://github.com/DavideCarvalho/adonis-agora-durable/pull/557) [`9b21406`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9b214063bc1f597cf397d9ba0c4ce04fe8ed910a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Runs board's filters now live in the URL, so a filtered view can be shared, bookmarked and reloaded, and back/forward step through it: status, workflow, tag, namespace, attribute predicates and origin sit in the hash's query (`#?status=failed&tag=vip`, `#/run/<id>?status=failed`). A value at its default is left out, so existing `#/run/<id>` links open as before, and the filters still survive a trip to Workers and back.

### Patch Changes

- [#567](https://github.com/DavideCarvalho/adonis-agora-durable/pull/567) [`bb3ffa5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/bb3ffa553100dd6a351bc7717e1e7d528f45994b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: the App selector says which apps are federated, and who runs actions on them. `GET /apps` now gives each `apps[]` entry `mode: 'federated'` and `actions` (`'app'`: actions are sent to that app, which runs them; `'none'`: a built control plane that cannot carry console commands, so the console only browses that app). The selector tags federated apps (and the trigger, when one is picked), every page shows a notice while a federated app is picked, and with `actions: 'none'` the run, wait, bulk and schedule actions are disabled with the reason. Older servers omit both fields and the console behaves as before.

- [#532](https://github.com/DavideCarvalho/adonis-agora-durable/pull/532) [`f0bd40e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0bd40e7fd272e2f9fd576f3ddd285cf6144d855) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console sidebar matches the old authkit admin console exactly (Agora console kit): nav rows are 32px with no gap between them, section labels and the brand/switcher header use authkit's spacing, the footer role shows as sent (no forced uppercase), and the theme toggle sits left-aligned with a 13px icon next to a 26px sign-out button.

- [#526](https://github.com/DavideCarvalho/adonis-agora-durable/pull/526) [`8b9f48a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8b9f48aaec0faf03c646fb07c14ca2601dcacc6b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Server: the `agora.consoles` registry accepts the `flags` and `cms` icon keys, so those consoles show their own tile instead of `generic`. Console: the console switcher shows the CMS console with its own orange tile and glyph, and the kit gains a 16px `DocumentIcon`; the collapsible nav section toggle has a test pinning its focus ring (Agora console kit round 3).

- [#524](https://github.com/DavideCarvalho/adonis-agora-durable/pull/524) [`051e698`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/051e6981c22d11350e4353c581acbd65178233ab) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console footer: the signed-in user's role now shows when no `viewer` hook is set. The structural read of `ctx.auth.user` takes `role`, `roles` (strings, `{ name }` or authz `{ role }` rows) and `globalRoles`, plus the global roles of authkit's per-request identity on `ctx.authkit` (read structurally, 250 ms cap). One role is shown: an admin-like one first, else the first.
  
  Console: inline SVG favicon in the console accent, so the browser no longer probes `/favicon.ico` and logs a 404 in the host app.

- [#495](https://github.com/DavideCarvalho/adonis-agora-durable/pull/495) [`ac19140`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac1914059808a48d239fbb52dd9ce26b1d68e493) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console fixes found by a smoke test of the 1.0 console:
  
  - **Actions work under shield.** Every write the console sends (cancel, retry, update, signal, task, bulk, schedules) carries the `XSRF-TOKEN` cookie back as `x-xsrf-token`, and a write is never redirected silently: a refused request (a redirect, or any non-2xx answer) shows as an error on the page instead of looking like nothing happened.
  - **The `window.__DURABLE_BASE__` / `__DURABLE_API__` overrides are gone.** The provider's JSON config block is the only source; without it the console uses `/durable` and `/durable/api`.
  - **The run detail of a waiting run** carries what the run waits on (`run.waiting`, as list rows do), so "Send update", "Deliver signal" and the task actions show whatever page the list is on, and the header reads `awaiting` (or `suspended` for a run parked on nothing named) instead of `running`.
  - **A `cancelling` run** reads "Cancelling" instead of falling through to "Saga compensated".
  - **The status chips' counts (ALL included)** are recounted with every list refresh.
  - The dashboard package no longer lists a README it does not ship.

- [#540](https://github.com/DavideCarvalho/adonis-agora-durable/pull/540) [`a562ef3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a562ef38ca45dee4cd62005522525bc6adb0b26d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console kit gains charts on TanStack Charts (`agora-kit/charts`: TimeSeriesChart, BarChart, Sparkline, DonutChart) with a themed tooltip on hover and keyboard focus. No chart in this console uses it yet; nothing changes on screen and its JS bundle stays the same (the chart styles add a few lines of CSS).

- [#564](https://github.com/DavideCarvalho/adonis-agora-durable/pull/564) [`7762db3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7762db30326150b4172e70771ceef181c01c5de7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K: arrow keys now visibly move the selection. The highlighted item was styled with a bare `data-selected:` (cmdk marks every item `true` or `false`) and with the dialog's own surface color, so moving looked like nothing happened.

- [#521](https://github.com/DavideCarvalho/adonis-agora-durable/pull/521) [`b87144c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b87144cb021d97dd3ec85c23efce66942a7edc5e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the bundled Sora and JetBrains Mono fonts load again. The build dropped their `@font-face` rules (`sideEffects: false`), and their URLs inside the CSS kept the unmounted base path; the console fell back to system fonts.

- [#543](https://github.com/DavideCarvalho/adonis-agora-durable/pull/543) [`83849ce`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/83849ce9721d227e3100a1872915e8efaefaae29) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - ⌘K now navigates: it lists every page of the console's sidebar and every other Agora console you can open ("Go to Workflows", found by "durable" too), matched case- and accent-insensitively, before the console's own commands and the cross-console search hits. ⌘K opens even without a search endpoint, and shows the pages and consoles before anything is typed.

- [#571](https://github.com/DavideCarvalho/adonis-agora-durable/pull/571) [`d9c24f9`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d9c24f93745176b185f6de5fd155512ea4f32b88) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The App and Organization pickers use the console kit's shared `ScopeMenu` / `ScopeChip`, the same searchable picker as telescope's (federated apps hinted, the picked app's mode badge kept). Going to another console, a sidebar page or a ⌘K command keeps `?app=` / `?tenant=`.

- [#574](https://github.com/DavideCarvalho/adonis-agora-durable/pull/574) [`c5f4f3c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5f4f3c1926587ce812b305672730d401326c561) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - App and Organization pickers: screen readers hear "App: Hub" (not the two spans run together), search matches an option's hint, the highlight stays on a real option when the list shrinks, and focus returns to the button after a pick.

- [#525](https://github.com/DavideCarvalho/adonis-agora-durable/pull/525) [`c5c0aa2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5c0aa24ed7fde78d91cfd97a35497d4142e11d1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K shows its loading state: a spinner in the search box while a request is in flight, skeleton rows until the first answer, earlier hits kept but dimmed during a re-search, "Nothing found" only after an empty answer, and a quiet "didn't answer" line with Retry when the search fails. Synced with the shared console kit (DataTable `rowClassName`/`subRow`, ⌘K console-local `commands`, collapsible nav sections).

## 1.0.0-rc.24

### Minor Changes

- [`290b25e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/290b25e14f5af0de05ae352c40dac17e71344eb7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console follows the viewer's capabilities: actions the viewer may not run are disabled with the reason, using the shared console capability rules (write implies read; a `*` counts only as the last segment of a capability). Ships with the federated-console authentication changes.

## 1.0.0-rc.23

### Minor Changes

- [#581](https://github.com/DavideCarvalho/adonis-agora-durable/pull/581) [`c8fcbde`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8fcbdea1cd3384707f6e0d624e1c06422276dc0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the run detail header shows when the run was **Created** and last **Updated** (short date, full local time on hover), and each runs-list row's "updated … ago" stamp carries both full timestamps in its title.

## 1.0.0-rc.22

### Patch Changes

- [#574](https://github.com/DavideCarvalho/adonis-agora-durable/pull/574) [`c5f4f3c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5f4f3c1926587ce812b305672730d401326c561) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - App and Organization pickers: screen readers hear "App: Hub" (not the two spans run together), search matches an option's hint, the highlight stays on a real option when the list shrinks, and focus returns to the button after a pick.

## 1.0.0-rc.21

### Patch Changes

- [#571](https://github.com/DavideCarvalho/adonis-agora-durable/pull/571) [`d9c24f9`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d9c24f93745176b185f6de5fd155512ea4f32b88) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The App and Organization pickers use the console kit's shared `ScopeMenu` / `ScopeChip`, the same searchable picker as telescope's (federated apps hinted, the picked app's mode badge kept). Going to another console, a sidebar page or a ⌘K command keeps `?app=` / `?tenant=`.

## 1.0.0-rc.20

### Patch Changes

- [#567](https://github.com/DavideCarvalho/adonis-agora-durable/pull/567) [`bb3ffa5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/bb3ffa553100dd6a351bc7717e1e7d528f45994b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: the App selector says which apps are federated, and who runs actions on them. `GET /apps` now gives each `apps[]` entry `mode: 'federated'` and `actions` (`'app'`: actions are sent to that app, which runs them; `'none'`: a built control plane that cannot carry console commands, so the console only browses that app). The selector tags federated apps (and the trigger, when one is picked), every page shows a notice while a federated app is picked, and with `actions: 'none'` the run, wait, bulk and schedule actions are disabled with the reason. Older servers omit both fields and the console behaves as before.

## 1.0.0-rc.19

### Patch Changes

- [#564](https://github.com/DavideCarvalho/adonis-agora-durable/pull/564) [`7762db3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7762db30326150b4172e70771ceef181c01c5de7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K: arrow keys now visibly move the selection. The highlighted item was styled with a bare `data-selected:` (cmdk marks every item `true` or `false`) and with the dialog's own surface color, so moving looked like nothing happened.

## 1.0.0-rc.18

### Minor Changes

- [#561](https://github.com/DavideCarvalho/adonis-agora-durable/pull/561) [`9d328ff`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9d328ff5444be6f53449798856dfd87abf2700f7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: one app's durable console can show the runs of other apps that keep their own store and engine. List them under `apps` in `config/durable_dashboard.ts` (each with that app's `store` and `controlPlane`); the console gets an app selector (`?app=<key>` in the URL), reads the picked app's runs from its store, and sends every action on them (cancel, retry, signal, resume, fix-and-replay, schedule pause/trigger, worker health) to that app's engine over its control plane, where exactly one instance runs it. The owning app opts in with `consoleCommands: true` in its `config/durable.ts`. `controlPlanes.redis` carries the new console commands; an `authorize` that grants `apps` as a list also hides the federated apps it does not name.

## 1.0.0-rc.17

### Minor Changes

- [#560](https://github.com/DavideCarvalho/adonis-agora-durable/pull/560) [`b971790`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b971790241f443da1aa8b212addd5101c006a2ac) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The runs board pages by cursor, so loading more no longer re-reads the runs above or counts the table on every page.
  
  - `GET /runs` accepts `first`/`after` and answers `{ data, meta: { nextCursor, prevCursor, hasNext, hasPrev }, statuses }`. It seeks past the last run's `(createdAt, id)` with no `countRuns`. `page`/`size` keep the offset envelope and its `total`.
  - `RunQuery.after: { createdAt, id }` (new type `RunListPosition`) pages by position: strictly past it in `(createdAt DESC, id DESC)` order, `page` ignored. Both built-in stores implement it. `listRuns` now breaks ties on `createdAt` by `id`, so runs created in the same millisecond keep one order across pages. A store that ignores `after` ends the board's listing instead of repeating runs.
  - The board's infinite scroll follows `nextCursor`. Its header shows the loaded count (`120+ runs`) instead of a total.
  - New migration `add_durable_run_list_indexes` (published by `configure`), plus `createDurableRunListIndexes` / `dropDurableRunListIndexes`. It adds `(status, created_at, id)` on the runs table for the status chips, built `CONCURRENTLY` on Postgres. Opt-in: run it once on existing installs (see the Lucid store docs).

## 1.0.0-rc.16

### Minor Changes

- [#557](https://github.com/DavideCarvalho/adonis-agora-durable/pull/557) [`9b21406`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9b214063bc1f597cf397d9ba0c4ce04fe8ed910a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Runs board's filters now live in the URL, so a filtered view can be shared, bookmarked and reloaded, and back/forward step through it: status, workflow, tag, namespace, attribute predicates and origin sit in the hash's query (`#?status=failed&tag=vip`, `#/run/<id>?status=failed`). A value at its default is left out, so existing `#/run/<id>` links open as before, and the filters still survive a trip to Workers and back.

## 1.0.0-rc.15

### Minor Changes

- [#555](https://github.com/DavideCarvalho/adonis-agora-durable/pull/555) [`9c8ad7d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9c8ad7dfbc229de85f429cb4908f6e3d24660f71) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Workers page understands grouped BullMQ task queues: a partition whose handlers share one queue shows a "shared queue" badge and counts that queue's depth once, exact even when the per-handler split was sampled, and a starved handler's sampled depth reads `≥N`.

## 1.0.0-rc.14

### Patch Changes

- [#543](https://github.com/DavideCarvalho/adonis-agora-durable/pull/543) [`83849ce`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/83849ce9721d227e3100a1872915e8efaefaae29) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - ⌘K now navigates: it lists every page of the console's sidebar and every other Agora console you can open ("Go to Workflows", found by "durable" too), matched case- and accent-insensitively, before the console's own commands and the cross-console search hits. ⌘K opens even without a search endpoint, and shows the pages and consoles before anything is typed.

## 1.0.0-rc.13

### Patch Changes

- [#540](https://github.com/DavideCarvalho/adonis-agora-durable/pull/540) [`a562ef3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a562ef38ca45dee4cd62005522525bc6adb0b26d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console kit gains charts on TanStack Charts (`agora-kit/charts`: TimeSeriesChart, BarChart, Sparkline, DonutChart) with a themed tooltip on hover and keyboard focus. No chart in this console uses it yet; nothing changes on screen and its JS bundle stays the same (the chart styles add a few lines of CSS).

## 1.0.0-rc.12

### Patch Changes

- [#532](https://github.com/DavideCarvalho/adonis-agora-durable/pull/532) [`f0bd40e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0bd40e7fd272e2f9fd576f3ddd285cf6144d855) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console sidebar matches the old authkit admin console exactly (Agora console kit): nav rows are 32px with no gap between them, section labels and the brand/switcher header use authkit's spacing, the footer role shows as sent (no forced uppercase), and the theme toggle sits left-aligned with a 13px icon next to a 26px sign-out button.

## 1.0.0-rc.11

### Patch Changes

- [#526](https://github.com/DavideCarvalho/adonis-agora-durable/pull/526) [`8b9f48a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8b9f48aaec0faf03c646fb07c14ca2601dcacc6b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Server: the `agora.consoles` registry accepts the `flags` and `cms` icon keys, so those consoles show their own tile instead of `generic`. Console: the console switcher shows the CMS console with its own orange tile and glyph, and the kit gains a 16px `DocumentIcon`; the collapsible nav section toggle has a test pinning its focus ring (Agora console kit round 3).

## 1.0.0-rc.10

### Patch Changes

- [#525](https://github.com/DavideCarvalho/adonis-agora-durable/pull/525) [`c5c0aa2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5c0aa24ed7fde78d91cfd97a35497d4142e11d1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K shows its loading state: a spinner in the search box while a request is in flight, skeleton rows until the first answer, earlier hits kept but dimmed during a re-search, "Nothing found" only after an empty answer, and a quiet "didn't answer" line with Retry when the search fails. Synced with the shared console kit (DataTable `rowClassName`/`subRow`, ⌘K console-local `commands`, collapsible nav sections).

## 1.0.0-rc.9

### Patch Changes

- [#524](https://github.com/DavideCarvalho/adonis-agora-durable/pull/524) [`051e698`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/051e6981c22d11350e4353c581acbd65178233ab) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console footer: the signed-in user's role now shows when no `viewer` hook is set. The structural read of `ctx.auth.user` takes `role`, `roles` (strings, `{ name }` or authz `{ role }` rows) and `globalRoles`, plus the global roles of authkit's per-request identity on `ctx.authkit` (read structurally, 250 ms cap). One role is shown: an admin-like one first, else the first.
  
  Console: inline SVG favicon in the console accent, so the browser no longer probes `/favicon.ico` and logs a 404 in the host app.

## 1.0.0-rc.8

### Patch Changes

- [#521](https://github.com/DavideCarvalho/adonis-agora-durable/pull/521) [`b87144c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b87144cb021d97dd3ec85c23efce66942a7edc5e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the bundled Sora and JetBrains Mono fonts load again. The build dropped their `@font-face` rules (`sideEffects: false`), and their URLs inside the CSS kept the unmounted base path; the console fell back to system fonts.

## 1.0.0-rc.7

### Minor Changes

- [#520](https://github.com/DavideCarvalho/adonis-agora-durable/pull/520) [`094fc6f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/094fc6fabe9f4bca4f6d3cf410b0acf20e3c2275) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console shell: the durable console is rebuilt on the Agora console kit, the shell every `@adonis-agora` console now shares.
  
  - Left sidebar with the brand (the console switcher), nav grouped as MONITOR (Runs, Workers) and OPERATIONS (Schedules, hidden on a tenant deployment), and a footer with the signed-in user, a theme toggle and sign-out. Below 768px the sidebar becomes a drawer.
  - Topbar with the page title, the organization picker, the run-id quick open and ⌘K search across consoles.
  - Workers is now its own page (pods, partitions, starved queues, protocol compatibility, blocked runs) instead of a header popover. The status chips are the Runs page toolbar.
  - Light mode. The theme is remembered per console in localStorage.
  - Fonts are bundled (Space Grotesk, JetBrains Mono); the page no longer loads Google Fonts.
  - Every page and region has its own error boundary with a retry button, shaped skeletons and empty states.
  
  Server: the page's data block gains `search`, `viewer` and `signOut`. The new `viewer(ctx)` config option sets the user row; without it the console reads `ctx.auth.user` when the request is already authenticated. The new `signOut` option takes a POST action path, `{ href }` or `false`; without it the console uses the sign-out an account console announces on the `agora.consoles` registry (`account.signOut`). A POST sign-out carries the request's CSRF token.

## 1.0.0-rc.6

### Major Changes

- [#519](https://github.com/DavideCarvalho/adonis-agora-durable/pull/519) [`b0675e5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b0675e5ed48a9e2e61b7c3e404539829363ec8b4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's list routes speak the `@adonis-agora/filter` wire format. `GET /api/runs`, `GET /api/runs/:id/fans/:group` and `GET /api/schedules` take filters in `filter[...]` (a filter field sent bare is a `400`, as are unknown fields and operators), `sort` checked against an allow-list (`-createdAt` only on runs, `seq` only on fan members; `key`, `workflow`, `nextFireAt`, `lastFireAt` on schedules), and `page` / `size`, and answer `{ data, meta: { total, perPage, currentPage, lastPage, firstPage } }`. `GET /api/runs` keeps `statuses` next to them and now reports the total (`countRuns`, or a full listing on a port without one). Fan members page by `page` / `size` instead of `offset` / `limit` and filter with `filter[status]=failed` instead of `failed=true`. Schedules gain `filter[workflow]`, `filter[namespace]`, `filter[paused]`. The scope of `POST /api/bulk/:action` and `GET /api/runs/values` is `filter[...]` too (values keeps `groupByCount[limit]` / `[offset]`). `GET /api/workers` answers `{ data }` instead of the bare array, `GET /api/health` `{ data }` instead of `{ groups }`. The console uses `@adonis-agora/filter-client` 1.0 rc. The dev tools `durable_list_fan_members` and `durable_list_schedules` page with `page` / `limit`. Requires `@adonis-agora/filter` 1.0.0-rc.5 or newer. The OpenAPI document declares the new parameters and envelopes.

## 1.0.0-rc.5

### Minor Changes

- [#507](https://github.com/DavideCarvalho/adonis-agora-durable/pull/507) [`a35cc88`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a35cc8801ee07cba60b4f0d414b549cbaa2623d9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Organizations (tenancy). With tenancy on in `@adonis-agora/context` (or `tenancy` in `config/durable.ts`), every run carries the active tenant (`tenantId`, `tenantKind`; `StartOptions.tenantId` to choose, `null` for none). Child runs, `continueAsNew`, retries, dead-letter runs and persisted schedules keep it, and a run resumed by a timer, a signal or recovery runs with its tenant active again. App-facing reads and control calls (`getRun`, `listRuns`, `cancel`, `signal`, `requeue`, `engine.schedules`, …) only reach the active tenant's runs (another tenant's run reads as missing). New `RunQuery.tenantId` / `tenantIds`, a `tenant` value axis, nullable `tenant_id` / `tenant_kind` columns on runs and schedules (added at boot, schema revision 6), optional `tenantId` / `tenantKind` on the start-run wire message (kept only when the pod's token grants `tenancy:*` or `tenancy:<id>`). Nothing changes until tenancy is turned on.
  
  The console shows the viewer's own organization; `authorize` may return `{ allowed: true, tenants: [...] | '*' }` to grant more, with an Organization picker (`?tenant=`, switches audited) and the organization on each row. The worker-pool filter is now labelled "Namespace".

## 1.0.0-rc.4

### Minor Changes

- [#505](https://github.com/DavideCarvalho/adonis-agora-durable/pull/505) [`4f26653`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4f26653ca10b7dde113a898a8c9d19f7ecdf3e44) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console joins the Agora console switcher. It registers itself in the app's `'agora.consoles'` registry (created by whichever console boots first), and its brand becomes a menu to the other Agora consoles the viewer may open, each checked with that console's own `authorize` (300 ms each, in parallel; `ctx.agoraProbe` is `true` while they run). Ctrl/Cmd-K searches every console the viewer may open; durable answers run ids and workflow names. New routes: `GET <path>/api/consoles` and `GET <path>/api/consoles/search?q=`, behind the console's `authorize`. `registerAgoraConsole` is exported from `@adonis-agora/durable/dashboard` for consoles an app mounts itself. Nothing changes for an app with a single console.

## 1.0.0-rc.3

### Major Changes

- [#499](https://github.com/DavideCarvalho/adonis-agora-durable/pull/499) [`32e2dc7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/32e2dc7e21cf7f3da92ae4b0df968a898c0788eb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's access works like every other `@adonis-agora` console.
  
  **`authorize` takes the shared contract** (`ConsoleAuthorize`): an inline function, an authorizer class (built by the container, so `@inject()` works) or a lazy import of one. It may return `{ redirectTo: '/login' }`: a page navigation is redirected there (`302`), an API call gets `401 { error: 'unauthenticated', redirectTo }`.
  
  ```ts
  authorize: (ctx) => ctx.auth.user?.isAdmin === true,
  authorize: ConsoleAccess,
  authorize: () => import('#policies/console_access'),
  ```
  
  **Without `authorize`, the console is open outside production and answers `403` to every request in production.** One warning is logged at boot: ``[@adonis-agora/durable] console has no `authorize` configured: it is open outside production and denies every request in production. Set `authorize` in config/durable_dashboard.ts.``
  
  **Token access is replaced by `authorizeByToken`.** `DURABLE_DASHBOARD_TOKEN`, the `x-durable-token` header, the `?token=` query param and `defaultAuthorize` are removed. For scripts:
  
  ```ts
  import { authorizeByToken, defineConfig } from '@adonis-agora/durable/dashboard'
  
  export default defineConfig({
    authorize: authorizeByToken({ token: env.get('CONSOLE_TOKEN') }),
  })
  ```
  
  It reads only `Authorization: Bearer <token>` and throws at config time when the token is empty.
  
  **`dashboardAuth` and `allowUnauthenticated` are removed**, with the login page, `POST <path>/session`, `<path>/login`, `<path>/logout`, the session roles and their exports (`resolveDashboardAuth`, `performLogin`, `performSession`, `readSession`, `signSessionCookie`, `verifySessionCookie`, `SESSION_COOKIE_NAME`, `renderLoginPage`). Gate operators with your app's own sign-in in `authorize`. The console no longer shows a logout menu.
  
  Denials are uniform: `403 { error: 'forbidden' }`, `401 { error: 'unauthenticated' }` (was `unauthorized`), and the access-denied page for page navigations. A throwing `authorize` is a `403`. The audit actor is `ctx.auth.user`'s `email`, `name` or `id`, `bearer` for a token caller, else `anonymous`.
  
  `resolveConfig(config, { inProduction })` returns the resolved gate; `ConsoleAuthorize`, `ConsoleAuthorizer`, `ConsoleAuthorizerClass`, `ConsoleAuthorizeResult` and `authorizeByToken` are exported from `@adonis-agora/durable/dashboard`.
  
  See the 1.0 migration guide for before/after examples.

## 1.0.0-rc.2

### Patch Changes

- [#495](https://github.com/DavideCarvalho/adonis-agora-durable/pull/495) [`ac19140`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac1914059808a48d239fbb52dd9ce26b1d68e493) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console fixes found by a smoke test of the 1.0 console:
  
  - **Actions work under shield.** Every write the console sends (cancel, retry, update, signal, task, bulk, schedules) carries the `XSRF-TOKEN` cookie back as `x-xsrf-token`, and a write is never redirected silently: a refused request (a redirect, or any non-2xx answer) shows as an error on the page instead of looking like nothing happened.
  - **The `window.__DURABLE_BASE__` / `__DURABLE_API__` overrides are gone.** The provider's JSON config block is the only source; without it the console uses `/durable` and `/durable/api`.
  - **The run detail of a waiting run** carries what the run waits on (`run.waiting`, as list rows do), so "Send update", "Deliver signal" and the task actions show whatever page the list is on, and the header reads `awaiting` (or `suspended` for a run parked on nothing named) instead of `running`.
  - **A `cancelling` run** reads "Cancelling" instead of falling through to "Saga compensated".
  - **The status chips' counts (ALL included)** are recounted with every list refresh.
  - The dashboard package no longer lists a README it does not ship.

## 1.0.0-rc.1

### Minor Changes

- [#486](https://github.com/DavideCarvalho/adonis-agora-durable/pull/486) [`ab26861`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ab26861edb93aefad8aa949f32913b6d3681c519) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel now persists a new run status, `cancelling`.
  
  `engine.cancel(runId, { compensate: true })` marks the run `cancelling` before it returns, and returns that status. The run keeps it while the saga's compensations run, then becomes `cancelled`. While it is `cancelling`:
  
  - A repeat `cancel()`, with or without `compensate`, returns `cancelling` and leaves the undo alone. Before, a second cancel without `compensate` marked the run `cancelled` and skipped the compensations still running.
  - Crash recovery re-drives it on any instance, so an undo whose pod died is finished elsewhere.
  - It keeps its singleton and concurrency slot, `waitForRun` keeps waiting, `engine.requeue()` returns it unchanged, and an `overlap: 'skip'` schedule doesn't fire over it.
  - The dashboard and the API show it as its own status, with a filter chip.
  
  A failed write of the cancel request now fails `cancel()` instead of being ignored, and leaves the run as it was.
  
  **Breaking:** `RunStatus` has a new member, `cancelling`. Exhaustive `switch`es over `RunStatus` need a case for it. A custom `StateStore` must return `cancelling` runs from `listIncompleteRuns` and `listOrphanedRuns` (the new `RECOVERABLE_RUN_STATUSES` lists them, and the state-store conformance suite checks it), or recovery won't finish a crashed compensating cancel.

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

## 0.9.0

### Minor Changes

- [#452](https://github.com/DavideCarvalho/adonis-agora-durable/pull/452) [`c8da086`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8da086545c841c8aab7bc89784aec5ec43e3131) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Start a workflow when another one finishes, without the finishing workflow knowing about it. When a run settles, the engine publishes `run.completed:<workflow>` or `run.failed:<workflow>` with the run's input, output, error, tags and search attributes, and `@OnWorkflowCompleted(Workflow, { where, input })` / `@OnWorkflowFailed(Workflow, { where, input, statuses })` subscribe to it. With a class ref, the subscriber's `run` input is type-checked against the event, or against what `input` builds from it.
  
  Delivery is exactly once per subscriber and settled run: the terminal status write also tags the run `durable:lifecycle:pending`, the live publish swaps it for `durable:triggered:<subscriber>` tags, and the `durable:work` tick (`engine.sweepLifecycleEvents`) publishes any run still marked after 30 seconds. Subscriber run ids are deterministic (`evt:<runId>:<kind>:<subscriber>`), so publishing twice starts each subscriber once. A subscriber whose `where` throws or whose start fails is reported as `run.trigger_failed` and not retried.
  
  `onEvent` entries can now be `{ event, where, input }`. The two runs are linked both ways: the run detail carries `triggered` and `triggeredBy` (read from the run rows, so any process can answer), and the dashboard's run header lists them. `engine.triggeredRuns(runId)`, `triggeredRunsOf(run)` and `lifecycleSourceOf(run)` give the same links in code. The engine emits `run.triggered` and `run.trigger_failed`, counted by the metrics as `runs.triggered` and `runs.triggerFailed`.
  
  Retention skips a run still tagged `durable:lifecycle:pending`, so a short retention window cannot delete a run before its lifecycle event is published.
  
  Subscriptions are announced by the fleet, so a subscriber registered on only some instances (or during a rolling deploy) is not lost. The terminal write also tags the run `durable:lifecycle:owed:<subscriber>` (`LIFECYCLE_OWED_TAG_PREFIX`) for every subscriber registered locally or announced by the fleet, read with a 5s cache from two places: the lifecycle subscription registry in the state store, which works with every transport (one completed `__lifecycle_registry` run per engine with `onEvent` subscriptions, `LIFECYCLE_REGISTRY_WORKFLOW`, `lifecycleRegistryRunId`, `LIFECYCLE_REGISTRY_TAG`, `LifecycleRegistryEntry`, `lifecycleRegistrySubscriptions`, rewritten every 10s by the `durable:work` tick through `engine.heartbeatLifecycleRegistry()`, live for 35s, deleted 10 minutes after its engine stopped: `LIFECYCLE_REGISTRY_HEARTBEAT_MS`, `LIFECYCLE_REGISTRY_TTL_MS`, `LIFECYCLE_REGISTRY_STALE_MS`), and the new `subscribes` field of a worker descriptor's `registrations` (how a Python subscriber is announced). Registry runs are kept by retention (`retentionKeeps`) and left out of a policy's `maxCount`, and `engine.listRuns` / `countRuns` / `runFacets` / `runValueFacets` leave them out through the new `RunQuery.excludeWorkflows` (`NOT IN`, implemented by the in-memory and Lucid stores) unless the query names the registry workflow. A run is owed only to the subscribers that serve its namespace (`engine.lifecycleSubscribers(workflow, kind, namespace)`): the settling instance's own when it has no namespace or the run's, registry rows of instances in that namespace or with none (`LifecycleRegistryEntry.engineNamespace`, `null` for an instance with no namespace, read by `lifecycleRegistryNamespace`), and descriptors serving it, so an instance with no namespace no longer marks a tenant's run owed to another tenant's subscribers. Each instance starts only the owed subscribers it has and drops `durable:lifecycle:pending` with the last owed tag; an owed subscriber no live worker announces is dropped after 24 hours (`LIFECYCLE_ORPHAN_MS`) with `run.trigger_failed`.
  
  `ctx.waitForRun(runId, { timeoutMs })` (and `ctx.waitForRun(WorkflowClass, runId)`, typed as `LifecycleEventOf<C>`) waits durably for any run to settle, following a continue-as-new chain to its last run (at most 100 hops), and resolves with its lifecycle event, at once if it already settled. An unknown run throws a non-retryable `FatalError`; the timer sweep (`engine.sweepRunWaits`) wakes waiters whose wake was lost.
  
  `engine.republishLifecycle({ runId } | { workflow, kind, since, until, limit })`, with an optional `subscriber`, publishes settled runs' lifecycle events again (idempotent, returns `{ runs, started, failed }`) to backfill a subscriber registered after the runs settled. It starts the subscribers registered on the calling instance and marks any other one owed again, for the sweep of an instance that has it. The workflow form takes a `namespace`. It is also a run gateway verb carried by the tenant proxy in both forms (`{ kind: 'republishLifecycle', target }`: a run is ownership-checked like `retry`, a workflow's runs are forced to the tenant's namespace), the `durable:lifecycle:republish` ace command, `POST /runs/:id/republish-lifecycle`, and a "Republish lifecycle event" action in the dashboard, whose run detail now carries `lifecycleSubscribers`.
  
  `eventBatch` takes a `key` (debounce and batch), so events coalesce per key into their own accumulator (`__evtacc__:<target>#<key>`; the unkeyed id is unchanged), and is now a `static workflow` option. `@OnWorkflowCompleted` / `@OnWorkflowFailed` take `debounce: { windowMs, key }` or `batch: { maxSize, windowMs, key }`, with `key` typed by the subscriber's input and a batched subscriber typed as `{ events }`.
  
  A Python workflow (Aviary's `durable-worker`: `@worker.workflow("notify", on_workflow_completed="ingest", on_workflow_failed=..., on_event=[...])`) announces `subscribes` and is started by name, under the deterministic lifecycle id with the event as input, by an engine that reaches its worker group (registered with `registerRemote`, or a live group of that name); `publishEvent` starts an announced `on_event` subscriber the same way. A subscriber another Node engine announces is left to it, and one registered locally is started once, through its own `onEvent`.
  
  The lifecycle sweep pages through marked runs (at most 1000 read per tick) and skips the ones it cannot act on, so runs owed only to subscribers on other instances no longer starve the ones it can publish. `sweepRunWaits` skips waiters on runs still in flight, reads at most 1000 waited-on runs per call and resumes where the last call stopped.
  
  With `attachDurableOtel`, a lifecycle subscriber's run span links to its source run's span and carries `durable.lifecycle.source_run_id` and `durable.lifecycle.kind`. The bridge installs `engine.setRunTraceparent`, the run's first suspend write (or else its settling write) records its root span as a `durable:lifecycle:trace:<traceparent>` tag (`LIFECYCLE_TRACE_TAG_PREFIX`, `lifecycleTraceparentOf`), so the link holds when the run settles on an instance that never saw its first turn, and the subscriber's `run.started` carries it as `sourceTraceparent`. The metrics count subscriber runs by settled workflow and subscriber (`triggeredBySubscriber`, `durable_runs_triggered_total{workflow,subscriber}`).
  
  `engine.workflowLifecycle(workflow)` (`WorkflowLifecycleLinks` of `LifecycleSubscriptionLink`, plus `parseLifecycleEvent`) answers who starts whom: the workflows that start when it settles and the ones whose settling starts it, local and announced, with their `where`, `input` and debounce/batch. `engine.workflowLifecycle(workflow, { namespace })` keeps only one namespace's subscriptions. It is a run gateway verb (`workflowLifecycle`, carried by the tenant proxy and scoped to the tenant's namespace, like the run detail's lifecycle links), `GET /workflows/:name/lifecycle`, the run detail's `workflowLifecycle`, and a workflow page in the dashboard (`#/workflow/<name>`).
  
  A tenant proxy talking to a control plane older than `republishLifecycle` or `workflowLifecycle` rejects at once with the new `RunGatewayError` (code `unsupported-request`, `<verb> is not supported by this server`), which every refused `ProxyRunGateway` call now rejects with (`RunGatewayErrorCode`); the dashboard answers `501`.
  
  The dashboard shows where every lifecycle feature stands. The run detail (`GET /runs/:id`, from `engine.getRunDetail`) carries `lifecycleDeliveries` (`LifecycleDelivery`, `LifecycleDeliveryState`, built by `lifecycleDeliveriesOf`): per subscriber of a settled run, `started` with its run and status, `owed` with since when (`owedSince`) and, when no live instance has it, when the sweep drops it (`orphanAt`), `coalesced` with the accumulator run when derivable, or `not-started`; `waitsFor` and `awaitedBy` (`RunWaitLink`), the `ctx.waitForRun` waits on either side of a run with the other run's status; and `triggeredBy` (`LifecycleSource`) adds the source run's `status`, `namespace` and the `traceId` of its recorded span. The detail's ETag covers those reads of other runs (`extendEtag`), and a tenant proxy keeps them to the tenant's own runs. The run list names a `ctx.waitForRun` wait as `waiting: { on: 'run', name: <runId> }`, and has a "lifecycle pending" chip selecting runs tagged `durable:lifecycle:pending`. The run header shows "started by `<run>` on completed / failed" with the source's status and a copyable trace id, "Waiting for run `<id>`", "Awaited by", and a "Lifecycle subscribers" list beside the Republish action. `GET /workflows/:name/lifecycle` adds `triggerCounts` (started and failed per subscriber, counted by the dashboard's process), shown on the workflow page, from the new `triggerFailedBySubscriber` metric (`durable_runs_trigger_failed_total{workflow,subscriber}`).
  
  The Telescope "Workflows" dashboard adds "Failed triggers" (recent `run.trigger_failed`) and "Owed lifecycle events" (settled runs still owed past the 30s grace) to "Needs attention", and a "Lifecycle" section with "Lifecycle triggers over time" and "Triggered by subscriber", backed by the new `durable.failedTriggers`, `durable.owedLifecycle` and `durable.lifecycleTriggers` providers (`durableFailedTriggersProvider`, `durableOwedLifecycleProvider`, `durableLifecycleTriggersProvider`). The diagnostics bridge stamps a lifecycle subscriber's events with `lifecycleSourceRunId` and `lifecycleKind`, and `dedupeRunEvents` keeps apart two subscribers of one run whose events share an instant. "Needs attention" also has an "Owed runs" stat (`durable.owedLifecycle` with `{ metric: 'count' }`, one `countRuns`). The opt-in `DurableTelescopeWatcher` (wired to Telescope's `safeRecord`, with `buildDurableEntry`, `durableEntryTags`, `DURABLE_DIAGNOSTIC_EVENTS`, `traceIdOfTraceparent`, `TelescopeRecordInput`, `WatcherContext`) records durable's diagnostics events with the same tags as the NestJS watcher (`run:<id>`, `parent:`, `workflow:`, `triggered`, `trigger_failed`, `subscriber:<name>`, `lifecycle`, `source:<id>`, `sourceTrace:<id>`), claiming the `durable:*` keys so the generic watcher skips them.
  
  A subscriber a settled run could not start (its `where` threw, its input was rejected, its start failed, or the sweep dropped it as an orphan) gets a `durable:trigger_failed:<subscriber>` tag (`LIFECYCLE_TRIGGER_FAILED_TAG_PREFIX`, `lifecycleTriggerFailedTag`) in the same tag write that drops its owed tag, removed by the write that records a later start of it; it is left out of the event's `tags`. `LifecycleDeliveryState` gains `failed` and `LifecycleDelivery` gains `error` (not stored with the run: the reason stays in the `run.trigger_failed` event), and the dashboard row shows "failed" with the reason when the page saw the event; Republish retries it. The run detail has an "Events" panel rendering the run's live stream (the last 200 events while the page is open, nothing stored), linking `run.triggered`, lifecycle-started and child runs both ways.
  
  A run that settles before its instance has read the fleet's subscriptions (right after boot, or while the read fails) is marked `durable:lifecycle:pending` with no owed tag: its owed set is unresolved, and the first publish with a successful read (the live publish, or the sweep, which reads again on every tick while the last read failed) resolves it into owed tags for every subscriber the run's tags do not record as started or failed (`deliveredSubscribersOf`). Until then an instance starts its own subscribers and keeps the run marked. Each sweep also heals the runs settled in the last two minutes (`LIFECYCLE_HEAL_WINDOW_MS`, up to 100 per subscribed workflow, through the new `RunQuery.updatedAfter`, implemented by the in-memory and Lucid stores and covered by the conformance suite): a subscriber announced just after a run settled is started or marked owed, once per instance. A subscriber that appears later is a backfill for `republishLifecycle`. The subscription registry is read page by page, so a fleet past 1000 rows is read whole.
  
  Publishers of one run take turns: the live publish, the sweep, the heal and a republish each hold the run's lease (owner `<instanceId>#lifecycle#<uuid>`) while they read the run, start subscribers and write its tags, asking again after 50 to 800 ms and leaving a still-held run to the sweep (a republish reports it in `failed` with subscriber `*`); an explicit retry of a failed run waits for a publish holding it. `run.triggered` and `run.trigger_failed` are emitted only by the write that adds the subscriber's tag. A debounce/batch subscriber's delivery is recorded as a `durable:coalesced:<subscriber>` tag (`LIFECYCLE_COALESCED_TAG_PREFIX`, `lifecycleCoalescedTag`, `coalescedSubscribersOf`), so the heal never routes it again, its `run.triggered` comes from the write that adds the tag, the run detail shows it `coalesced`, and a republish routes it again only after a failed delivery. A debounce/batch accumulator drops an event it already took (named by the subscriber run id it would start; an event published with the same `id`, for `publishEvent`), remembering the last 200 across bursts, so a routed event never counts twice.
  
  `republishLifecycle` reads the fleet's subscriptions afresh and refuses a `subscriber` that does not subscribe to the run's ending (`subscriber <name> does not subscribe to <event>` in `failed`, nothing marked). Over the run gateway, the control plane also refuses, with the new `bad-request` code (`400` in the dashboard), a `limit` that is not a positive integer and a `subscriber` that does not subscribe in the tenant's namespace, and clamps `limit` to 1000.
  
  Two `debounce`/`batch` configs on one workflow match when their mode, window, size and `key` source text match, so separately written identical `key` arrows no longer throw; keys whose source differs still do.

## 0.8.3

### Patch Changes

- [#420](https://github.com/DavideCarvalho/adonis-agora-durable/pull/420) [`5eb8655`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5eb86558b39e636c9ea1df043618518e46b5057b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Less polling: the topology query fetches once (as intended), value pickers refresh every 10s instead of 2s, child-run details of a settled child refresh every 30s instead of 2s, the dead-letter handler probe stops once found (10s while missing), and the stalled-workflows banner is memoized.

## 0.8.2

### Patch Changes

- [#394](https://github.com/DavideCarvalho/adonis-agora-durable/pull/394) [`f0071ee`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0071ee6aa141af14f45a2bbfcc4f5e2c4882e42) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ORIGIN facet: the row is now hidden unless at least one run has a named (package) origin, so a plain app no longer shows a useless `all N | unknown N`. Runs with no origin are labelled `app` (the app's own workflows) instead of `unknown`, with an updated tooltip, empty-state and run-header wording. The filter kind (`{ kind: 'unknown' }`) is unchanged.

## 0.8.1

### Patch Changes

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`7ca58b5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7ca58b5901e042e605c567caf9fb85b8f693ce64) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The "queued — behind leader" badge now names the run that holds the singleton slot (the `durable:singleton:admitted` tag) instead of the oldest in-flight run, never shows a sleeping holder as queued, and counts `blocked` runs.

## 0.8.0

### Minor Changes

- [#331](https://github.com/DavideCarvalho/adonis-agora-durable/pull/331) [`f0db9c2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0db9c2d812c151af5522f528fa6d46dbeb37760) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `ctx.all` over a step, faster results and timers for wide fans, and a console that handles them
  
  - **`ctx.all` over a step.** `ctx.all(processLine, lines, { concurrency })` with a step reference (a `defineStep` ref or a `@Step` method) runs one durable step per input instead of one child workflow per input, and returns the outputs in input order. A child costs a whole run (row, turn, lease, parent signal); a step costs a checkpoint and a dispatch.
    - The steps share a `parallelGroup` (`steps:<firstSeq>:<size>`), so the console renders them as one fan.
    - A join barrier wakes the workflow only when no step of the fan is still `pending`, or when one fails, so the workflow replays once per settled wave instead of once per result. `Promise.all` over `ctx.step` replays on every result, which makes a fan of N steps cost O(N²) checkpoint reads.
    - `concurrency` sends the steps in waves of that size. `mode: 'failFast'` throws on the first failed step; `waitAll` (the default) throws a `GatherError` with the failed indexes once every step has settled. Every step uses the step's retry policy, or the per-call `retries`/`backoff`. A flow-control `queue` and a liveness `timeoutMs` are rejected.
    - `ctx.allSettled` takes a step reference as well: the same step fan in `waitAll` mode, resolving with one `{ status: 'fulfilled', value } | { status: 'rejected', id, error, code?, details? }` per input (`id` is the step id) instead of throwing. Its options are the step fan's without `mode` (`AllStepsSettledOptions`). A failed step's `GatherError` item now carries its `code` and `details`, as a child's does.
    - A fan's new steps are written `pending` before any is dispatched, so a later turn never sends them twice. A turn that suspends on a fan re-checks it once its lease is released and re-drives the run if no step is left `pending`, which covers a last result another instance settled while the turn held the lease. The fan's steps are not re-checked one by one, so a single settled step does not wake the workflow.
    - New optional `StateStore.countCheckpoints(runId, fromSeq, toSeq, statuses)`, which the barrier calls on every result. The Lucid and in-memory stores implement it, `CodecStateStore` forwards it, and the conformance kit covers it. A store without it falls back to loading the run's checkpoints.
  - **`transports.bullmq({ resultConcurrency })`.** How many step results an instance settles at once from the results queue (default 1). With one at a time, a wide fan's results queued up behind one checkpoint write per pod. One run's turns still go in order on an instance, so a run never gets two concurrent turns from it. A non-finite or sub-1 value falls back to 1.
  - **Due timers come in batches.** `listDueTimers` now returns the most overdue first on every store, with or without a `limit`. A timer pass loads at most `timerBatchSize` due runs (new engine and config option, default 500, the same as aviary's; a pass used to load a fixed 200) and walks them in a shuffled order, so instances polling the same backlog don't contend for the same leases row by row. A non-finite or sub-1 value falls back to the default.
  - **The console handles wide fans.** `GET /api/runs/:id` summarizes every fan of more than 50 members: its members leave `timeline`, and the fan comes back in `fans` with its size, counts by status, time span and first 20 failures. `children` lists the first 200 child ids, with the total in `childCount`. `?full=true` returns the detail unsummarized. The new `GET /api/runs/:id/fans/:group?offset&limit&failed` pages a fan's members.
    - On a store-less tenant pod the control plane summarizes before the detail crosses the wire: `RunGateway` gains optional `getRunDetail(runId, options)` and `getFanMembers(runId, group, query)`, with matching `getRunDetail`/`getFanMembers` run-request verbs in aviary's shape. The responder checks tenant ownership on the run alone before answering either.
    - The console draws a summarized fan as one node in the graph and one row in the timeline, with a progress bar and its sampled failures. Expanding it lists the members in a virtualized list that fetches only the pages in view, with a failed-only toggle, and shows an error instead of loading forever when a page fails.
    - The run header lists the first 12 children and counts the rest. Only the first 50 children's details are fetched to label their rows; the others are labelled by their id under the parent (`child all.1.w0.7`) instead of a generic `child workflow`.
    - Live updates of a busy run refetch its detail at most once per poll interval, and a streamed log line for a step the detail does not list no longer re-renders it.
    - A fan shows its declared size, not just the members started so far. A `ctx.all` fan's `parallelGroup` now carries its size and mode: `all:<seq>:n<size>[:failFast]` (it was `all:<seq>[:failFast]`). The join barrier reads both shapes, so waiters stored by in-flight runs before the upgrade keep working. `FanSummary` gains `total` (the declared size, when the group carries it), `notStarted` and `failFast`, and a fan declared wider than the threshold is summarized even while it has few rows (a wide fan sent in small waves). The console labels it `label ×total` with `N of M started`. Once the run has finished, members still running read as `interrupted` and the ones never started as `never ran` (marked `(failFast)` for a failFast fan that stopped early). A `blocked` run is not finished: its fans stay in flight. `parseFanGroup` is exported.
  - `summarizeTimeline`, `summarizeFan`, `pageFan`, `isFailedMember`, `loadRunDetail`, `loadFanMembers` and `childIdsOf` are exported.
  - **The store contract requires `countCheckpoints` and `saveCheckpointIfPending`.** `runStateStoreContract` asserts both exist, as it already does for `getLatestCheckpointByName` and `listCheckpointsByNamePrefix`, instead of skipping their cases on a store without them. A custom store that leaves either out now fails those cases. It also checks that both seq bounds are inclusive, that a count covers only its own run, that a refused write leaves a `completed` or `failed` row unchanged, and that the settling write clears the pending row's `wakeAt`.
  - **`transports.bullmq({ concurrency })` falls back to 1 for a non-finite or sub-1 value**, like `resultConcurrency`, instead of passing it to BullMQ's `Worker`, which throws on it. The exported `workerConcurrency(value, fallback)` from the BullMQ deps module applies the rule to the transport-wide default and to a per-worker override.

## 0.7.1

### Patch Changes

- [#333](https://github.com/DavideCarvalho/adonis-agora-durable/pull/333) [`0559885`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/055988599820c651e9e7b4329ee9e15525a67c0f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console links an onError handler run (`<runId>.onError`) to the run it handles, and a run waiting on its handler reads "awaiting · failure handler <workflow>". `parentRunIdOf` reads `<parent>.onError` too, so the diagnostics bridge stamps the handler's `parentRunId`.

- [#334](https://github.com/DavideCarvalho/adonis-agora-durable/pull/334) [`3e68dbd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3e68dbd3014a061cb6b0282c5c76a3fba5a40e11) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - onError and allSettled follow-ups: retrying a run whose failure was handed off runs its body again (the previous handoff is retired as `onError:retried:<id>`; handler runs are `<runId>.onError.<attempt>`, handoff checkpoints sit at seq 1,000,000,000 and up). `FatalError(message, code?, details?)`: `code`/`details` reach the run's error, an onError handler, `allSettled` rejected items and a failed `ctx.child`'s `FatalError`. A handed-off run is tagged `onError:<code>` and emits `run.routed`. `engine.unservedOnErrorRoutes()`, and a boot warning from the provider.

- [#338](https://github.com/DavideCarvalho/adonis-agora-durable/pull/338) [`b57b8ac`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b57b8ac458023e0da6fcdbd78ea23934af06f4f9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - onError polish: `collectMetrics` and `attachDurableMetrics` count `run.routed` / `run.unrouted` (`runs.routed`, `runs.unrouted`, `routedByCode`, Prometheus `durable_runs_routed_total{code}`), and the OTel bridge records them as span events. The dashboard shows a failure's `code` and `details`. The boot warning for an unserved onError route rechecks after 30s. A retry drops the run's `onError:<code>` tag. The Lucid store's `listCheckpointsByNamePrefix` escapes `_` / `%`, like its `listSignalWaiters` already did.

## 0.7.0

### Minor Changes

- [#320](https://github.com/DavideCarvalho/adonis-agora-durable/pull/320) [`27579ca`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/27579ca668c419ac0cc67686da7e7ed2400d37f1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `ctx.all` costs O(N) for a fan of N children, sends wide fans in batches, can cap how many children run at once, and folds a settled fan into one checkpoint
  
  Previously every settled child could wake the parent, and each wake replayed the whole fan: the parent re-registered a waiter (`putSignalWaiter`), took any buffered completion (`takeBufferedSignal`) and looked up the run (`getRun`) for every child still out. In the in-memory store, a 200-child fan whose children settle one at a time went from 22 parent replays, 1,142 `putSignalWaiter`, 1,163 `takeBufferedSignal` and 1,587 `getRun` calls to 1 replay, 0, 0 and 603. A settled 1,000-child fan now leaves the parent 1 checkpoint row instead of 1,000.
  
  - **Join barrier.** A settling child no longer wakes the parent while siblings in the same fan still have waiters. The last child to settle wakes it. A failed child of a `failFast` fan still wakes it immediately.
  - **Batched dispatch.** The fan is registered 500 children at a time through the new `StateStore.registerChildWaits`, which writes the waiters and the `running` placeholders in one transaction. Its existing checkpoints are read with one prefix query instead of one lookup per child, and the first dispatch no longer looks up each child's run or buffered completion. A child that already ran to completion under its fan id is still delivered: the deferred start that finds it settled re-delivers its completion to the waiter. Sending a 1,200-child fan takes 3 store writes and 1 read from the parent.
  - **`concurrency` option.** `ctx.all(wf, inputs, { concurrency: 1000 })` keeps at most 1,000 children running. They go out in waves of `floor(concurrency / 2)`, two waves at a time (an odd limit runs one child under it), and the parent sends the next wave as soon as one settles. Wave children carry the wave in their id (`<runId>.all.<firstSeq>.w<k>.<i>`). A limit at or above the fan size keeps the unbounded ids. A non-positive or fractional limit fails the run.
  - **Folding settled fans.** Once a fan of 100+ children (or one wave of it) settles with every child successful, its per-child checkpoints are replaced, atomically, by one `fan:<child id base>` checkpoint holding the outputs in order, through the new `StateStore.compactCheckpoints`. Every later turn of the parent then loads one row for the fan instead of one per child. Replay expands the folded checkpoint back in memory; `getRunChildren`, cancel cascades, `deleteRun` and `purgeRuns` still reach every child; and runs written before the upgrade replay unchanged. A group with a failed child stays unfolded so `requeue` can retry it, and a fan under 100 children keeps per-child checkpoints for the dashboard.
  - **No waiter re-registration on replay.** A child's running placeholder is only written with or after its waiter, so neither `ctx.all` nor `ctx.child` re-puts it on replay. `requeue` (the dashboard retry) now puts the waiter itself when it turns a failed child back into a `running` placeholder. If a successful `~retry~` of that child is already buffered, `requeue` settles the checkpoint with it directly.
  - **Lost-wake re-drive.** A wake that finds the parent's lease held is dropped. If a `ctx.all` fan or wave, or a `ctx.child`, settled during such a turn, the parent re-drives itself once the turn releases the lease, instead of waiting for the `reconcileMs` sweep.
  - **Run-scoped waiter reads.** `getRunChildren` (and the cancel, delete and purge walks built on it) and `engine.listSignalWaitersByRunIds` read through `listSignalWaitersByRunIds` in batches of 500 run ids, backed by the existing `durable_signal_waiters_run_idx` index; only a store without that method scans every waiter.
  - **Dashboard.** A folded group renders as its child-run count (`150 child runs`), and a fan of folded waves is labelled `child runs ×N`, instead of the raw `fan:` checkpoint name.
  - **Telescope.** The current-state gauges and the state breakdown count through the new `engine.countRuns` (a `COUNT` on the Lucid store) instead of listing up to 10,000 runs per status and reporting the length, which capped at 10,000 and read every row. Events of a child run started by `ctx.all`, `ctx.child` or `ctx.startChild` (without a caller-chosen id) carry `parentRunId` on the diagnostics bus, so every child of one parent is one filter away. `parentRunIdOf(runId)` is exported.
  
  New optional `StateStore` methods, implemented by the Lucid and in-memory stores and forwarded by `CodecStateStore`, and covered by the conformance kit: `hasSignalWaiter(runId, tokenPrefix)`, `registerChildWaits(entries)` and `compactCheckpoints(runId, fromSeq, toSeq, into)`. A custom store without them keeps working: without `hasSignalWaiter` the parent replays once per settled child, without `registerChildWaits` the waiters and placeholders are written one by one, and without `compactCheckpoints` settled fans are not folded. No schema change: the Lucid store's `run_id` index on `durable_signal_waiters` already exists.
  
  A `failFast` fan's `parallelGroup` is now `all:<seq>:failFast` (it was `all:<seq>`), which is how the barrier knows to wake on the first failure. A `failFast` run already suspended before the upgrade is treated as `waitAll` by the barrier: it still throws its `GatherError`, but only once the whole fan has settled.

## 0.6.0

### Minor Changes

- [#301](https://github.com/DavideCarvalho/adonis-agora-durable/pull/301) [`96f9921`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/96f99219266c411820e1f1130fd4878385c6719f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Drop Node 20, which reached end-of-life on 2026-04-30, and Node 22, which AdonisJS 7 does not support (it requires Node >=24): `engines.node` is now `>=24`. The supported Node lines are 24 and 26, and CI runs the test suite on each of them.

## 0.5.0

### Minor Changes

- [#140](https://github.com/DavideCarvalho/adonis-agora-durable/pull/140) [`5c57004`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5c570047165530c6b7bbe4c868d747e4405da49d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **Breaking:** run listings are paged with `page`/`size` instead of `limit`/`offset`, and paging is now 1-BASED.
  
  Every `@adonis-agora/*` library now exposes the same offset-pagination interface as `@adonis-agora/filter` (`FilterInput.page`/`.size`, resolved to its `ResolvedPagination { page, size }`): a **1-based** page number defaulting to `1`, and a page size. One query-string builder, one mental model, whether the listing behind it is a Lucid model or this engine's run store. Defaults and caps are unchanged — the dashboard listing still defaults to 50 rows and still caps at 200; only the spelling and the base moved.
  
  The 0-based offset has not disappeared, it has become internal: `runPageWindow(query)` (newly exported) resolves a `RunQuery`'s `page`/`size` into the `{ limit, offset }` a store actually spends, and it is the one place that arithmetic lives. Custom `StateStore` implementations should call it rather than compute an offset by hand; the conformance kit asserts the resulting semantics (notably that **no `size` means no bound** — a store must not invent a default window).
  
  What changed, concretely:
  
  - `RunQuery.limit`/`.offset` → `RunQuery.page`/`.size`. This is also the cross-pod wire shape, so a `listRuns` gateway request between a proxy pod and a store pod carries `size` where it carried `limit` (the golden wire fixtures moved with it — polyglot SDKs asserting those bytes need the same rename).
  - `GET /durable/api/runs` parses `?page=&size=` and answers `{ runs, meta: { page, size, count }, statuses }`. The pagination envelope key is **`meta`** — the name AdonisJS/Lucid's own `.paginate()` uses, and where `@adonis-agora/filter`'s offset path lands, so every `@adonis-agora/*` listing spells it the same (it also spares you `body.page.page`). It replaces the previous `limit`/`offset` echo; read the window off `body.meta`. `limit`/`offset` query params are now ignored like any other unknown flat param, so a stale client gets an unpaged first page rather than a `400`.
  - The console's client (`durableClient.runsPage`, `RunPageOptions`, `runQueryString`) sends `page`/`size` and pages the runs list 1-based; `RunsPage` carries that window as `.meta`.
  
  Deliberately NOT renamed: `GET /durable/api/runs/values` keeps `limit`/`offset`. That endpoint is filter's own group-by-count aggregation (`groupByCount[limit]`/`groupByCount[offset]`, `GroupByCountFromRequestOptions`), not a run listing — `limit`/`offset` IS the aligned spelling there, and respelling it would diverge from the lib rather than match it. The ace `durable:runs --limit` flag also keeps its name: it is a row cap with no page companion, and it maps to `size` internally.
  
  Migration — the offset you were sending is `(page - 1) * size`:
  
  ```ts
  // before
  await engine.listRuns({ workflow: 'checkout', limit: 25, offset: 50 })
  // after — third page of 25
  await engine.listRuns({ workflow: 'checkout', page: 3, size: 25 })
  ```
  
  ```
  # before
  GET /durable/api/runs?status=failed&limit=25&offset=50
  # after
  GET /durable/api/runs?status=failed&page=3&size=25
  ```
  
  ```ts
  // reading the window back off a /runs response
  - const { limit, offset } = body.page
  + const { page, size, count } = body.meta
  ```
  
  ```ts
  // a store adapter's listRuns
  - if (query.limit !== undefined) q.limit(query.limit)
  - if (query.offset !== undefined) q.offset(query.offset)
  + const { limit, offset } = runPageWindow(query)
  + if (limit !== undefined) q.limit(limit)
  + if (offset > 0) q.offset(offset)
  ```

## 0.4.0

### Minor Changes

- [#115](https://github.com/DavideCarvalho/adonis-agora-durable/pull/115) [`19fcf54`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19fcf5447f5112e51a4c2c701503c691c9f23aff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ganha o painel de compat e uma UX honesta para ações em massa. A aba `compat` no painel de workers renderiza o `GET /api/compat` (negociação de protocolo/capability por grupo, com o motivo exato de cada pod incompatível, e os runs `blocked` com suas razões — clicáveis para o detalhe); `blocked` vira status de primeira classe (chip próprio no header e badge própria, em vez de cair no genérico "no-worker"). Ações em massa passam a confirmar antes (diálogo nomeando a ação e o filtro atual), reportar o `{ matched, applied }` do servidor num toast, e avisar quando `matched` bateu o teto de 500 do servidor ("rode de novo para continuar"); em topologia `tenant`, os botões Fix & replay e Continue desabilitam com o motivo (o gateway responde 404 para ambos). Os chips de status do header viram filtro SERVER-side na listagem (contados via `/runs/values?field=status`), então a lista e o filtro do bulk nunca divergem; entra o value picker de `workflow` ao lado dos de tag/tenant/atributos, uma busca por run id no header (`GET /runs/:id`, com "no run with that id" no 404) e um menu de sessão com o link de Logout. `cancelling` sai da união de status do cliente e dos chips — o engine nunca o emite.

- [#115](https://github.com/DavideCarvalho/adonis-agora-durable/pull/115) [`19fcf54`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19fcf5447f5112e51a4c2c701503c691c9f23aff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ganha a aba de Schedules e as ações human-in-the-loop no detalhe do run. A nova view `schedules` no header renderiza o `GET /api/schedules` como tabela (key, workflow, cadência — a expressão cron verbatim ou o `everyMs` humanizado —, timezone, próximo disparo relativo, e o status do run da janela atual, clicável para o detalhe), com badge de `paused` que nomeia o override de runtime quando `pausedAtRuntime`; cada linha tem Pause/Resume (`POST /schedules/:key/pause|resume`) e "Run now" (`POST /schedules/:key/trigger`, navegando direto para o run disparado). Um run `suspended` esperando algo externo ganha o painel de ação: "Deliver signal" abre um diálogo com o token pré-preenchido e payload JSON opcional (validado antes de enviar; vazio entrega `undefined`), e o 409 do servidor vira a lista `waitingOn` como tokens selecionáveis em vez de beco sem saída; um wait de update (`update:<runId>:<name>`) vira "Send update" (`POST /runs/:id/update/:name`, com a razão do 422 do validator inline) e um wait de task (`task:<runId>:<name>`) vira "Complete task"/"Fail task" (`POST /runs/:id/tasks/:name/complete|fail`). Em topologia `tenant` a aba de schedules não aparece e os verbos desabilitam com o motivo — o gateway responde 404 para todos, mesma convenção do Fix & replay. O cliente ganha `schedules`/`setSchedulePaused`/`triggerSchedule`/`signal`/`update`/`completeTask`/`failTask` e o `DurableActionError` (status + corpo estruturado das recusas), e o preview mock serve os novos endpoints.

## 0.3.0

### Minor Changes

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Filtros do console sobre o `@adonis-agora/filter` no estilo unificado: a listagem, os pickers e o bulk falam o envelope `filter[...]` construído com as classes do `filter-client` (`new FilterQueryBuilder()`, pickers via `.groupByCount()`), e o servidor os serve com a classe `RunFilter` (`BaseFilter<RunQueryDraft>`, um método por chave) — listagem via `applyCustomFilter`, valores via `groupByCountFromRequest` com o adapter do console. A grafia plana (`?tag=&attr=key:op:value`) continua valendo pelo mesmo pipeline; atributos viajam opacos (`filter[attr]=key:op:value`) porque as chaves são dinâmicas. Filtro estruturado recusado responde `400` em vez de alargar em silêncio. Requer `@adonis-agora/filter@0.9.0` e `@adonis-agora/filter-client@0.3.0`.

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console passa a filtrar por selects com autocomplete e texto: os filtros de tag, tenant e atributos do dashboard viram value pickers — listam o que os runs realmente contêm (contados no servidor, com busca e paginação), aceitam vários valores por eixo e aceitam valor digitado. Inclui o endpoint `GET /runs/values`, filtros multi-valor em `RunQuery` (`workflows`/`tags`/`namespaces`, operador `in` nos atributos) e a enumeração `runValueFacets` nos stores Lucid e in-memory — o mesmo comportamento do console do nestjs-durable.

## 0.2.4

### Patch Changes

- [#84](https://github.com/DavideCarvalho/adonis-agora-durable/pull/84) [`5f8c6bd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5f8c6bd7dbd9e9afd723ce5dd0a0f29a706059b2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Dashboard: every API request 404 under a nonce CSP — fixed.
  
  The provider used to hand the SPA its mount/API base as an inline `<script>` setting
  `window.__DURABLE_BASE__`/`__DURABLE_API__`. A host with `script-src 'self' 'nonce-…'`
  (`@adonisjs/shield`'s `@nonce`, the recommended setup) drops that script silently; the SPA then fell
  back to `/durable/api`, and on any other mount path every request from a console that rendered
  perfectly well answered 404. The config now travels as a `<script type="application/json">` data
  block, which is never executed and so cannot be refused. Nothing to change on the host; the globals
  are still honoured as a fallback for tests and hand-embedding.

## 0.2.3

### Patch Changes

- [#82](https://github.com/DavideCarvalho/adonis-agora-durable/pull/82) [`fd47f0f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fd47f0f042f92872c5bf928efe8aaaedd3c2a604) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Dashboard rebuilt on Tailwind 4, React 19 and Vite 8 — same tokens and layout; opacity
  modifiers now resolve through `color-mix` instead of the old colour-function trick.

## 0.2.2

### Patch Changes

- [#77](https://github.com/DavideCarvalho/adonis-agora-durable/pull/77) [`f69eeb7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f69eeb73f1b9474d9ee96cc4dbfbd03dbb77dff5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix the console's run list drifting out of alignment as new runs arrive

  The run list's virtualiser cached row heights under its default key, the array index, while React
  reconciled the rows by `run.id`. The list `key` already remounts on a filter change, but the live poll
  reorders it in place — a newly started run arriving at the top pushes every existing row down an index
  with no remount at all — and a reused row is never re-measured. Each index therefore kept the height of
  whoever sat there before, putting every row offset and the scroll track's total height out by the
  difference, so rows gradually overlapped or left gaps as runs came in.

  The size and element caches are now keyed by `run.id`, so a measurement follows the row it belongs to.

- [#78](https://github.com/DavideCarvalho/adonis-agora-durable/pull/78) [`bb587ec`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/bb587ec36d9bf0742b72eb74abd653fe349dd9ea) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Add TanStack Intent AI-agent skills

  Ships seven `SKILL.md` agent skills co-located with their packages and published in the npm tarballs via a new `"skills/"` entry in each package's `files` array:

  - `packages/adonis/skills/` — durable-setup, durable-workflows, durable-determinism, durable-transports-stores, durable-reliability, durable-cluster
  - `packages/dashboard/skills/` — durable-observability

  Each package also gains the `tanstack-intent` keyword and a devDependency on `@tanstack/intent`. Discovery artifacts (`_artifacts/domain_map.yaml`, `skill_spec.md`, `skill_tree.yaml`) live at the repo root, and `.github/workflows/check-skills.yml` validates skills on PRs.

## 0.2.1

### Patch Changes

- [#64](https://github.com/DavideCarvalho/adonis-agora-durable/pull/64) [`81bc949`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/81bc949c007dd691aec1a361615e629ec6925841) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix "Cancel + Undo" in the dashboard silently performing a plain cancel.

  The console sends `POST /api/runs/:id/cancel?compensate=true` on the query string with no request body, but the handler read `compensate` from the JSON body only. The flag was therefore dropped on every cancel issued from the console: the request answered `200`, the UI reported success, and **the saga compensations never ran**. An operator who clicked a button labelled "Cancel and run saga compensations (undo completed steps in reverse)" was told it worked while completed steps were left in place — a wrong answer delivered silently, which is worse than a failed request.

  `cancelRun` and `bulkAction` now read the flag from either channel. An explicit body value still wins, so every existing body-based caller behaves exactly as before and the query string is purely additive.

  The coercion is an allowlist rather than a truthiness test — `?compensate=false` and `?compensate=0` mean **no**, where `Boolean(raw)` would have read both as yes and run an undo nobody asked for. Accepted: `true`/`1`/`yes`/`on` (and a bare `?compensate`) for yes, `false`/`0`/`no`/`off` for no, case- and whitespace-insensitive. An unrecognised value is now a `400` instead of falling back to a default the caller did not choose; previously `bulk` read any non-`'true'` value as no.

  Also on the client: `durableClient.bulk(...)` accepts `compensate`, so the bulk endpoint's documented `?compensate=true` is reachable from the SPA client at all — it previously had no way to send it.

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Declare `engines.node` as a supported RANGE again, and stop Renovate from re-pinning it.

  All three packages shipped an exact runtime string (`"node": "v22.23.2"` / `"node": "v26.7.0"`) instead of a range. `engines.node` states which runtimes a package supports, so an exact value warns on every consumer install on any other Node and fails hard under `engine-strict`. The values were rewritten by Renovate's global `rangeStrategy: "pin"`, so `renovate.json` now disables updates for the `engines` dep type — otherwise the fix is undone on the next cycle.

## 0.2.0

### Minor Changes

- [`1aace98`](https://github.com/DavideCarvalho/adonis-durable/commit/1aace980b3294c52090e7affe0233917cf0aa118) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New React SPA dashboard, with the API surface it needs

  The dashboard is now a proper `@adonis-agora/durable-dashboard` React + Vite + Tailwind SPA (run list
  with virtualization/infinite-scroll pagination, step timeline, workflow topology graph via
  `@xyflow/react`, fix-and-replay, bulk retry/cancel, breakpoint continue, live worker heartbeats), served
  by `@adonis-agora/durable`'s existing `dashboard_provider`. The original hand-rolled
  `assets/dashboard.html` stays mounted at `<path>/legacy` for backward compatibility — nothing already
  depending on it breaks.

  New backend endpoints back the SPA, mirroring `@dudousxd/nestjs-durable-dashboard`'s
  `DurableApiController`:

  - `GET  /api/workers` — full per-group worker health (every live worker's heartbeat, not just a count)
  - `GET  /api/topology` — this deployment's durable role, for the header badge
  - `POST /api/runs/:id/retry-with-input` — fix-and-replay: a fresh linked run with corrected input
  - `POST /api/runs/:id/continue` — resume a run paused at a `ctx.breakpoint()`
  - `POST /api/bulk/:action` (`retry`|`cancel`) — apply an action to every run matching the list filter
  - `GET  /api/runs/:id/stream` — SSE live-tail of one run's lifecycle events
  - `GET  /api/runs` now also filters by `namespace` and repeatable `attr=key:op:value` search-attribute
    predicates

  `dashboardAuth` gains a second, additive auth mode: alongside the existing `login` hook (Mode B —
  built-in login page), a host app can now configure a `session` hook (Mode A) that validates the host's
  OWN auth off the raw request, for an "open the console from your app" button. Either or both may be
  configured; only one is required. `DashboardAuthOptions.login` is now optional (was previously
  required) to make room for `session`-only setups — existing configs with `login` keep working
  unchanged.
