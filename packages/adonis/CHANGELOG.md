# @adonis-agora/durable

## 1.9.1

### Patch Changes

- [#770](https://github.com/DavideCarvalho/adonis-agora-durable/pull/770) [`19df579`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19df579c905fab53f83de1d42b45ba61c7d363bb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Accept `@adonisjs/queue` 0.8 as a peer. Versions 0.6 and 0.7 still work.

## 1.9.0

### Minor Changes

- Faster engine, with nothing to change in your app.
  
  - **A dispatched step costs two commits instead of four**, and under load the writes of many runs share a commit. In our benches a busy engine finishes 2.8x more workflows per second on Postgres, 2.5x on MySQL and 1.3x on SQLite. Tables that miss a column added in a later release keep the separate writes.
  - **Turns make fewer round trips to the database**, and the engine uses less CPU per workflow.
  - **`ctx.sleep` and other timers wake within milliseconds** of their due time, instead of on the next poll. `timerWakeHorizonMs` sets how far ahead this applies (default 5 minutes, `0` turns it off).
  - **`wakeups: 'push'` (Postgres, opt-in)** uses `LISTEN/NOTIFY` so a run started in another process is picked up in milliseconds. An idle worker then polls every 30 seconds.
  - **`trackStepStart: { afterMs }`** writes the `running` marker only for local steps slower than `afterMs`.
  
  Also fixed: reloading the config of a `node ace durable:work` process left its new transport without consumers, so the worker stopped taking work.
  
  What you may notice: a dispatched step is sent right after its run is parked, and a run waiting on a step shows a `wakeAt` at most one lease away. See the upgrade notes in the troubleshooting page.

## 1.8.0

### Minor Changes

- [#727](https://github.com/DavideCarvalho/adonis-agora-durable/pull/727) [`1b62649`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/1b62649ba0ecec552e195498218473149bfd43a5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Support `configProvider` resolution and live config reload on the main singleton (`reload(nextConfig?)`), with validation, atomic swap, rollback to the previous config on failure, and boot-only field guards.

## 1.7.0

### Minor Changes

- [#716](https://github.com/DavideCarvalho/adonis-agora-durable/pull/716) [`8220e7f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8220e7f8f841996d3cd895f18cca543249a89de6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `singleton.limit` accepts a function, `(key, input) => number | Promise<number>`, resolved on every admission attempt (each gated run's retry, each start's `maxQueueDepth` check, each release's wake). A singleton queue can then follow something that changes, like the free slots of a pool of machines or a tenant's plan, with no restart. The function must answer a non-negative integer. Stores are unchanged: `tryAdmitSingleton` receives the resolved number. `resolveSingletonLimit` is exported.

- [#717](https://github.com/DavideCarvalho/adonis-agora-durable/pull/717) [`15679ba`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/15679bac7596b13b2856353fe263039ff3eb1ef9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Singleton queue controls and visibility:
  
  - `singleton.limit` may be `0` (static or answered by a dynamic limit): no new run is admitted until it grows, and holders keep their slots. A pool scaled down to zero machines can now say so. `singletonAdmissionTags` accepts `0`.
  - `singleton.maxQueueDepth` accepts a function, `(key, input) => number | Promise<number>`, resolved on each start (`resolveSingletonQueueDepth` is exported).
  - `engine.singletonQueue(workflow, key)` reports a key's holders, waiters, the oldest waiter with how long it has waited, and the limit.
  - New engine event `singleton.admitted` (key in `name`, wait in `queueMs`) when a waiting run takes a slot, counted by `collectMetrics` (`durable_singleton_admitted_total`, `durable_singleton_wait_ms_sum`) and `attachDurableMetrics` (`singletonWaitMs`), and tagged `singleton:<key>` by the Telescope watcher.

## 1.6.1

### Patch Changes

- [#712](https://github.com/DavideCarvalho/adonis-agora-durable/pull/712) [`3a6edcf`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3a6edcf9ca138758932eb22d2c6bb50e2aef7146) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - chore(deps): refresh dependency versions within patch/minor ranges.

## 1.6.0

### Minor Changes

- [#646](https://github.com/DavideCarvalho/adonis-agora-durable/pull/646) [`ff08f3d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ff08f3dec7cd8469a8e4e6899ff3ba863e102ba4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Recover a remote step whose job was lost, safely and by default: the lost-step recovery (`lostStepRecoveryMs`, 10 minutes).
  
  A remote step with no `timeoutMs` whose job a broker loses (a Redis eviction under `maxmemory`, a flush, a worker killed after its job was dropped) used to stay `pending` until someone re-drove it by hand, and an `overlap: 'skip'` schedule stopped firing meanwhile. Re-dispatching on silence alone was not safe, because a long step that never calls `log.heartbeat()` looks exactly like a lost one. So:
  
  - **Workers beat automatically while a step runs.** The engine asks for it on every durably-suspended step (`RemoteTask.livenessBeatMs`, every 15 s at the default window), and the shared step runner sends a step-scoped heartbeat marked `liveness` on its own timer, whatever the handler's code does. The `bullmq`, `queue` and `db` transports and the thin `WorkerRuntime` all get it, and their workers advertise it on their registry status (`stepLiveness: true`). A liveness beat carries no progress and never erases the last `log.heartbeat(progress)` (a store's `recordStepHeartbeat` now keeps the stored progress when a beat has none), is persisted at most once a minute per step, and never rearms a `timeoutMs` window, which is not asked for them. An older worker ignores the field and sends none.
  - **A silent step is re-dispatched only with evidence nobody runs it.** Same `stepId`, the next attempt, bounded by `remoteRedispatchMax`, when it has had no heartbeat for the window, every live worker of its group sends liveness beats, and the broker no longer holds the job: the new optional `Transport.inspectDispatch()` (`bullmq` looks the job up in Redis by its dispatch-key id, `db` its task row; `queue` and in-process transports cannot tell). The engine also waits out a two-minute boot grace. Without that evidence (an older or Python worker live on the group, a `queue` transport) nothing is re-dispatched: it logs why, once per attempt, and the step stays in `durable:runs --stale` / `onStalled`. A recovery is logged with its run, step, evidence and silence, and recorded on the step's event trail.
  - The recovery runs inside the run's replay under the run lease, so two engine replicas re-dispatch a step once, and a late result of the lost attempt is dropped by the conditional settle. Steps must be idempotent on their `stepId`, as for any re-delivery.
  
  `lostStepRecoveryMs: 0` turns it off. `remoteRedispatchMs`, when set, replaces it with its silence-only lease, which liveness beats now renew. `durable:work` prints the setting at boot, and `node ace agora:doctor` reports it (`durable.lost-step-recovery`).

## 1.5.2

### Patch Changes

- [#644](https://github.com/DavideCarvalho/adonis-agora-durable/pull/644) [`c5f3cd0`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5f3cd069e9b7e87fe02637bca50f399fadf00c3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix the boot warning `messages: could not make sure the crypto key "durable-message-keys" exists in partition  (crypto: the token names no partition)` on a durable control plane whose `@adonis-agora/crypto` is a control plane too (the Agora Hub). Such a crypto control plane has no app of its own (partition `''`, which crypto refuses), so the key was checked in the wrong place, and turning `messages: { seal: true }` on would have failed every sealed message the same way.
  
  - The key is no longer touched at boot. It is looked up, and created when missing, on the control plane's first key request (its first sealed message, the first sealed message it opens, or the first tenant asking for its key). With sealing off and no tenant asking, durable makes no crypto call and logs no warning. Every transport of the control plane shares the answer.
  - On a crypto control plane the key lives in the partition `_durable` (the boot line says `partition _durable`). A leading `_` is never an authkit partition, so no tenant token can address it. A standalone crypto app keeps its own partition, and a crypto tenant its token's.
  - If crypto still cannot give the key, that first request falls back to HKDF over the control plane's `APP_KEY` with one warning naming the reason and the command to create it. Without an `APP_KEY` either, the sealed message fails and the next request tries crypto again.

## 1.5.1

### Patch Changes

- [#642](https://github.com/DavideCarvalho/adonis-agora-durable/pull/642) [`6d44619`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6d44619779291cfd5a0e127feab2d34be7c81177) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console protection badges: the messages badge also reads in amber when a sealing transport still accepts plain messages (`acceptPlain`), the tone comes from the modes instead of the label, `encryptedAtRest.step` no longer lists heartbeat progress (the console never shows it), the OpenAPI contract documents `encryptedAtRest` and `redactedFields`, and the transport pool's `members` returns a copy.

## 1.5.0

### Minor Changes

- [#638](https://github.com/DavideCarvalho/adonis-agora-durable/pull/638) [`caaaaed`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/caaaaedfe9d53c99811549662feb1d65eb96b25e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console shows how the app it serves protects run data.
  
  **Header badges.** `Messages: sealed (tenant key)` / `sealed (app key)` / `sealed (crypto)` / `signed only (secret)` / `plain`, read from the sealer each broker transport (pool members included) and the control plane actually run with; several transports name the weakest mode, each one in the tooltip. `Store: encrypted (input/output)` / `encrypted (extended)` / `plain`, from a `CodecStateStore` and its `coverage`. `Redacted` while a `redact` hook is configured. Each tooltip explains the mode and links to its docs; plain broker messages read in amber.
  
  **Run detail.** A lock on each field the store encrypts at rest ("Encrypted at rest; the console shows it decrypted"), and "hidden by redact" on each field a `redact` hook changed or removed. `GET /api/runs/:id` adds `encryptedAtRest: { run, step }`, and `redactedFields` (names only) on the run and on each step a hook changed.
  
  **API.** `GET /api/topology` adds `protection: { messages: [{ transport, mode, acceptPlain }], store?: { codec, coverage }, redact: { run, checkpoint } }`: names and modes only, never a key, key id, secret, token or ciphertext. The federated console asks each app for its own (a new read-only `protection` console command); an app on an older version sends none and shows no badge. New: `engine.protection()`, `CodecStateStore#coverage`, `RedisControlPlane#messageSealer`, and the `AT_REST_COVERAGE` marker for a codec decorator of your own.

## 1.4.0

### Minor Changes

- [#640](https://github.com/DavideCarvalho/adonis-agora-durable/pull/640) [`ff3540e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ff3540e55476545f9d6da95644b74e671025d54e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Build pinned transports on demand. A step can pin any key of `transports` in `config/durable.ts` with `ctx.step(step, input, { transport })` (or `ctx.all` over a step) without listing it in `transportPool`: a transport not built at boot is built the first time a step pins it, with the treatment a pool member gets (consumer deferral in a console process, the namespace, result and heartbeat consumption, reply routing, close on shutdown, the live-group scan for convention workflows), and it joins the pool after `transport` and `transportPool`, so unpinned failover is unchanged. Concurrent first uses share one build; a failed build fails that step with its error and is retried on the next pin. A pin to a name not in `transports` still fails, now naming the configured transports.
  
  `transportPool` keeps its meaning: transports built at boot, used for failover in order.
  
  A step pinned to a transport built on demand records it on its `pending` checkpoint (new nullable `transport` column of `durable_step_checkpoints`, with a `(transport, status)` index; `DURABLE_SCHEMA_REVISION` is now 9 and `autoSchema` adds both at the next boot, or add a migration that calls `createDurableTables`). At boot the engine builds every transport a pending step still names, so results dispatched on it before a restart are still consumed. Custom stores opt in with the optional `StateStore.listPendingTransports`; without it, list the transport in `transportPool`. The boot log and `node ace agora:doctor` (`durable.transports`) show which transports are built at boot and which on demand. Hand-built engines get the same with the new `onDemandTransports` option and `engine.buildPendingTransports()`.
  
  Steps from `app/steps` (and `engine.handle`) are still served only on the primary transport.

## 1.3.1

### Patch Changes

- [#637](https://github.com/DavideCarvalho/adonis-agora-durable/pull/637) [`90a6e8c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/90a6e8c3a977eb5cf2d46de15b7a3c69218af5bd) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Close the replay risk of the 1.3.0 message-key handshake.
  
  - **Single use.** Every `messageKey` request carries a fresh nonce and its timestamp. The control plane remembers the pair (token, nonce), and the token itself (its JWT `jti`, else a hash) for the token's remaining lifetime. They live in a store every replica shares: Redis `SET NX PX` on `bullmq`, the worker-keys table on `db` and on `queue` with database worker keys. Other setups keep them per process, with a warning. A replayed request, or a second key request with the same token, is refused and logged once per partition as a possible replay. A pod refused this way asks again with a fresh token.
  - **Over HTTPS when the pod can.** A pod that knows the control plane's URL asks for its key at `POST <url>/__durable/message-key`, with its token as a bearer, so the token never crosses the broker for this. The URL comes from `tenant.url`, or from what authkit-client knows of `urn:agora:durable`. Plain `http` is allowed only for localhost. If that route can't be used, the pod falls back to the broker and says so. The boot line and the doctor say which path is used. With shield's CSRF on, add `/__durable/message-key` to `exceptRoutes`.
  - **What remains over the broker (documented).** Someone reading the broker who uses a pod's token first gets that tenant's key. The pod's own request is then refused and logged, so the attack is detected but not prevented. Short-lived tokens and the HTTPS path close it.

## 1.3.0

### Minor Changes

- [#636](https://github.com/DavideCarvalho/adonis-agora-durable/pull/636) [`79c9f43`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/79c9f430b4de3dd6ed622339cec80bc2b1cf5ac6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Between tenant apps and their durable control plane, the control plane now owns the message keys. Tenants need nothing beyond what tenant topology already requires: no `@adonis-agora/crypto` and no grant.
  
  - **One key per tenant partition**, derived by the control plane from its own secret. With `@adonis-agora/crypto` in the control plane's app, that secret is the HMAC key `durable-message-keys` in its partition. Crypto can be embedded in the Hub or be a separate crypto app the control plane is a tenant of. The key is created at boot when allowed; otherwise the boot line gives the create command and the grant `crypto:hmac:durable-message-keys`. Without crypto, the secret is HKDF over the control plane's `APP_KEY`, and the doctor notes it.
  - **Key delivery.** A pod asks for its key with a `messageKey` run request. The request carries its tenant token and an ephemeral X25519 public key. The control plane needs `verifyTenant` and answers only for the partition the token verifies to, only to a fresh request. It returns the key sealed to that public key (ECDH-ES + HKDF-SHA256 + AES-256-GCM). The key stays in memory and never reaches the broker in clear.
  - **What it covers.** All tenant ↔ control-plane messages use it, with a `kid` in every message. App A starting a workflow whose step runs on app B is re-sealed by the control plane with B's key. When the control plane rotates, the kid changes and pods ask again. Messages sealed under the previous kid still open.
  - **Replaces 1.2's crypto-per-tenant path.** This replaces 1.2's `@adonis-agora/crypto` key `durable-messages` in each tenant's partition. If you turned `seal: true` on between tenants and their control plane on 1.2.x, upgrade both sides together, or turn it off during the upgrade.
  - **Two apps sharing a transport directly (no control plane).** A message from the other app's `APP_KEY` is refused, and the warning names the fix: a shared `messages: { secret }` or `messages: { crypto: { cipher } }`.
  
  Same rollout as 1.2.1. Receivers understand these messages from this version; sealing stays off until `messages: { seal: true }`.

## 1.2.1

### Patch Changes

- [#635](https://github.com/DavideCarvalho/adonis-agora-durable/pull/635) [`42b161d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/42b161d1e24d5f92d95ca4431e92a87e0c861e12) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Revert 1.2.0's sealed-by-default: messages are sent plain again unless sealing is turned on, and every process opens sealed messages.
  
  **Why.** 1.2.0 sealed broker messages by default. A process on 1.1 or earlier cannot read a sealed message: a sealed step task reaching a 1.1 worker ran its handler with `input` `undefined`, and the result was taken as the step's. That was checked against the published 1.1.1. A rolling upgrade from 1.1 to 1.2.0 could therefore run steps with no input and silently corrupt runs.
  
  **Now (the standard two-step rollout).**
  
  1. Upgrade every process to 1.2.1 or later. Messages are still sent plain, so a 1.1 worker runs its tasks with their real input and a 1.1 engine reads results. A test against the published 1.1.1 proves it. Every 1.2.1 process already opens sealed messages (with the app's `APP_KEY`, or `@adonis-agora/crypto` between a tenant and its control plane) and replies in kind.
  2. Turn sealing on: `messages: { seal: true }` in `config/durable.ts` (or `messages: { seal: true }` on one transport / `controlPlanes.redis`). Then, once no older job is queued, `acceptPlain: false`.
  
  An explicit `messages: { secret }` or `messages: { crypto: { cipher } }` on a transport keeps sealing (as in 1.2.0) unless `seal: false` is set. Sealing becomes the default in the next major, when every receiver understands it. `node ace agora:doctor` (`durable.messages`) warns while a transport still sends plain.
  
  Receivers fail safe: a message carrying a seal they cannot open (another key, tampered, an unknown format or version) is refused and never read as plain, so a step handler never runs on it. The step is reported failed (retryable).
  
  If you deployed 1.2.0, upgrade to 1.2.1. It opens what 1.2.0 sealed, so 1.2.0 and 1.2.1 processes can run side by side during the deploy. Any 1.1 process still running next to 1.2.0 should be upgraded too.

## 1.2.0

### Minor Changes

- [#634](https://github.com/DavideCarvalho/adonis-agora-durable/pull/634) [`fc8189b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fc8189be733757f31b8e45731e727560d1f82c8f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Encrypt the messages durable puts on a broker. Every broker transport (`transports.bullmq`, `transports.queue`, `transports.db`) and `controlPlanes.redis` now seal step tasks, results, heartbeats, workflow turns and decisions, live step events, tenant start / run requests, replies and events, and control broadcasts: the data of a run (inputs, outputs, errors, progress, history, signal payloads, tenant tokens, engine events) is encrypted and authenticated with AES-256-GCM, and only the routing fields (run id, step id, handler name, group, attempt) stay in clear, bound into the authentication so a ciphertext cannot be moved into another run, step or message kind.
  
  - **Same app, nothing to configure**: the key is derived from the app's `APP_KEY` (HKDF-SHA256, purpose `agora:durable:messages`). Boot logs `[@adonis-agora/durable] <transport> messages: app key (auto)`.
  - **Tenant ↔ control plane**: sealed with `@adonis-agora/crypto`'s `durable-messages` key in the tenant's partition when crypto is booted on both sides (the control plane with crypto embedded creates the key per tenant).
  - **Options**, on each transport's new `messages` option (the same modes as the other Agora libs' channels): `secret` (HMAC, readable), `crypto: { cipher, key?, owns? }` (explicit key or your own KMS), `crypto: false` / `insecure: true` (plain), `acceptPlain`, and `appKey` for transports built without AdonisJS (default `process.env.APP_KEY`).
  - A refused message is never retried and is logged once per kind and reason; a refused step task does not run and is reported failed (retryable).
  - New `agora:doctor` check `durable.messages`; new docs page "Encrypting messages".
  
  **Behaviour change.** Messages are sealed by default from this version. A process without an `APP_KEY` (or, between a tenant and its control plane, without `@adonis-agora/crypto`) stays plain and warns at boot. Receivers still accept plain messages (`acceptPlain` defaults to `true` in 1.x, logged once per kind, and the doctor warns) so jobs queued before the upgrade keep working, and replies to a plain message go back plain. A process on 1.1 or earlier cannot read a sealed message: a sealed step task reaching a 1.1 worker runs its handler with `input` undefined. Stop old processes before starting new ones, or deploy twice (first with `messages: { insecure: true }` on every transport and the control plane, then without). NestJS and Python workers read plain messages only: keep the transport they share `insecure`. Strict mode (`acceptPlain: false`) becomes the default in the next major.

## 1.1.1

### Patch Changes

- [#622](https://github.com/DavideCarvalho/adonis-agora-durable/pull/622) [`50d60ba`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/50d60ba3ad044fab3b3272a09ec0811ebaeb2392) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A tenant pod now recovers from a refused token. When the control plane answers a run read, control or start with `unauthorized` (an expired or revoked token, or a Hub that restarted with new signing keys), the `ProxyRunGateway` drops the token source's cached token (`reset()`, which authkit-client's `tenantOf(...).token` and `authkitTenantToken(...)` have) and retries the request once with a fresh one; a start keeps its `runId`. `resolveTenantToken` keeps `reset()` from every token form (a function, an object with `get()` and `reset()`/`invalidate()`, a `TenantCredentialsContract` with an optional `reset()`). `node ace configure @adonis-agora/durable --topology=tenant` writes a tenant pod's `config/durable.ts` in the one-line form, with the explicit `tenant` block as a comment.

## 1.1.0

### Minor Changes

- [#616](https://github.com/DavideCarvalho/adonis-agora-durable/pull/616) [`e7a2d0b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e7a2d0b80611475917fb571bb1619b01f64692cb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `topology: 'tenant'` needs no `tenant` block when `@adonis-agora/authkit-client` is booted with its `service` configured: its `authkit.client.tenantOf('urn:agora:durable')` supplies the pod's `partition` and `token`. Detected by shape (no dependency on authkit-client; a version without `tenantOf` counts as absent). Each field set in `tenant` wins, one by one, and `tenant: { auto: false }` turns it off. With neither, a web boot (and `durable:worker`) fails naming both fixes. `agora:doctor`'s `durable.tenant-token` shows where each field came from (`authkit-client (auto)` or `explicit`).

## 1.0.1

### Patch Changes

- [#614](https://github.com/DavideCarvalho/adonis-agora-durable/pull/614) [`12ff682`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/12ff682a45c62cf6b1252c31784c816a82b2be4b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix a failed remote step waiting for the `remoteRedispatchMs` lease instead of its `backoffMs` before it is retried ([#599](https://github.com/DavideCarvalho/adonis-agora-durable/issues/599)). With `remoteRedispatchMs` set, a pending `ctx.step` or `ctx.all` step carries its lost-dispatch lease in `wakeAt`. That lease stayed on the checkpoint when a failed result settled it, and the retry took the lease as its deadline, so a transient failure could delay the run by the whole lease (10 minutes, say) instead of the configured backoff. A result now clears the lease when it settles the step, in the Lucid store (Postgres, MySQL, SQLite), the in-memory store and the engine's fallback for stores without a settle method. The retry also ignores a deadline later than its backoff could reach, so failed steps settled before the upgrade, and custom stores that keep `wakeAt` on settle, retry on their backoff too. `settleCheckpointsIfPending` and `settleResultsIfPending` now clear `wakeAt`, and the store conformance kit checks that they do.

## 1.0.0

### Major Changes

- [#486](https://github.com/DavideCarvalho/adonis-agora-durable/pull/486) [`ab26861`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ab26861edb93aefad8aa949f32913b6d3681c519) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel now persists a new run status, `cancelling`.
  
  `engine.cancel(runId, { compensate: true })` marks the run `cancelling` before it returns, and returns that status. The run keeps it while the saga's compensations run, then becomes `cancelled`. While it is `cancelling`:
  
  - A repeat `cancel()`, with or without `compensate`, returns `cancelling` and leaves the undo alone. Before, a second cancel without `compensate` marked the run `cancelled` and skipped the compensations still running.
  - Crash recovery re-drives it on any instance, so an undo whose pod died is finished elsewhere.
  - It keeps its singleton and concurrency slot, `waitForRun` keeps waiting, `engine.requeue()` returns it unchanged, and an `overlap: 'skip'` schedule doesn't fire over it.
  - The dashboard and the API show it as its own status, with a filter chip.
  
  A failed write of the cancel request now fails `cancel()` instead of being ignored, and leaves the run as it was.
  
  **Breaking:** `RunStatus` has a new member, `cancelling`. Exhaustive `switch`es over `RunStatus` need a case for it. A custom `StateStore` must return `cancelling` runs from `listIncompleteRuns` and `listOrphanedRuns` (the new `RECOVERABLE_RUN_STATUSES` lists them, and the state-store conformance suite checks it), or recovery won't finish a crashed compensating cancel.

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

- [#496](https://github.com/DavideCarvalho/adonis-agora-durable/pull/496) [`2c9839e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2c9839e59321c7de9f113936aac29478a050e818) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Durable is now the transport behind `@adonis-agora/diagnostics`' `transports.durable()`, and its own `@OnDiagnostic` workflow trigger is removed.
  
  - **New `@adonis-agora/durable/diagnostics` subpath.** With `default: 'durable'` in `config/diagnostics.ts`, every diagnostics listener call runs as a run of the internal `durable.diagnostics.listener` workflow, with the id `diag:<event id>:<listener id>`. The same event never runs a listener twice, even when it is handed over twice or from two processes. The listener runs in the `handle` step with the transport's `retries` / `backoff` / `backoffMs` / `backoffMaxMs` / `jitter` (default: 3 attempts, exponential from 1s, at most 30s). A listener the running process does not know fails the run at once with `E_UNKNOWN_DIAGNOSTICS_LISTENER`. In the console the runs carry the origin `@adonis-agora/diagnostics` and the tags `diagnostics`, `lib:<lib>`, `event:<event>` and `listener:<id>`. They are not echoed back onto the bus as `agora:durable:*` events, so a listener on durable events cannot trigger itself. `@adonis-agora/diagnostics` (1.0.0-rc.1 or later) is a new optional peer, used for types only.
  - **Breaking: `@OnDiagnostic`, `DiagnosticsTriggerConfig` and `static on` entries with `source: 'diagnostics'` are removed**, with no alias. A `static on` entry with that source now fails the app's boot. To start a workflow from a diagnostics event, dispatch it from a diagnostics listener (`MyWorkflow.dispatch(event.payload, { runId: \`evt:${event.id}\` })`), or select `transports.durable()` and put the work in the listener. `@OnEvent`, `@OnWorkflowCompleted` and `@OnWorkflowFailed` are unchanged. See the migration guide.

- [#490](https://github.com/DavideCarvalho/adonis-agora-durable/pull/490) [`89e0305`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/89e030531c92be31657ba10519ff033b330bcbbe) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel no longer writes or reads a buffered `cancel:<runId>` marker. The persisted `cancelling` status is the durable intent: a turn picks it up at start, and a turn already running on another pod when the cancel lands finds it at its settle (the status check no longer matches) and runs the saga undo there, on every exit (return, throw, continue-as-new, suspend). Every turn exit saves a buffered-signal read and re-write.
  
  Upgrade note: stop pre-1.0 engines before or while deploying 1.0. They rely on the marker 1.0 no longer writes, so while one of them still executes a run, a compensating cancel issued from a 1.0 pod can wait for crash recovery before its undo runs.

- [#522](https://github.com/DavideCarvalho/adonis-agora-durable/pull/522) [`74d8fed`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/74d8fed9ebf899abd568331d73471eafcba0a8a0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Everything the durable console does is now an ace command, running the console's own handlers (same validation, tenant scope, redaction and audit). New: `durable:runs:show`, `durable:runs:fan`, `durable:runs:values`, `durable:runs:event`, `durable:runs:replay`, `durable:runs:redispatch`, `durable:runs:cancel`, `durable:runs:continue`, `durable:runs:signal`, `durable:runs:update`, `durable:runs:bulk`, `durable:tasks:complete`, `durable:tasks:fail`, `durable:schedules`, `durable:schedules:pause`, `durable:schedules:resume`, `durable:schedules:trigger`, `durable:workers`, `durable:health` and `durable:workflows:lifecycle`. Lists and shows take `--json`; every command takes `--tenant` when tenancy is on; cancel, redispatch, task fail and bulk ask for confirmation unless `--force` (and refuse without a terminal), bulk has `--dry-run`. Actions are recorded through the console's `audit` hook with the actor `cli:<os user>` and the method `CLI`.
  
  Breaking: `durable:retry` is renamed `durable:runs:retry` (no alias). `durable:runs` reads through the console's `GET /runs`: it takes the console's filters (`--status` and `--workflow` accept several values, plus `--tag`, `--namespace`, `--origin`, `--attr`, `--created-after`, `--created-before`) and pages with `--page` / `--size` instead of `--limit`; bare `--stale` now parses. `durable:lifecycle:republish --run` goes through the console's republish route, so an unsettled run is refused. New `engine.flushControl()` waits for schedule pauses to reach the control plane.

- [#519](https://github.com/DavideCarvalho/adonis-agora-durable/pull/519) [`b0675e5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b0675e5ed48a9e2e61b7c3e404539829363ec8b4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's list routes speak the `@adonis-agora/filter` wire format. `GET /api/runs`, `GET /api/runs/:id/fans/:group` and `GET /api/schedules` take filters in `filter[...]` (a filter field sent bare is a `400`, as are unknown fields and operators), `sort` checked against an allow-list (`-createdAt` only on runs, `seq` only on fan members; `key`, `workflow`, `nextFireAt`, `lastFireAt` on schedules), and `page` / `size`, and answer `{ data, meta: { total, perPage, currentPage, lastPage, firstPage } }`. `GET /api/runs` keeps `statuses` next to them and now reports the total (`countRuns`, or a full listing on a port without one). Fan members page by `page` / `size` instead of `offset` / `limit` and filter with `filter[status]=failed` instead of `failed=true`. Schedules gain `filter[workflow]`, `filter[namespace]`, `filter[paused]`. The scope of `POST /api/bulk/:action` and `GET /api/runs/values` is `filter[...]` too (values keeps `groupByCount[limit]` / `[offset]`). `GET /api/workers` answers `{ data }` instead of the bare array, `GET /api/health` `{ data }` instead of `{ groups }`. The console uses `@adonis-agora/filter-client` 1.0 rc. The dev tools `durable_list_fan_members` and `durable_list_schedules` page with `page` / `limit`. Requires `@adonis-agora/filter` 1.0.0-rc.5 or newer. The OpenAPI document declares the new parameters and envelopes.

- [#501](https://github.com/DavideCarvalho/adonis-agora-durable/pull/501) [`7a4df4a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7a4df4aab1b1af3f3e638a404ce2ac974f097a01) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **Breaking: the config's `role` is renamed to `topology`**, with the same values (`'standalone' | 'control-plane' | 'tenant'`), the same default (`'standalone'`) and the same behaviour. No alias: a `role` key in `config/durable.ts` is now a type error, and `defineConfig` throws at boot instead of silently booting it as `standalone`. `role` is reserved across Agora for the split-deployment axis (`'all' | 'api' | 'worker'`); durable covers that with `drive`, `consumers` and `worker.embedded`.
  
  - `StandaloneConfig`, `ControlPlaneConfig` and `TenantConfig` are discriminated on `topology`; `defineConfig` defaults `topology` to `'standalone'`.
  - `StoreRunGateway`'s option is `{ topology }` (was `{ role }`).
  - `dashboardEngineForRole` (from `@adonis-agora/durable/dashboard`) is renamed `dashboardEngineForTopology`.
  - The optional `Transport.useTenantRole()` hook is renamed `useTenantTopology()`; a custom transport that implements it must rename it.
  - `durable:worker`'s warning and the provider's boot errors say `topology`.
  - The docs page "Roles & config" is now [Topology & config](https://davidecarvalho.github.io/agora/docs/durable/cluster/topology-and-config).
  
  Unchanged: `runGateway.topology()` and `GET <path>/api/topology` still answer `{ role, tenant? }`, the wire shape shared with Aviary's `DurableTopology`.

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

- [#506](https://github.com/DavideCarvalho/adonis-agora-durable/pull/506) [`affd693`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/affd693c87166eca0f0782531355029e96025a39) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `node ace agora:doctor`: one health check for every installed `@adonis-agora` lib, with `--json`, `--lib`, `--deep`, `--only`, `--strict`, `--verbose` and `--no-boot`; exit `0` (no error), `1` (an error, or a warning with `--strict`) or `2` (the doctor could not run). `node ace durable:doctor` runs durable's checks only: `durable.config`, `durable.verify-tenant`, `durable.tenant-token`, `durable.cron-parser`, `durable.store-tables` (`--deep`), `durable.console-gate`, plus `durable.peers` and `durable.agora-siblings`. New `@adonis-agora/durable/doctor` entry with the checks, read by `--no-boot`.

- [#555](https://github.com/DavideCarvalho/adonis-agora-durable/pull/555) [`9c8ad7d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9c8ad7dfbc229de85f429cb4908f6e3d24660f71) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `transports.bullmq({ taskQueues: 'grouped' })`: every step and workflow handler of a partition shares ONE BullMQ queue, `<P>-taskgroup` (`<P>-taskgroup@<partition>`), consumed by one `Worker` that routes each job by the routing token it carries, instead of one queue, one `Worker` and one blocking connection per handler. Idle polling, stalled checks and connections no longer grow with the number of handlers: with 85 handlers in one process, idle Redis commands went from 45.5 to 3.7 per second (30.0 to 2.7 with `stalledInterval: 120_000`) and connections from 190 to 20, while a three-step run costs about 4% more commands (425 instead of 408). The default stays `'per-handler'`, the layout the NestJS and Python SDKs read.
  
  Each handler keeps its own `concurrency` (fixed or adaptive) through an in-process limiter: the shared worker runs up to twice the sum of the handlers' limits, a job of a handler at its limit waits in the worker (one limit's worth at most), and the rest go back on the queue with a growing delay, so one handler's backlog cannot starve the others. Priority, partitions, step timeouts, crash recovery, the shutdown hand-back and the per-handler worker registry are unchanged. A process that takes a job for a handler it does not register hands it back (delayed 10s) and reports it once through `onError`, so every process consuming a partition's grouped queue must register the same handlers. `groupHealth` reports each handler's share of the shared queue, with new optional `GroupHealth.queue`, `queueDepth` and `depthSampled`.
  
  New `taskQueueDrain` (default `true` with `'grouped'`, `false` otherwise; `{ intervalMs }`, default 60s) keeps a rolling deploy safe: a process also consumes the other layout's queues of the handlers it serves while they hold jobs (waiting, delayed, retrying, or left active by a crashed worker), found with one `EXISTS` per interval over all of them, and stops each drain worker once its queue is empty. Switching back to `'per-handler'` with `taskQueueDrain: true` drains the grouped queue the same way.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `transports.bullmq({ stalledInterval })`, passed to every BullMQ `Worker`: how often (ms) each worker checks its queue for jobs of a crashed worker. The default stays BullMQ's 30s. The check is about half of an idle queue's Redis commands, so a fleet with many step queues can raise it (120s saved about 0.17 commands per second per queue) at the cost of a crashed worker's in-flight steps waiting up to that long, plus the 30s job lock, before another worker picks them up. `createBullMQDeps` takes it as a new optional fourth argument.

- [`ba0f22d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ba0f22dc990f18111eb747bea1f5c792e00af80a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console commands are authenticated (found in an internal security audit; the same contract as every Agora lib's console). Until now anything that could publish on `<prefix>-console` could cancel any run, retry it with any input, send signals and updates, complete or fail human tasks, and pause or trigger schedules, under a self-asserted `actor`, and could answer for the app.
  
  **Breaking:**
  
  - The console channel is validated at boot but opened only after it, in the web server or when a `durable:work` loop starts: a one-off ace command no longer subscribes to it (it used to, in every environment).
  - A refused message on the command channel (garbage, forged, undecryptable) is logged once per reason (`console commands: refused a command (<reason>)`, uniform reasons) and dropped: it never crashes the app. Token modes show the command key's short id (`sealed to key <id>`) on both sides. Boot errors are `ConsoleAuthConfigError`s with the uniform Agora wording; boot logs end with `; actions on` / `; actions off (…)` and never print a public key.
  - An app answers no unauthenticated console command, and `consoleCommands` with no way to authenticate **fails the boot** (web; an ace command only logs it), naming the options. `RedisControlPlane#onConsoleCommand` / `#sendConsoleCommand` and `answerConsoleCommands` refuse to run without authentication.
  - **`consoleCommands.actions`** (new, default `false`): every action answers `403` until the app sets `actions: true`. Reads (schedules, worker health, lifecycle links, events) are answered either way.
  - **Capabilities on every command:** the console always sends the viewer's capabilities (its `authorize` may now return `capabilities` or `access: 'read'`, kept to durable's console set; otherwise the full set), and the app refuses a command without them (`403`, code `capabilities-required`). Every verb needs its capability, reads included: `durable:read`, `durable:runs:write`, `durable:tasks:write`, `durable:schedules:write`; `durable:console:read` / `durable:console:write` group them (write implies read), and `durable:console:*`, `durable:*` or `*` grant all. One canonical matcher (`console_capabilities.ts`, identical across the Agora libs) checks tokens, viewers and the UI: a `*` anywhere but a literal alias or the last segment of a `durable:` grant (`*:console:*`, `durable:*:write`, `*:read`) grants nothing. In token mode the token's capabilities apply too.
  - A console entry with no authentication now **fails the console's boot** unless it says `actions: false` (browse-only), instead of silently degrading to browse-only. The console-side options live on the entry's control plane: `apps.<key>.controlPlane = controlPlanes.redis({ connection, prefix, secret | token + publicKey | crypto, partition })`; `actions` stays on the entry.
  - **The viewer's capabilities also apply to the console's own app:** an `authorize` that returns `capabilities` (or `access: 'read'`) refuses the actions the viewer lacks locally too (`403`, "the viewer lacks …"), and the console disables them. Without them, full access as before.
  - **Tenant tokens: partition rule.** A classic token must be for this app (`consoleCommands.partition`, by default its crypto partition, else its namespace). On a control plane a console acts on the control plane's own runs by default; acting across tenants (and accepting a tenant app's token, confined to its runs) takes an explicit `consoleCommands.apps` list.
  - `console_authorize.ts` is now the Agora-wide contract (identical in every lib): `normalizeConsoleAuthorizeResult` / `ConsoleAuthorizeDecision` (with `status`), `access`, fail-closed `apps`/`tenants`/`capabilities`; `resolveConsoleAuthorize` returns that decision. Durable's previous shape stays available as `normalizeConsoleDecision` / `resolveConsoleGate` / `ConsoleDecision`.
  
  **Zero config with the other Agora libs:**
  
  - **`@adonis-agora/crypto` booted in the app** (detected through its `agora.crypto` binding, never imported): commands are sealed with the key **`console-durable`** (`aes256-gcm`, in the owning app's partition) with no line of config on either side. The Hub (crypto embedded) seals in process for each app's `apps.<key>.controlPlane.partition` (default: its key) and creates the key at boot when missing (never failing it); a console that is a crypto tenant asks the server to seal for the app (`crypto:seal:console-*`). The app opens its own `console-*` keys with its own crypto client and no grant; on a crypto tenant a missing key is one info line (the server provisions it on the console's first seal), a refused or unreachable server a warning. `crypto: false` turns it off; an explicit option is used as given.
  - **`@adonis-agora/authkit-client` with calls between apps** (its `authkit.client` binding): the console adds an app-call token for the app to each sealed command and the app verifies it; its audience binds it to the app, and its capabilities cap the command. `token: false` (console) / `verifyTenant: false` (app) turn it off.
  - Each side logs its resolved mode(s) once at boot (`console commands: …`, `console commands to "<app>": …`); `agora:doctor` gains `durable.console-commands` (the resolved mode of each side) and the deep `durable.console-commands-key` (the key exists and seals/opens). The APP_KEY-sealed token mode stays available alongside crypto when a verifier and an APP_KEY exist.
  
  **Explicit modes (bring your own):** `crypto` (`{ cipher, key?, owns? }`: `@adonis-agora/crypto` or any KMS, `owns` recognising its ciphertext), authkit/own token (`controlPlane.token` sealed to the app's `publicKey`, derived from its `APP_KEY` and printed by the new `node ace durable:console-key`; `consoleCommands.verifyTenant`, a control plane's own `verifyTenant` by default), or a shared `secret` (HMAC). In every mode an action over a minute old is refused, a replay runs at most once, and a forged answer is ignored. On a `control-plane`, actions are confined to the runs, schedules and worker groups of `consoleCommands.apps` when listed (and of the token's app), including `republishLifecycle({ workflow })` backfills on an app-scoped console.
  
  **Run detail ETag:** the `ETag` of `GET /runs/:id` no longer hashes the run's `input`, `output`, `error` or `searchAttributes` (an unkeyed hash a viewer of redacted runs could test guesses against offline); it covers the run's identity and state, its checkpoint buckets and the summarize threshold.
  
  New exports: `ConsoleCommandAuthOptions`, `ConsoleCryptoOptions`, `consoleCommandPublicKey`, `ConsoleCipher`, `CONSOLE_CRYPTO_KEY`, `ConsoleChannelError`, `UNAUTHORIZED_CONSOLE`, `UNSIGNED_CHANNEL`, `DurableConsoleCommandsConfig`, and from `/dashboard` `DURABLE_CONSOLE_CAPABILITIES`, `DURABLE_CONSOLE_FULL_CAPABILITIES`, `CONSOLE_VERB_CAPABILITY`, `consoleVerbAllowed`, `viewerConsoleCapabilities`, `viewerScopedDashboardEngine`, `FEDERATED_FORBIDDEN`, `CAPABILITIES_REQUIRED`, `AnswerConsoleCommandsOptions`, `normalizeConsoleAuthorizeResult`, `ConsoleAuthorizeDecision`, `ConsoleAccess`, `resolveConsoleGate`; `ConsoleSideOptions`.
  
  **Ace commands exit again (fix, predates this change):** on an `@adonisjs/redis` connection the control plane's subscriber connection (opened by `RedisConnection.subscribe`) was never given back, so `node ace …` commands could hang after finishing. `RedisControlPlane#close()` now unsubscribes its own channels and patterns there and closes the subscriber when nothing else listens on it; and a console/REPL process no longer subscribes to the control plane at all (it still publishes) until it becomes a worker (`durable:work`, via `engine.startConsumers()`).
  
  **authkit key directory:** in token mode an app publishes its command public key to authkit's key directory (`console:durable`, public half only) when its authkit client has one, and a console with a token and no `controlPlane.publicKey` seals to the key it finds there; an explicit `publicKey` still wins.
  
  **Mixed Hubs:** with crypto and authkit's key directory both available, the console picks each app's mode at its first action (token when the app published a key, else crypto; cached 5 minutes, re-decided when the app does not answer). In crypto mode a failing app-call token no longer blocks the action (sent crypto-only, one warning, retried after 5 minutes). `APP_KEY` is read from `config/app.ts`, then `config/encryption.ts`'s default entry, then the environment. The boot error names authkit's `service` as a way in; a crypto tenant checks its key with crypto's `hasKey` when available (no audit noise).

- [#520](https://github.com/DavideCarvalho/adonis-agora-durable/pull/520) [`094fc6f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/094fc6fabe9f4bca4f6d3cf410b0acf20e3c2275) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console shell: the durable console is rebuilt on the Agora console kit, the shell every `@adonis-agora` console now shares.
  
  - Left sidebar with the brand (the console switcher), nav grouped as MONITOR (Runs, Workers) and OPERATIONS (Schedules, hidden on a tenant deployment), and a footer with the signed-in user, a theme toggle and sign-out. Below 768px the sidebar becomes a drawer.
  - Topbar with the page title, the organization picker, the run-id quick open and ⌘K search across consoles.
  - Workers is now its own page (pods, partitions, starved queues, protocol compatibility, blocked runs) instead of a header popover. The status chips are the Runs page toolbar.
  - Light mode. The theme is remembered per console in localStorage.
  - Fonts are bundled (Space Grotesk, JetBrains Mono); the page no longer loads Google Fonts.
  - Every page and region has its own error boundary with a retry button, shaped skeletons and empty states.
  
  Server: the page's data block gains `search`, `viewer` and `signOut`. The new `viewer(ctx)` config option sets the user row; without it the console reads `ctx.auth.user` when the request is already authenticated. The new `signOut` option takes a POST action path, `{ href }` or `false`; without it the console uses the sign-out an account console announces on the `agora.consoles` registry (`account.signOut`). A POST sign-out carries the request's CSRF token.

- [#549](https://github.com/DavideCarvalho/adonis-agora-durable/pull/549) [`fefa5a2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fefa5a251399a043855cb5c47fbfc40e7c888668) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A control plane is now the one place every tenant's workflow lifecycle is recorded. Its diagnostics bridge stamps each event of a tenant's run, step events included, with `app` (the tenant's partition) and emits it in the run's trace (`runTraceId(runId)`); on a control plane the provider also registers the tagging Telescope watcher, which tags those entries `app:<partition>` next to `lib:durable`. A tenant pod still emits no lifecycle events of its own, and now runs each step and workflow turn in its run's trace when Telescope is loaded, so what it records inside a step joins the control plane's entries on `trace:<id>`. Every `durable.*` Telescope data provider takes `{ app }` to show one tenant. Standalone apps are unchanged.
  
  The control plane passes the tenant on the diagnostics envelope (`emit(…, { app })`, `@adonis-agora/diagnostics` 1.0.0-rc.6+), and fills in the run's partition as `namespace` on the step events it forwards; the tagging watcher tags `app:` from the envelope first. The console's `authorize` may return `apps: '*' | string[]` (the shape every Agora console takes): with a list, listings, counts, namespace filters, run reads, live tail, every action, worker health and schedules are limited to those apps.

- [#505](https://github.com/DavideCarvalho/adonis-agora-durable/pull/505) [`4f26653`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4f26653ca10b7dde113a898a8c9d19f7ecdf3e44) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console joins the Agora console switcher. It registers itself in the app's `'agora.consoles'` registry (created by whichever console boots first), and its brand becomes a menu to the other Agora consoles the viewer may open, each checked with that console's own `authorize` (300 ms each, in parallel; `ctx.agoraProbe` is `true` while they run). Ctrl/Cmd-K searches every console the viewer may open; durable answers run ids and workflow names. New routes: `GET <path>/api/consoles` and `GET <path>/api/consoles/search?q=`, behind the console's `authorize`. `registerAgoraConsole` is exported from `@adonis-agora/durable/dashboard` for consoles an app mounts itself. Nothing changes for an app with a single console.

- [#512](https://github.com/DavideCarvalho/adonis-agora-durable/pull/512) [`a3e57aa`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a3e57aa056a4ed202178e9a0154815c2ff4be87b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `schema` option: the durable tables can live in a database schema of their own (a database on MySQL) while the app's connection keeps its default. Set it once at the top level of `config/durable.ts` (`schema: 'durable'`) for every durable table, or per piece with `stores.lucid({ schema })`, `transports.db({ schema })` and the queue transport's `workerKeysSchema`. Every statement the store, the db transport and the worker-key table issue names the schema, on any connection, the app's own transaction included; nothing changes the connection's `search_path` (which leaks behind PgBouncer in transaction mode). Boot creates the schema when it creates the tables, catalog lookups, the schema-heal lock and index checks are scoped to it, and SQLite with a `schema` fails at boot. `createDurableTables`, `dropDurableTables`, `createDurableTransportTables` and `dropDurableTransportTables` take `{ schema }`, the published migrations carry a `schema` constant, and `agora:doctor --deep` gains a `durable.schema` check. Without `schema`, nothing changes.

- [#504](https://github.com/DavideCarvalho/adonis-agora-durable/pull/504) [`fcee542`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fcee542faa575256b6e087c7efd0d5c457177fa6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console now serves its data to coding agents on the app's dev MCP endpoint (`/mcp/agora`) when the app registers `@adonis-agora/agent/mcp_provider`. Fourteen `durable_*` tools, gated by the console's own `authorize`: reads (`durable_list_runs`, `durable_get_run`, `durable_list_fan_members`, `durable_count_runs_by`, `durable_get_health`, `durable_list_workers`, `durable_list_schedules`, `durable_get_run_event`) are listed by default and go through the console's `redact` hooks; actions (`durable_retry_run`, `durable_cancel_run`, `durable_continue_run`, `durable_signal_run`, `durable_trigger_schedule`, `durable_pause_schedule`) only when the app opts in, and are recorded by the console's `audit` hook with the actor `mcp:<caller>`. No configuration in this package.
  
  New `anyAuthorize(...authorizers)` in `@adonis-agora/durable/dashboard`: allows a request when any of the given `authorize` forms does, e.g. a console token for MCP clients or a signed-in admin.

- [#507](https://github.com/DavideCarvalho/adonis-agora-durable/pull/507) [`a35cc88`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a35cc8801ee07cba60b4f0d414b549cbaa2623d9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Organizations (tenancy). With tenancy on in `@adonis-agora/context` (or `tenancy` in `config/durable.ts`), every run carries the active tenant (`tenantId`, `tenantKind`; `StartOptions.tenantId` to choose, `null` for none). Child runs, `continueAsNew`, retries, dead-letter runs and persisted schedules keep it, and a run resumed by a timer, a signal or recovery runs with its tenant active again. App-facing reads and control calls (`getRun`, `listRuns`, `cancel`, `signal`, `requeue`, `engine.schedules`, …) only reach the active tenant's runs (another tenant's run reads as missing). New `RunQuery.tenantId` / `tenantIds`, a `tenant` value axis, nullable `tenant_id` / `tenant_kind` columns on runs and schedules (added at boot, schema revision 6), optional `tenantId` / `tenantKind` on the start-run wire message (kept only when the pod's token grants `tenancy:*` or `tenancy:<id>`). Nothing changes until tenancy is turned on.
  
  The console shows the viewer's own organization; `authorize` may return `{ allowed: true, tenants: [...] | '*' }` to grant more, with an Organization picker (`?tenant=`, switches audited) and the organization on each row. The worker-pool filter is now labelled "Namespace".

- [#561](https://github.com/DavideCarvalho/adonis-agora-durable/pull/561) [`9d328ff`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9d328ff5444be6f53449798856dfd87abf2700f7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: one app's durable console can show the runs of other apps that keep their own store and engine. List them under `apps` in `config/durable_dashboard.ts` (each with that app's `store` and `controlPlane`); the console gets an app selector (`?app=<key>` in the URL), reads the picked app's runs from its store, and sends every action on them (cancel, retry, signal, resume, fix-and-replay, schedule pause/trigger, worker health) to that app's engine over its control plane, where exactly one instance runs it. The owning app opts in with `consoleCommands: true` in its `config/durable.ts`. `controlPlanes.redis` carries the new console commands; an `authorize` that grants `apps` as a list also hides the federated apps it does not name.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - An idle worker loop now ticks less often: after a tick that finds nothing it waits 2s, 4s, then 5s between ticks (`--max-idle-interval` on `durable:work`, `worker.maxIdleIntervalMs` for the embedded loop, `maxIdleIntervalMs` on `runWorkerLoop`), and goes back to the regular tick as soon as there is work. It never waits past a known due time: before a longer wait it reads when the next timer, wake request or persisted schedule is due, and the next window of the config `schedules`. A run enqueued on another instance (control-plane nudge) ends the wait at once, and a run starting or finishing a turn in the process brings back the regular tick. An engine with neither a run queue nor a control plane keeps the fixed tick. Idle Postgres load per worker went from 5.3 to 1.7 statements per second.
  
  New optional `StateStore.nextDueTimerAt(namespace?)` (the Lucid and in-memory stores implement it; a store without it keeps the fixed tick) and `engine.onIdleWake(listener)`.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Postgres: the worker's listing of settled runs that still owe a lifecycle event (every 10s) now reads a partial index, `durable_runs_lifecycle_pending_idx`, instead of the whole runs table (measured 29 ms → 0.014 ms on a 138k-run table). The schema check builds it with `CREATE INDEX CONCURRENTLY` once the locked check is done, so writes to the runs table go on meanwhile, and records schema revision 7 only once the index is valid (a failed build logs a warning and the next boot retries). With `autoSchema: false`, add a migration that calls `createDurableTables`, or create the index yourself (the SQL is in the Lucid store docs). MySQL and SQLite are unchanged.

- [#601](https://github.com/DavideCarvalho/adonis-agora-durable/pull/601) [`9370dfc`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9370dfc0bf6997660696b9b4d7dcd8bda6ee34fa) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `createDurableTables` now creates `durable_runs_retention_idx` on `(status, updated_at, workflow)`
  (Postgres: `CONCURRENTLY` after the boot's schema lock; elsewhere a plain index), and
  `DURABLE_SCHEMA_REVISION` goes to 8 so every existing install runs the full check once and picks it
  up.
  
  It is what the retention sweep reads. A pass asks for `status IN (…) AND updated_at <= cutoff`
  (+ a `workflow IN (…)` when the policy is scoped); with no index that was a full scan of the runs
  table on every pass, once a minute. On a 36 568-run / 669 MB install it read ~160 MB of buffers per
  pass, 674 passes a day — 372 s of database time, 76 passes over 1 s, one at 8.9 s — to delete nothing,
  since a healthy install expires a handful of runs a day. Measured on a production-shaped table: a
  scoped pass with nothing expired goes 40.9 → 0.47 ms (13.1 k buffers → 8); a pass with a full
  backlog 67.9 → 18.6 ms. Dropping `updated_at` from the index falls back to a Seq Scan, and dropping
  `workflow` makes a scoped pass fetch 21 k heap rows to filter them away.
  
  The write cost was measured rather than assumed: `workflow` does not change per run, and `updated_at`
  is only rewritten by a terminal settle, which already rewrites `status` — indexed since the first
  schema. So the index adds an entry to an already non-HOT write and converts no HOT update into a
  non-HOT one. The lease CAS (2 296/day, 100% HOT) is unchanged; a settle is 1.19 → 1.25 ms and +150 B
  of WAL/row (~110 kB/day at 703 settles/day). Nothing in the engine rewrites `updated_at` alone, which
  is the only shape that would pay.
  
  New exports: `RUN_RETENTION_INDEX`, `RUN_RETENTION_INDEX_COLUMNS` and `ensureBootIndexes` (the
  `CONCURRENTLY` builder both boot indexes now go through; `ensureLifecyclePendingIndex` stays and
  delegates to it).

- [#560](https://github.com/DavideCarvalho/adonis-agora-durable/pull/560) [`b971790`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b971790241f443da1aa8b212addd5101c006a2ac) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The runs board pages by cursor, so loading more no longer re-reads the runs above or counts the table on every page.
  
  - `GET /runs` accepts `first`/`after` and answers `{ data, meta: { nextCursor, prevCursor, hasNext, hasPrev }, statuses }`. It seeks past the last run's `(createdAt, id)` with no `countRuns`. `page`/`size` keep the offset envelope and its `total`.
  - `RunQuery.after: { createdAt, id }` (new type `RunListPosition`) pages by position: strictly past it in `(createdAt DESC, id DESC)` order, `page` ignored. Both built-in stores implement it. `listRuns` now breaks ties on `createdAt` by `id`, so runs created in the same millisecond keep one order across pages. A store that ignores `after` ends the board's listing instead of repeating runs.
  - The board's infinite scroll follows `nextCursor`. Its header shows the loaded count (`120+ runs`) instead of a total.
  - New migration `add_durable_run_list_indexes` (published by `configure`), plus `createDurableRunListIndexes` / `dropDurableRunListIndexes`. It adds `(status, created_at, id)` on the runs table for the status chips, built `CONCURRENTLY` on Postgres. Opt-in: run it once on existing installs (see the Lucid store docs).

- [#559](https://github.com/DavideCarvalho/adonis-agora-durable/pull/559) [`1997975`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/1997975fb5a7ccae2d0b49c080097ea684a5b62c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Telescope's "Slowest jobs" panel can rank durable steps.
  
  - `step.completed` / `step.failed` entries carry the step's duration as the entry's `durationMs` (the diagnostics bridge now stamps it on the envelope; the watcher falls back to the payload's), and their family names the step: `durable:step.completed:<step name>`. Other events keep `durable:<type>`.
  - `durableTelescopeExtension()` registers the tagging watcher at boot (unless one is already wired), and the watcher names `durable` in Telescope's watcher list. On a control plane it is also listed as a watcher run for the tenants, so the console knows durable is reporting for each app in view (`@adonis-agora/telescope` 1.0.0-rc.31+; older versions ignore it).
  - New exports from `@adonis-agora/durable/telescope`: `durableEntryFamily`, `registerAutoWatcher`.

- [#502](https://github.com/DavideCarvalho/adonis-agora-durable/pull/502) [`cb9b0dc`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/cb9b0dc88a6c4ba21ee55f0c88a5aad6143dd698) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant authentication works with any auth stack. `tenant.token` now also accepts a function, called before every request so a short-lived token (an OAuth access token, an `@adonisjs/auth` access token read from a vault) can refresh itself; the wire format is unchanged. Two new interfaces, `TenantVerifierContract` (`verify()`) and `TenantCredentialsContract` (`token()`), let you write `verifyTenant` and `tenant.token` as classes: both settings accept a function, a class built through the container (`@inject()` works), a lazy import of one, or an object implementing the contract. `hmacTenantVerifier` and `signTenantToken` are unchanged. A new "Authenticate tenants" guide has working setups for `@adonisjs/auth` access tokens, authkit, any OIDC provider, and HMAC.

- [#535](https://github.com/DavideCarvalho/adonis-agora-durable/pull/535) [`628a753`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/628a7531b3d96aca3266e0510405947804d51611) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant auth follows the Agora topology convention, the same in every lib with a control plane. Breaking, with no aliases:
  
  - `verifyTenant` returns `{ partition, environment?, capabilities }` (was `{ tenant, capabilities? }`) and receives `{ token, partition? }` (was `{ token, tenant? }`). A verifier that returns the old `{ tenant }` shape fails the request instead of accepting it. Types: `VerifiedTenant` (new shape), `TenantVerifierRequest` (was `TenantVerifierInput`). authkit-client's `authkitTenantVerifier({ issuer, resource: 'urn:agora:durable' })` plugs in as-is, on any server.
  - A tenant pod's `partition` moves into the `tenant` block: `tenant: { partition, token, url? }`. `defineConfig` throws at boot on the old top-level `partition`. `tenant.token` also accepts an object with `get()`.
  - `hmacTenantVerifier(secret, capabilities)` is replaced by `sharedSecretVerifier({ partitions })`: one secret per partition (a string, a list for rotation, or `{ secret, environment?, capabilities? }`). A pod sends its partition's secret, or a `signTenantToken(partition, secret, { ttlMs })` token signed with it.
  
  The "Authenticate tenants" guide now uses `authkitTenantVerifier` / `authkitTenantToken` from `@adonis-agora/authkit-client` instead of the copy-paste OIDC recipe, and works with authkit on another server. Durable does not depend on authkit.

- [#581](https://github.com/DavideCarvalho/adonis-agora-durable/pull/581) [`c8fcbde`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8fcbdea1cd3384707f6e0d624e1c06422276dc0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Timestamps: ships the console's new run Created/Updated fields, and the state-store conformance suite now asserts that `createdAt` never moves (runs: through `updateRun` / `updateRunIf`; schedules: through `updateSchedule`) while `updatedAt` follows each write to the millisecond. The bundled stores already pass; no schema change.

- [#551](https://github.com/DavideCarvalho/adonis-agora-durable/pull/551) [`c8a7be3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8a7be3ca30d13ca698d5d015cc32675177fe897) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The BullMQ transport no longer walks the Redis keyspace with `SCAN` to find workers. Workers now write their liveness and handshake descriptors to one hash per routing token (`<P>-workers:heartbeats:<token>`, `<P>-workers:descriptors:<token>`), listed in `<P>-workers:tokens`, and the engine reads them with one `HGETALL` per token. Workers still write the per-instance `<P>-worker-heartbeat:*` / `<P>-worker-descriptor:*` keys, so older engines keep seeing them. To see workers that write only those keys (older versions, the NestJS and Python SDKs), the engine walks them once, shared by the whole process, at most every `workerRegistry.legacyScanIntervalMs` (60s). A cached heartbeat read is now reused for 5s instead of 1s, and a worker that shuts down cleanly removes its entries.
  
  New `transports.bullmq({ workerRegistry: { legacyScan, legacyScanIntervalMs, connection } })`: set `legacyScan: false` once every worker runs this version, and pass `connection` to keep the registry hashes on another Redis db.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The BullMQ worker registry now costs one Redis write per worker instance per beat and one read per process every 30s, whatever the number of handlers. Each instance keeps one field of `<P>-workers:instances` listing every token it serves, rewritten once per 10s beat, instead of a `SET` and an `HSET` per token. Every reader in a process (dispatch routing, worker health, the fleet's announced subscriptions) shares one `HGETALL` of that hash, reused for up to 30s; a process sees its own new handlers at once, and the engine still reads fresh before it parks a run as blocked. With 85 handlers the registry went from about 36 Redis commands per second to about 6 with the defaults, and to about 0.3 with `legacyWrites: false`.
  
  To keep a rolling deploy visible both ways, workers still write the keys 1.0.0-rc.31 and older read (the per-instance keys and the rc.31 per-token hashes), now refreshed every `workerRegistry.legacyWriteIntervalMs` (30s) and living 90s, and engines still walk the per-instance keys of older workers (`legacyScan`, which now reads 10k keys per `SCAN` call). New `workerRegistry.legacyWrites` (default `true`): set it to `false` once every process that reads the registry runs this version, then `legacyScan: false` once every worker does.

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

- [#493](https://github.com/DavideCarvalho/adonis-agora-durable/pull/493) [`267b719`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/267b7199d2e07a5e720d4d2de91b235f736056dc) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db transport's run queue no longer takes runs after its consumer's `stop()` resolved. A poll that was already in flight when `stop()` was called (waiting on the claim's read) could claim runs dispatched afterwards and hand them to the handler. `stop()` now waits for that poll, and a poll that finds the consumer stopping gives back what it claimed.

- [#511](https://github.com/DavideCarvalho/adonis-agora-durable/pull/511) [`13b6776`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/13b6776c58db0f3b776984e8206a6e4e95d48c41) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db transport's `autoCreate`, the Lucid worker-key store and `createDurableTransportTables` / `dropDurableTransportTables` now create and drop the transport tables on the configured connection (`connection` / `connectionName` / `workerKeysConnection`) instead of always on the default one. The two helpers take an optional `connectionName` second argument, like `createDurableTables`.

- [#523](https://github.com/DavideCarvalho/adonis-agora-durable/pull/523) [`f20e28d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f20e28d28e674d5d5a4f63b8223aae52a2b9dc5f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `durable:runs:bulk --dry-run` lists every run the action would touch (up to 500, paging the listing) instead of the first 200, and its table shows the same liveness columns as `durable:runs`.

- [#530](https://github.com/DavideCarvalho/adonis-agora-durable/pull/530) [`30dd3e6`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/30dd3e6527da2e80bc246a8fe2250a9b662fdd4e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fail at boot when two copies of `@adonis-agora/durable` are loaded in one process (for example two pnpm peer-resolution variants), naming both installs and the fix, instead of failing later with `Cannot construct "[class WorkflowEngine]" class`. `node ace agora:doctor` reports the same problem as the new `durable.single-copy` check.

- [#552](https://github.com/DavideCarvalho/adonis-agora-durable/pull/552) [`e732e99`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e732e990815a5c02fe532fcedcf82802fabec6a0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fewer Redis and database round trips from an idle fleet:
  
  - The worker loop reads settled runs that still owe a lifecycle event once every 10 s instead of on every 1 s tick. That read filters runs by tag, which no index serves, so on a large runs table it was a scan per second per process. `engine.sweepLifecycleEvents(now, limit, { owed: false })` does only the per-tick part (registry row, subscription snapshot, run waiters); calling it without the option is unchanged.
  - `transports.bullmq({ drainDelay })`: how long (seconds) a worker blocks on an empty queue before polling it again. Default `30` (BullMQ's own default is `5`). New and delayed jobs still wake the worker at once, so only idle queues are polled less often.

- [#564](https://github.com/DavideCarvalho/adonis-agora-durable/pull/564) [`7762db3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7762db30326150b4172e70771ceef181c01c5de7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K: arrow keys now visibly move the selection. The highlighted item was styled with a bare `data-selected:` (cmdk marks every item `true` or `false`) and with the dialog's own surface color, so moving looked like nothing happened.

- [#521](https://github.com/DavideCarvalho/adonis-agora-durable/pull/521) [`b87144c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b87144cb021d97dd3ec85c23efce66942a7edc5e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the bundled Sora and JetBrains Mono fonts load again. The build dropped their `@font-face` rules (`sideEffects: false`), and their URLs inside the CSS kept the unmounted base path; the console fell back to system fonts.

- [#574](https://github.com/DavideCarvalho/adonis-agora-durable/pull/574) [`c5f4f3c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5f4f3c1926587ce812b305672730d401326c561) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Ship the console with the shared App/Organization picker (kit `ScopeMenu`, with its accessible "App: <label>" name, hint search, clamped highlight and focus return).

- [#525](https://github.com/DavideCarvalho/adonis-agora-durable/pull/525) [`c5c0aa2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5c0aa24ed7fde78d91cfd97a35497d4142e11d1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K shows its loading state: a spinner in the search box while a request is in flight, skeleton rows until the first answer, earlier hits kept but dimmed during a re-search, "Nothing found" only after an empty answer, and a quiet "didn't answer" line with Retry when the search fails. Synced with the shared console kit (DataTable `rowClassName`/`subRow`, ⌘K console-local `commands`, collapsible nav sections).

- [#489](https://github.com/DavideCarvalho/adonis-agora-durable/pull/489) [`001663d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/001663da24ea2c92f503816c173bdc69e139c2cb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Lucid store's Postgres hot path names its columns instead of `select *` / `returning *` (run reads and lease, checkpoint read, buffered signals and events). With `preparedStatements: true`, a `*` statement prepared before the schema added a column (another pod's boot during a rolling upgrade) failed with "cached plan must not change result type". The run and checkpoint reads list the later-wave columns the tables actually have, probed once per store and again after its own `ensureSchema`. `preparedStatements` stays off by default; the Lucid store docs now say when it is safe to turn on (direct Postgres, or PgBouncer 1.21+ with `max_prepared_statements > 0`) and how to check.

- [#488](https://github.com/DavideCarvalho/adonis-agora-durable/pull/488) [`ebc73d3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ebc73d3706a39d91c6a6e6b2793079f23d1e7d72) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Lucid store works inside an app's own transaction again (AdonisJS `wrapInGlobalTransaction()` in tests):
  
  - **A start that finds its run id taken no longer aborts the surrounding transaction.** `createRun` inserts with `ON CONFLICT (id) DO NOTHING` (Postgres, SQLite) or a no-op `ON DUPLICATE KEY UPDATE` (MySQL) and rejects with the new `RunAlreadyExistsError` when nothing was written, so no statement fails. Before, the plain INSERT's duplicate-key error aborted the outer Postgres transaction, and every later query in the test failed. `insertCheckpointIfAbsent` uses the same insert.
  - **No overlapping queries on a transaction's connection.** The Postgres hot path is skipped when the store's client is a transaction, and the store's calls on a transaction run one at a time, so a background run pickup can no longer send a query while another is in flight (which `pg` deprecates and pg 9 removes) or land inside a savepoint that is being rolled back.

- [#495](https://github.com/DavideCarvalho/adonis-agora-durable/pull/495) [`ac19140`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac1914059808a48d239fbb52dd9ce26b1d68e493) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **A namespaced engine serves its namespace's steps.** With no `partition`, the db, queue and bullmq transports now consume `<name>@<namespace>` for an engine whose namespace is set (and not `default`), matching what that engine dispatches to and what nestjs-durable's `servingPartition()` does. Before, they consumed the bare `<name>`, so a namespaced engine with no `partition` never ran its own dispatched steps and its runs stayed suspended. An explicit `partition` still wins; `partition: 'default'` keeps serving the bare tokens.

- [#542](https://github.com/DavideCarvalho/adonis-agora-durable/pull/542) [`b240a73`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b240a732a1b222905ec6ed817b80581def23d61e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `overlap: 'skip'` letting a second run start every other window. It only checked the window just before the current one, which never has a run when it was itself skipped, so a long run had a new copy started next to it every two windows. A schedule with `overlap: 'skip'` now starts no window while any earlier run of it is still in flight (pending, running, suspended, blocked or cancelling), including runs started before a restart or by another instance. `overlap: 'skip'` now also applies to `cron` schedules (it was silently ignored there), and a `backfill` under `'skip'` catches up one window at a time.

- [#544](https://github.com/DavideCarvalho/adonis-agora-durable/pull/544) [`73e03d8`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/73e03d8ab8edc1280f9131ba5747ce36b45903fe) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Ships the current console: chart tooltips (TanStack Charts) and ⌘K navigation to pages and consoles. The console is bundled into this package, so the dashboard-only release did not reach apps.

- [#570](https://github.com/DavideCarvalho/adonis-agora-durable/pull/570) [`84a0b47`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/84a0b47c0542c3379adc5fc7804c5b601568c443) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `config/durable.ts` describes what the selected drivers run on under `Symbol.for('@adonis-agora/stack')`: the Lucid store (`run history`), the db transport (`queues`), the queue transport's worker-key table (`worker keys`), a bullmq transport's Redis (`queues`), and the Redis admission (`admission`) and control plane (`control plane`). The provider resolves the default Lucid connection and its client, so telescope's Architecture page shows them with no extra code.

- [#572](https://github.com/DavideCarvalho/adonis-agora-durable/pull/572) [`b53cc24`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b53cc24321aaa433a62bf8d05d285a5e1ad13158) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A transport or control plane wrapped by another lib (`encryptedTransport` from `@adonis-agora/crypto-integrations` is a `Proxy`) keeps its infrastructure on telescope's Architecture page: the stack hints also ride on the factory under `Symbol.for('@adonis-agora/durable:stack-hints')`, which a wrapper passes through.

- [#583](https://github.com/DavideCarvalho/adonis-agora-durable/pull/583) [`a5243fa`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a5243fa57e083430b2cd20f831915188c9f0fc3e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A dispatched `ctx.step` with `timeoutMs` no longer waits the whole `timeoutMs` when another engine instance consumes its result ([#575](https://github.com/DavideCarvalho/adonis-agora-durable/issues/575)). The awaiting instance now ends its wait from the settled checkpoint: at once on the other instance's `step.completed` broadcast (control plane), or at the next checkpoint read (new engine option `remoteResultPollMs`, default 1000 ms, `0` off). The dispatch also asks for its result back on the awaiting instance when the transport routes replies, and a failure settled by another instance now fails the step instead of re-dispatching it.

- [#494](https://github.com/DavideCarvalho/adonis-agora-durable/pull/494) [`ecf801b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ecf801bbede4ba7156d2f939797c52e6e59107e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db and queue transports no longer hand work to a handler that they claimed after shutdown began. A poll already in flight when `stop()`/`close()` was called could claim a row or pop a job that arrived meanwhile and run it while the pod was going away (or after a run-queue consumer's own `stop()` resolved). Every claiming loop now gives back what it claimed once the transport (or the loop) is stopping: the db transport's results, heartbeat, control and message loops (decisions, step events, start-run, run requests and replies, tenant events) and its run queue on a transport stop, and every queue-transport loop (tasks, results, heartbeats, control, run queue and the tenant protocol). The db task loop already did.

- [#485](https://github.com/DavideCarvalho/adonis-agora-durable/pull/485) [`62466b7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62466b763adaab309d83cc4d35ed4278854ab4e9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The suspend a thin-worker workflow op (`WorkflowTurnCtx.step`, `sleep`, `waitSignal`, `gatherCalls`, …) throws is now a control-flow signal: `isWorkflowControlFlowSignal(error)` returns `true` for it, so a `catch` in the body can rethrow it instead of running cleanup that emits extra commands into the turn.

- [#483](https://github.com/DavideCarvalho/adonis-agora-durable/pull/483) [`20e8c51`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/20e8c510e1acc592f548c20a7e84615913a663f8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `engine.waitForRun` (and the blocking `Workflow.start()` built on it) now re-reads the run every 250 ms while it waits, so it resolves when the run settles on another pod even without a control plane. Set the interval with `waitForRunPollMs` in `config/durable.ts` or `{ pollMs }` on the call; `0` turns the re-read off. A `blocked` run no longer settles the default wait: the engine re-drives it once a capable worker appears, so the wait continues (bound it with `timeoutMs`).

- [#563](https://github.com/DavideCarvalho/adonis-agora-durable/pull/563) [`e208f50`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e208f50c860e73aa603ee5ef5ea59607c49099df) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant token capabilities accept wildcards, with the Agora-wide rule (new export `capabilityAllows(granted, required)`): a `*` segment matches one segment and a trailing `*` matches the rest. Stamping a run with a customer tenant is allowed by `tenancy:<id>`, `tenancy:*` or `*`. Tokens holding `*` (previously ignored for tenancy) can now stamp any tenant; a token with only `tenancy:<id>` still can't stamp another one (the run starts with no tenant, as before).

## 1.0.0-rc.45

### Minor Changes

- [`ba0f22d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ba0f22dc990f18111eb747bea1f5c792e00af80a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console commands are authenticated (found in an internal security audit; the same contract as every Agora lib's console). Until now anything that could publish on `<prefix>-console` could cancel any run, retry it with any input, send signals and updates, complete or fail human tasks, and pause or trigger schedules, under a self-asserted `actor`, and could answer for the app.
  
  **Breaking:**
  
  - The console channel is validated at boot but opened only after it, in the web server or when a `durable:work` loop starts: a one-off ace command no longer subscribes to it (it used to, in every environment).
  - A refused message on the command channel (garbage, forged, undecryptable) is logged once per reason (`console commands: refused a command (<reason>)`, uniform reasons) and dropped: it never crashes the app. Token modes show the command key's short id (`sealed to key <id>`) on both sides. Boot errors are `ConsoleAuthConfigError`s with the uniform Agora wording; boot logs end with `; actions on` / `; actions off (…)` and never print a public key.
  - An app answers no unauthenticated console command, and `consoleCommands` with no way to authenticate **fails the boot** (web; an ace command only logs it), naming the options. `RedisControlPlane#onConsoleCommand` / `#sendConsoleCommand` and `answerConsoleCommands` refuse to run without authentication.
  - **`consoleCommands.actions`** (new, default `false`): every action answers `403` until the app sets `actions: true`. Reads (schedules, worker health, lifecycle links, events) are answered either way.
  - **Capabilities on every command:** the console always sends the viewer's capabilities (its `authorize` may now return `capabilities` or `access: 'read'`, kept to durable's console set; otherwise the full set), and the app refuses a command without them (`403`, code `capabilities-required`). Every verb needs its capability, reads included: `durable:read`, `durable:runs:write`, `durable:tasks:write`, `durable:schedules:write`; `durable:console:read` / `durable:console:write` group them (write implies read), and `durable:console:*`, `durable:*` or `*` grant all. One canonical matcher (`console_capabilities.ts`, identical across the Agora libs) checks tokens, viewers and the UI: a `*` anywhere but a literal alias or the last segment of a `durable:` grant (`*:console:*`, `durable:*:write`, `*:read`) grants nothing. In token mode the token's capabilities apply too.
  - A console entry with no authentication now **fails the console's boot** unless it says `actions: false` (browse-only), instead of silently degrading to browse-only. The console-side options live on the entry's control plane: `apps.<key>.controlPlane = controlPlanes.redis({ connection, prefix, secret | token + publicKey | crypto, partition })`; `actions` stays on the entry.
  - **The viewer's capabilities also apply to the console's own app:** an `authorize` that returns `capabilities` (or `access: 'read'`) refuses the actions the viewer lacks locally too (`403`, "the viewer lacks …"), and the console disables them. Without them, full access as before.
  - **Tenant tokens: partition rule.** A classic token must be for this app (`consoleCommands.partition`, by default its crypto partition, else its namespace). On a control plane a console acts on the control plane's own runs by default; acting across tenants (and accepting a tenant app's token, confined to its runs) takes an explicit `consoleCommands.apps` list.
  - `console_authorize.ts` is now the Agora-wide contract (identical in every lib): `normalizeConsoleAuthorizeResult` / `ConsoleAuthorizeDecision` (with `status`), `access`, fail-closed `apps`/`tenants`/`capabilities`; `resolveConsoleAuthorize` returns that decision. Durable's previous shape stays available as `normalizeConsoleDecision` / `resolveConsoleGate` / `ConsoleDecision`.
  
  **Zero config with the other Agora libs:**
  
  - **`@adonis-agora/crypto` booted in the app** (detected through its `agora.crypto` binding, never imported): commands are sealed with the key **`console-durable`** (`aes256-gcm`, in the owning app's partition) with no line of config on either side. The Hub (crypto embedded) seals in process for each app's `apps.<key>.controlPlane.partition` (default: its key) and creates the key at boot when missing (never failing it); a console that is a crypto tenant asks the server to seal for the app (`crypto:seal:console-*`). The app opens its own `console-*` keys with its own crypto client and no grant; on a crypto tenant a missing key is one info line (the server provisions it on the console's first seal), a refused or unreachable server a warning. `crypto: false` turns it off; an explicit option is used as given.
  - **`@adonis-agora/authkit-client` with calls between apps** (its `authkit.client` binding): the console adds an app-call token for the app to each sealed command and the app verifies it; its audience binds it to the app, and its capabilities cap the command. `token: false` (console) / `verifyTenant: false` (app) turn it off.
  - Each side logs its resolved mode(s) once at boot (`console commands: …`, `console commands to "<app>": …`); `agora:doctor` gains `durable.console-commands` (the resolved mode of each side) and the deep `durable.console-commands-key` (the key exists and seals/opens). The APP_KEY-sealed token mode stays available alongside crypto when a verifier and an APP_KEY exist.
  
  **Explicit modes (bring your own):** `crypto` (`{ cipher, key?, owns? }`: `@adonis-agora/crypto` or any KMS, `owns` recognising its ciphertext), authkit/own token (`controlPlane.token` sealed to the app's `publicKey`, derived from its `APP_KEY` and printed by the new `node ace durable:console-key`; `consoleCommands.verifyTenant`, a control plane's own `verifyTenant` by default), or a shared `secret` (HMAC). In every mode an action over a minute old is refused, a replay runs at most once, and a forged answer is ignored. On a `control-plane`, actions are confined to the runs, schedules and worker groups of `consoleCommands.apps` when listed (and of the token's app), including `republishLifecycle({ workflow })` backfills on an app-scoped console.
  
  **Run detail ETag:** the `ETag` of `GET /runs/:id` no longer hashes the run's `input`, `output`, `error` or `searchAttributes` (an unkeyed hash a viewer of redacted runs could test guesses against offline); it covers the run's identity and state, its checkpoint buckets and the summarize threshold.
  
  New exports: `ConsoleCommandAuthOptions`, `ConsoleCryptoOptions`, `consoleCommandPublicKey`, `ConsoleCipher`, `CONSOLE_CRYPTO_KEY`, `ConsoleChannelError`, `UNAUTHORIZED_CONSOLE`, `UNSIGNED_CHANNEL`, `DurableConsoleCommandsConfig`, and from `/dashboard` `DURABLE_CONSOLE_CAPABILITIES`, `DURABLE_CONSOLE_FULL_CAPABILITIES`, `CONSOLE_VERB_CAPABILITY`, `consoleVerbAllowed`, `viewerConsoleCapabilities`, `viewerScopedDashboardEngine`, `FEDERATED_FORBIDDEN`, `CAPABILITIES_REQUIRED`, `AnswerConsoleCommandsOptions`, `normalizeConsoleAuthorizeResult`, `ConsoleAuthorizeDecision`, `ConsoleAccess`, `resolveConsoleGate`; `ConsoleSideOptions`.
  
  **Ace commands exit again (fix, predates this change):** on an `@adonisjs/redis` connection the control plane's subscriber connection (opened by `RedisConnection.subscribe`) was never given back, so `node ace …` commands could hang after finishing. `RedisControlPlane#close()` now unsubscribes its own channels and patterns there and closes the subscriber when nothing else listens on it; and a console/REPL process no longer subscribes to the control plane at all (it still publishes) until it becomes a worker (`durable:work`, via `engine.startConsumers()`).
  
  **authkit key directory:** in token mode an app publishes its command public key to authkit's key directory (`console:durable`, public half only) when its authkit client has one, and a console with a token and no `controlPlane.publicKey` seals to the key it finds there; an explicit `publicKey` still wins.
  
  **Mixed Hubs:** with crypto and authkit's key directory both available, the console picks each app's mode at its first action (token when the app published a key, else crypto; cached 5 minutes, re-decided when the app does not answer). In crypto mode a failing app-call token no longer blocks the action (sent crypto-only, one warning, retried after 5 minutes). `APP_KEY` is read from `config/app.ts`, then `config/encryption.ts`'s default entry, then the environment. The boot error names authkit's `service` as a way in; a crypto tenant checks its key with crypto's `hasKey` when available (no audit noise).

## 1.0.0-rc.44

### Minor Changes

- [#601](https://github.com/DavideCarvalho/adonis-agora-durable/pull/601) [`9370dfc`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9370dfc0bf6997660696b9b4d7dcd8bda6ee34fa) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `createDurableTables` now creates `durable_runs_retention_idx` on `(status, updated_at, workflow)`
  (Postgres: `CONCURRENTLY` after the boot's schema lock; elsewhere a plain index), and
  `DURABLE_SCHEMA_REVISION` goes to 8 so every existing install runs the full check once and picks it
  up.
  
  It is what the retention sweep reads. A pass asks for `status IN (…) AND updated_at <= cutoff`
  (+ a `workflow IN (…)` when the policy is scoped); with no index that was a full scan of the runs
  table on every pass, once a minute. On a 36 568-run / 669 MB install it read ~160 MB of buffers per
  pass, 674 passes a day — 372 s of database time, 76 passes over 1 s, one at 8.9 s — to delete nothing,
  since a healthy install expires a handful of runs a day. Measured on a production-shaped table: a
  scoped pass with nothing expired goes 40.9 → 0.47 ms (13.1 k buffers → 8); a pass with a full
  backlog 67.9 → 18.6 ms. Dropping `updated_at` from the index falls back to a Seq Scan, and dropping
  `workflow` makes a scoped pass fetch 21 k heap rows to filter them away.
  
  The write cost was measured rather than assumed: `workflow` does not change per run, and `updated_at`
  is only rewritten by a terminal settle, which already rewrites `status` — indexed since the first
  schema. So the index adds an entry to an already non-HOT write and converts no HOT update into a
  non-HOT one. The lease CAS (2 296/day, 100% HOT) is unchanged; a settle is 1.19 → 1.25 ms and +150 B
  of WAL/row (~110 kB/day at 703 settles/day). Nothing in the engine rewrites `updated_at` alone, which
  is the only shape that would pay.
  
  New exports: `RUN_RETENTION_INDEX`, `RUN_RETENTION_INDEX_COLUMNS` and `ensureBootIndexes` (the
  `CONCURRENTLY` builder both boot indexes now go through; `ensureLifecyclePendingIndex` stays and
  delegates to it).

## 1.0.0-rc.43

### Patch Changes

- [#583](https://github.com/DavideCarvalho/adonis-agora-durable/pull/583) [`a5243fa`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a5243fa57e083430b2cd20f831915188c9f0fc3e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A dispatched `ctx.step` with `timeoutMs` no longer waits the whole `timeoutMs` when another engine instance consumes its result ([#575](https://github.com/DavideCarvalho/adonis-agora-durable/issues/575)). The awaiting instance now ends its wait from the settled checkpoint: at once on the other instance's `step.completed` broadcast (control plane), or at the next checkpoint read (new engine option `remoteResultPollMs`, default 1000 ms, `0` off). The dispatch also asks for its result back on the awaiting instance when the transport routes replies, and a failure settled by another instance now fails the step instead of re-dispatching it.

## 1.0.0-rc.42

### Minor Changes

- [#581](https://github.com/DavideCarvalho/adonis-agora-durable/pull/581) [`c8fcbde`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8fcbdea1cd3384707f6e0d624e1c06422276dc0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Timestamps: ships the console's new run Created/Updated fields, and the state-store conformance suite now asserts that `createdAt` never moves (runs: through `updateRun` / `updateRunIf`; schedules: through `updateSchedule`) while `updatedAt` follows each write to the millisecond. The bundled stores already pass; no schema change.

## 1.0.0-rc.41

### Patch Changes

- [#574](https://github.com/DavideCarvalho/adonis-agora-durable/pull/574) [`c5f4f3c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5f4f3c1926587ce812b305672730d401326c561) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Ship the console with the shared App/Organization picker (kit `ScopeMenu`, with its accessible "App: <label>" name, hint search, clamped highlight and focus return).

## 1.0.0-rc.40

### Patch Changes

- [#572](https://github.com/DavideCarvalho/adonis-agora-durable/pull/572) [`b53cc24`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b53cc24321aaa433a62bf8d05d285a5e1ad13158) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A transport or control plane wrapped by another lib (`encryptedTransport` from `@adonis-agora/crypto-integrations` is a `Proxy`) keeps its infrastructure on telescope's Architecture page: the stack hints also ride on the factory under `Symbol.for('@adonis-agora/durable:stack-hints')`, which a wrapper passes through.

## 1.0.0-rc.39

### Patch Changes

- [#570](https://github.com/DavideCarvalho/adonis-agora-durable/pull/570) [`84a0b47`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/84a0b47c0542c3379adc5fc7804c5b601568c443) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `config/durable.ts` describes what the selected drivers run on under `Symbol.for('@adonis-agora/stack')`: the Lucid store (`run history`), the db transport (`queues`), the queue transport's worker-key table (`worker keys`), a bullmq transport's Redis (`queues`), and the Redis admission (`admission`) and control plane (`control plane`). The provider resolves the default Lucid connection and its client, so telescope's Architecture page shows them with no extra code.

## 1.0.0-rc.38

### Patch Changes

- [#567](https://github.com/DavideCarvalho/adonis-agora-durable/pull/567) [`bb3ffa5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/bb3ffa553100dd6a351bc7717e1e7d528f45994b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: the App selector says which apps are federated, and who runs actions on them. `GET /apps` now gives each `apps[]` entry `mode: 'federated'` and `actions` (`'app'`: actions are sent to that app, which runs them; `'none'`: a built control plane that cannot carry console commands, so the console only browses that app). The selector tags federated apps (and the trigger, when one is picked), every page shows a notice while a federated app is picked, and with `actions: 'none'` the run, wait, bulk and schedule actions are disabled with the reason. Older servers omit both fields and the console behaves as before.

## 1.0.0-rc.37

### Patch Changes

- [#564](https://github.com/DavideCarvalho/adonis-agora-durable/pull/564) [`7762db3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7762db30326150b4172e70771ceef181c01c5de7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K: arrow keys now visibly move the selection. The highlighted item was styled with a bare `data-selected:` (cmdk marks every item `true` or `false`) and with the dialog's own surface color, so moving looked like nothing happened.

- [#563](https://github.com/DavideCarvalho/adonis-agora-durable/pull/563) [`e208f50`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e208f50c860e73aa603ee5ef5ea59607c49099df) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant token capabilities accept wildcards, with the Agora-wide rule (new export `capabilityAllows(granted, required)`): a `*` segment matches one segment and a trailing `*` matches the rest. Stamping a run with a customer tenant is allowed by `tenancy:<id>`, `tenancy:*` or `*`. Tokens holding `*` (previously ignored for tenancy) can now stamp any tenant; a token with only `tenancy:<id>` still can't stamp another one (the run starts with no tenant, as before).

## 1.0.0-rc.36

### Minor Changes

- [#561](https://github.com/DavideCarvalho/adonis-agora-durable/pull/561) [`9d328ff`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9d328ff5444be6f53449798856dfd87abf2700f7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Federated console: one app's durable console can show the runs of other apps that keep their own store and engine. List them under `apps` in `config/durable_dashboard.ts` (each with that app's `store` and `controlPlane`); the console gets an app selector (`?app=<key>` in the URL), reads the picked app's runs from its store, and sends every action on them (cancel, retry, signal, resume, fix-and-replay, schedule pause/trigger, worker health) to that app's engine over its control plane, where exactly one instance runs it. The owning app opts in with `consoleCommands: true` in its `config/durable.ts`. `controlPlanes.redis` carries the new console commands; an `authorize` that grants `apps` as a list also hides the federated apps it does not name.

## 1.0.0-rc.35

### Minor Changes

- [#560](https://github.com/DavideCarvalho/adonis-agora-durable/pull/560) [`b971790`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b971790241f443da1aa8b212addd5101c006a2ac) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The runs board pages by cursor, so loading more no longer re-reads the runs above or counts the table on every page.
  
  - `GET /runs` accepts `first`/`after` and answers `{ data, meta: { nextCursor, prevCursor, hasNext, hasPrev }, statuses }`. It seeks past the last run's `(createdAt, id)` with no `countRuns`. `page`/`size` keep the offset envelope and its `total`.
  - `RunQuery.after: { createdAt, id }` (new type `RunListPosition`) pages by position: strictly past it in `(createdAt DESC, id DESC)` order, `page` ignored. Both built-in stores implement it. `listRuns` now breaks ties on `createdAt` by `id`, so runs created in the same millisecond keep one order across pages. A store that ignores `after` ends the board's listing instead of repeating runs.
  - The board's infinite scroll follows `nextCursor`. Its header shows the loaded count (`120+ runs`) instead of a total.
  - New migration `add_durable_run_list_indexes` (published by `configure`), plus `createDurableRunListIndexes` / `dropDurableRunListIndexes`. It adds `(status, created_at, id)` on the runs table for the status chips, built `CONCURRENTLY` on Postgres. Opt-in: run it once on existing installs (see the Lucid store docs).

## 1.0.0-rc.34

### Minor Changes

- [#559](https://github.com/DavideCarvalho/adonis-agora-durable/pull/559) [`1997975`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/1997975fb5a7ccae2d0b49c080097ea684a5b62c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Telescope's "Slowest jobs" panel can rank durable steps.
  
  - `step.completed` / `step.failed` entries carry the step's duration as the entry's `durationMs` (the diagnostics bridge now stamps it on the envelope; the watcher falls back to the payload's), and their family names the step: `durable:step.completed:<step name>`. Other events keep `durable:<type>`.
  - `durableTelescopeExtension()` registers the tagging watcher at boot (unless one is already wired), and the watcher names `durable` in Telescope's watcher list. On a control plane it is also listed as a watcher run for the tenants, so the console knows durable is reporting for each app in view (`@adonis-agora/telescope` 1.0.0-rc.31+; older versions ignore it).
  - New exports from `@adonis-agora/durable/telescope`: `durableEntryFamily`, `registerAutoWatcher`.

## 1.0.0-rc.33

### Minor Changes

- [#555](https://github.com/DavideCarvalho/adonis-agora-durable/pull/555) [`9c8ad7d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9c8ad7dfbc229de85f429cb4908f6e3d24660f71) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `transports.bullmq({ taskQueues: 'grouped' })`: every step and workflow handler of a partition shares ONE BullMQ queue, `<P>-taskgroup` (`<P>-taskgroup@<partition>`), consumed by one `Worker` that routes each job by the routing token it carries, instead of one queue, one `Worker` and one blocking connection per handler. Idle polling, stalled checks and connections no longer grow with the number of handlers: with 85 handlers in one process, idle Redis commands went from 45.5 to 3.7 per second (30.0 to 2.7 with `stalledInterval: 120_000`) and connections from 190 to 20, while a three-step run costs about 4% more commands (425 instead of 408). The default stays `'per-handler'`, the layout the NestJS and Python SDKs read.
  
  Each handler keeps its own `concurrency` (fixed or adaptive) through an in-process limiter: the shared worker runs up to twice the sum of the handlers' limits, a job of a handler at its limit waits in the worker (one limit's worth at most), and the rest go back on the queue with a growing delay, so one handler's backlog cannot starve the others. Priority, partitions, step timeouts, crash recovery, the shutdown hand-back and the per-handler worker registry are unchanged. A process that takes a job for a handler it does not register hands it back (delayed 10s) and reports it once through `onError`, so every process consuming a partition's grouped queue must register the same handlers. `groupHealth` reports each handler's share of the shared queue, with new optional `GroupHealth.queue`, `queueDepth` and `depthSampled`.
  
  New `taskQueueDrain` (default `true` with `'grouped'`, `false` otherwise; `{ intervalMs }`, default 60s) keeps a rolling deploy safe: a process also consumes the other layout's queues of the handlers it serves while they hold jobs (waiting, delayed, retrying, or left active by a crashed worker), found with one `EXISTS` per interval over all of them, and stops each drain worker once its queue is empty. Switching back to `'per-handler'` with `taskQueueDrain: true` drains the grouped queue the same way.

## 1.0.0-rc.32

### Minor Changes

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `transports.bullmq({ stalledInterval })`, passed to every BullMQ `Worker`: how often (ms) each worker checks its queue for jobs of a crashed worker. The default stays BullMQ's 30s. The check is about half of an idle queue's Redis commands, so a fleet with many step queues can raise it (120s saved about 0.17 commands per second per queue) at the cost of a crashed worker's in-flight steps waiting up to that long, plus the 30s job lock, before another worker picks them up. `createBullMQDeps` takes it as a new optional fourth argument.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - An idle worker loop now ticks less often: after a tick that finds nothing it waits 2s, 4s, then 5s between ticks (`--max-idle-interval` on `durable:work`, `worker.maxIdleIntervalMs` for the embedded loop, `maxIdleIntervalMs` on `runWorkerLoop`), and goes back to the regular tick as soon as there is work. It never waits past a known due time: before a longer wait it reads when the next timer, wake request or persisted schedule is due, and the next window of the config `schedules`. A run enqueued on another instance (control-plane nudge) ends the wait at once, and a run starting or finishing a turn in the process brings back the regular tick. An engine with neither a run queue nor a control plane keeps the fixed tick. Idle Postgres load per worker went from 5.3 to 1.7 statements per second.
  
  New optional `StateStore.nextDueTimerAt(namespace?)` (the Lucid and in-memory stores implement it; a store without it keeps the fixed tick) and `engine.onIdleWake(listener)`.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Postgres: the worker's listing of settled runs that still owe a lifecycle event (every 10s) now reads a partial index, `durable_runs_lifecycle_pending_idx`, instead of the whole runs table (measured 29 ms → 0.014 ms on a 138k-run table). The schema check builds it with `CREATE INDEX CONCURRENTLY` once the locked check is done, so writes to the runs table go on meanwhile, and records schema revision 7 only once the index is valid (a failed build logs a warning and the next boot retries). With `autoSchema: false`, add a migration that calls `createDurableTables`, or create the index yourself (the SQL is in the Lucid store docs). MySQL and SQLite are unchanged.

- [#554](https://github.com/DavideCarvalho/adonis-agora-durable/pull/554) [`234225c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/234225c793ed0312d010a58e66489ff7c8d7ae2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The BullMQ worker registry now costs one Redis write per worker instance per beat and one read per process every 30s, whatever the number of handlers. Each instance keeps one field of `<P>-workers:instances` listing every token it serves, rewritten once per 10s beat, instead of a `SET` and an `HSET` per token. Every reader in a process (dispatch routing, worker health, the fleet's announced subscriptions) shares one `HGETALL` of that hash, reused for up to 30s; a process sees its own new handlers at once, and the engine still reads fresh before it parks a run as blocked. With 85 handlers the registry went from about 36 Redis commands per second to about 6 with the defaults, and to about 0.3 with `legacyWrites: false`.
  
  To keep a rolling deploy visible both ways, workers still write the keys 1.0.0-rc.31 and older read (the per-instance keys and the rc.31 per-token hashes), now refreshed every `workerRegistry.legacyWriteIntervalMs` (30s) and living 90s, and engines still walk the per-instance keys of older workers (`legacyScan`, which now reads 10k keys per `SCAN` call). New `workerRegistry.legacyWrites` (default `true`): set it to `false` once every process that reads the registry runs this version, then `legacyScan: false` once every worker does.

## 1.0.0-rc.31

### Minor Changes

- [#551](https://github.com/DavideCarvalho/adonis-agora-durable/pull/551) [`c8a7be3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c8a7be3ca30d13ca698d5d015cc32675177fe897) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The BullMQ transport no longer walks the Redis keyspace with `SCAN` to find workers. Workers now write their liveness and handshake descriptors to one hash per routing token (`<P>-workers:heartbeats:<token>`, `<P>-workers:descriptors:<token>`), listed in `<P>-workers:tokens`, and the engine reads them with one `HGETALL` per token. Workers still write the per-instance `<P>-worker-heartbeat:*` / `<P>-worker-descriptor:*` keys, so older engines keep seeing them. To see workers that write only those keys (older versions, the NestJS and Python SDKs), the engine walks them once, shared by the whole process, at most every `workerRegistry.legacyScanIntervalMs` (60s). A cached heartbeat read is now reused for 5s instead of 1s, and a worker that shuts down cleanly removes its entries.
  
  New `transports.bullmq({ workerRegistry: { legacyScan, legacyScanIntervalMs, connection } })`: set `legacyScan: false` once every worker runs this version, and pass `connection` to keep the registry hashes on another Redis db.

## 1.0.0-rc.30

### Patch Changes

- [#552](https://github.com/DavideCarvalho/adonis-agora-durable/pull/552) [`e732e99`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e732e990815a5c02fe532fcedcf82802fabec6a0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fewer Redis and database round trips from an idle fleet:
  
  - The worker loop reads settled runs that still owe a lifecycle event once every 10 s instead of on every 1 s tick. That read filters runs by tag, which no index serves, so on a large runs table it was a scan per second per process. `engine.sweepLifecycleEvents(now, limit, { owed: false })` does only the per-tick part (registry row, subscription snapshot, run waiters); calling it without the option is unchanged.
  - `transports.bullmq({ drainDelay })`: how long (seconds) a worker blocks on an empty queue before polling it again. Default `30` (BullMQ's own default is `5`). New and delayed jobs still wake the worker at once, so only idle queues are polled less often.

## 1.0.0-rc.29

### Minor Changes

- [#549](https://github.com/DavideCarvalho/adonis-agora-durable/pull/549) [`fefa5a2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fefa5a251399a043855cb5c47fbfc40e7c888668) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A control plane is now the one place every tenant's workflow lifecycle is recorded. Its diagnostics bridge stamps each event of a tenant's run, step events included, with `app` (the tenant's partition) and emits it in the run's trace (`runTraceId(runId)`); on a control plane the provider also registers the tagging Telescope watcher, which tags those entries `app:<partition>` next to `lib:durable`. A tenant pod still emits no lifecycle events of its own, and now runs each step and workflow turn in its run's trace when Telescope is loaded, so what it records inside a step joins the control plane's entries on `trace:<id>`. Every `durable.*` Telescope data provider takes `{ app }` to show one tenant. Standalone apps are unchanged.
  
  The control plane passes the tenant on the diagnostics envelope (`emit(…, { app })`, `@adonis-agora/diagnostics` 1.0.0-rc.6+), and fills in the run's partition as `namespace` on the step events it forwards; the tagging watcher tags `app:` from the envelope first. The console's `authorize` may return `apps: '*' | string[]` (the shape every Agora console takes): with a list, listings, counts, namespace filters, run reads, live tail, every action, worker health and schedules are limited to those apps.

## 1.0.0-rc.28

### Patch Changes

- [#544](https://github.com/DavideCarvalho/adonis-agora-durable/pull/544) [`73e03d8`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/73e03d8ab8edc1280f9131ba5747ce36b45903fe) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Ships the current console: chart tooltips (TanStack Charts) and ⌘K navigation to pages and consoles. The console is bundled into this package, so the dashboard-only release did not reach apps.

## 1.0.0-rc.27

### Patch Changes

- [#542](https://github.com/DavideCarvalho/adonis-agora-durable/pull/542) [`b240a73`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b240a732a1b222905ec6ed817b80581def23d61e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `overlap: 'skip'` letting a second run start every other window. It only checked the window just before the current one, which never has a run when it was itself skipped, so a long run had a new copy started next to it every two windows. A schedule with `overlap: 'skip'` now starts no window while any earlier run of it is still in flight (pending, running, suspended, blocked or cancelling), including runs started before a restart or by another instance. `overlap: 'skip'` now also applies to `cron` schedules (it was silently ignored there), and a `backfill` under `'skip'` catches up one window at a time.

## 1.0.0-rc.26

### Minor Changes

- [#535](https://github.com/DavideCarvalho/adonis-agora-durable/pull/535) [`628a753`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/628a7531b3d96aca3266e0510405947804d51611) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant auth follows the Agora topology convention, the same in every lib with a control plane. Breaking, with no aliases:
  
  - `verifyTenant` returns `{ partition, environment?, capabilities }` (was `{ tenant, capabilities? }`) and receives `{ token, partition? }` (was `{ token, tenant? }`). A verifier that returns the old `{ tenant }` shape fails the request instead of accepting it. Types: `VerifiedTenant` (new shape), `TenantVerifierRequest` (was `TenantVerifierInput`). authkit-client's `authkitTenantVerifier({ issuer, resource: 'urn:agora:durable' })` plugs in as-is, on any server.
  - A tenant pod's `partition` moves into the `tenant` block: `tenant: { partition, token, url? }`. `defineConfig` throws at boot on the old top-level `partition`. `tenant.token` also accepts an object with `get()`.
  - `hmacTenantVerifier(secret, capabilities)` is replaced by `sharedSecretVerifier({ partitions })`: one secret per partition (a string, a list for rotation, or `{ secret, environment?, capabilities? }`). A pod sends its partition's secret, or a `signTenantToken(partition, secret, { ttlMs })` token signed with it.
  
  The "Authenticate tenants" guide now uses `authkitTenantVerifier` / `authkitTenantToken` from `@adonis-agora/authkit-client` instead of the copy-paste OIDC recipe, and works with authkit on another server. Durable does not depend on authkit.

## 1.0.0-rc.25

### Patch Changes

- [#532](https://github.com/DavideCarvalho/adonis-agora-durable/pull/532) [`f0bd40e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0bd40e7fd272e2f9fd576f3ddd285cf6144d855) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console sidebar matches the old authkit admin console exactly (Agora console kit): nav rows are 32px with no gap between them, section labels and the brand/switcher header use authkit's spacing, the footer role shows as sent (no forced uppercase), and the theme toggle sits left-aligned with a 13px icon next to a 26px sign-out button.

- [#530](https://github.com/DavideCarvalho/adonis-agora-durable/pull/530) [`30dd3e6`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/30dd3e6527da2e80bc246a8fe2250a9b662fdd4e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fail at boot when two copies of `@adonis-agora/durable` are loaded in one process (for example two pnpm peer-resolution variants), naming both installs and the fix, instead of failing later with `Cannot construct "[class WorkflowEngine]" class`. `node ace agora:doctor` reports the same problem as the new `durable.single-copy` check.

## 1.0.0-rc.24

### Patch Changes

- [#526](https://github.com/DavideCarvalho/adonis-agora-durable/pull/526) [`8b9f48a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8b9f48aaec0faf03c646fb07c14ca2601dcacc6b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Server: the `agora.consoles` registry accepts the `flags` and `cms` icon keys, so those consoles show their own tile instead of `generic`. Console: the console switcher shows the CMS console with its own orange tile and glyph, and the kit gains a 16px `DocumentIcon`; the collapsible nav section toggle has a test pinning its focus ring (Agora console kit round 3).

## 1.0.0-rc.23

### Patch Changes

- [#525](https://github.com/DavideCarvalho/adonis-agora-durable/pull/525) [`c5c0aa2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c5c0aa24ed7fde78d91cfd97a35497d4142e11d1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ⌘K shows its loading state: a spinner in the search box while a request is in flight, skeleton rows until the first answer, earlier hits kept but dimmed during a re-search, "Nothing found" only after an empty answer, and a quiet "didn't answer" line with Retry when the search fails. Synced with the shared console kit (DataTable `rowClassName`/`subRow`, ⌘K console-local `commands`, collapsible nav sections).

## 1.0.0-rc.22

### Patch Changes

- [#524](https://github.com/DavideCarvalho/adonis-agora-durable/pull/524) [`051e698`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/051e6981c22d11350e4353c581acbd65178233ab) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console footer: the signed-in user's role now shows when no `viewer` hook is set. The structural read of `ctx.auth.user` takes `role`, `roles` (strings, `{ name }` or authz `{ role }` rows) and `globalRoles`, plus the global roles of authkit's per-request identity on `ctx.authkit` (read structurally, 250 ms cap). One role is shown: an admin-like one first, else the first.
  
  Console: inline SVG favicon in the console accent, so the browser no longer probes `/favicon.ico` and logs a 404 in the host app.

## 1.0.0-rc.21

### Patch Changes

- [#523](https://github.com/DavideCarvalho/adonis-agora-durable/pull/523) [`f20e28d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f20e28d28e674d5d5a4f63b8223aae52a2b9dc5f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `durable:runs:bulk --dry-run` lists every run the action would touch (up to 500, paging the listing) instead of the first 200, and its table shows the same liveness columns as `durable:runs`.

## 1.0.0-rc.20

### Major Changes

- [#522](https://github.com/DavideCarvalho/adonis-agora-durable/pull/522) [`74d8fed`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/74d8fed9ebf899abd568331d73471eafcba0a8a0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Everything the durable console does is now an ace command, running the console's own handlers (same validation, tenant scope, redaction and audit). New: `durable:runs:show`, `durable:runs:fan`, `durable:runs:values`, `durable:runs:event`, `durable:runs:replay`, `durable:runs:redispatch`, `durable:runs:cancel`, `durable:runs:continue`, `durable:runs:signal`, `durable:runs:update`, `durable:runs:bulk`, `durable:tasks:complete`, `durable:tasks:fail`, `durable:schedules`, `durable:schedules:pause`, `durable:schedules:resume`, `durable:schedules:trigger`, `durable:workers`, `durable:health` and `durable:workflows:lifecycle`. Lists and shows take `--json`; every command takes `--tenant` when tenancy is on; cancel, redispatch, task fail and bulk ask for confirmation unless `--force` (and refuse without a terminal), bulk has `--dry-run`. Actions are recorded through the console's `audit` hook with the actor `cli:<os user>` and the method `CLI`.
  
  Breaking: `durable:retry` is renamed `durable:runs:retry` (no alias). `durable:runs` reads through the console's `GET /runs`: it takes the console's filters (`--status` and `--workflow` accept several values, plus `--tag`, `--namespace`, `--origin`, `--attr`, `--created-after`, `--created-before`) and pages with `--page` / `--size` instead of `--limit`; bare `--stale` now parses. `durable:lifecycle:republish --run` goes through the console's republish route, so an unsettled run is refused. New `engine.flushControl()` waits for schedule pauses to reach the control plane.

## 1.0.0-rc.19

### Patch Changes

- [#521](https://github.com/DavideCarvalho/adonis-agora-durable/pull/521) [`b87144c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b87144cb021d97dd3ec85c23efce66942a7edc5e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console: the bundled Sora and JetBrains Mono fonts load again. The build dropped their `@font-face` rules (`sideEffects: false`), and their URLs inside the CSS kept the unmounted base path; the console fell back to system fonts.

## 1.0.0-rc.18

### Minor Changes

- [#520](https://github.com/DavideCarvalho/adonis-agora-durable/pull/520) [`094fc6f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/094fc6fabe9f4bca4f6d3cf410b0acf20e3c2275) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console shell: the durable console is rebuilt on the Agora console kit, the shell every `@adonis-agora` console now shares.
  
  - Left sidebar with the brand (the console switcher), nav grouped as MONITOR (Runs, Workers) and OPERATIONS (Schedules, hidden on a tenant deployment), and a footer with the signed-in user, a theme toggle and sign-out. Below 768px the sidebar becomes a drawer.
  - Topbar with the page title, the organization picker, the run-id quick open and ⌘K search across consoles.
  - Workers is now its own page (pods, partitions, starved queues, protocol compatibility, blocked runs) instead of a header popover. The status chips are the Runs page toolbar.
  - Light mode. The theme is remembered per console in localStorage.
  - Fonts are bundled (Space Grotesk, JetBrains Mono); the page no longer loads Google Fonts.
  - Every page and region has its own error boundary with a retry button, shaped skeletons and empty states.
  
  Server: the page's data block gains `search`, `viewer` and `signOut`. The new `viewer(ctx)` config option sets the user row; without it the console reads `ctx.auth.user` when the request is already authenticated. The new `signOut` option takes a POST action path, `{ href }` or `false`; without it the console uses the sign-out an account console announces on the `agora.consoles` registry (`account.signOut`). A POST sign-out carries the request's CSRF token.

## 1.0.0-rc.17

### Major Changes

- [#519](https://github.com/DavideCarvalho/adonis-agora-durable/pull/519) [`b0675e5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b0675e5ed48a9e2e61b7c3e404539829363ec8b4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console's list routes speak the `@adonis-agora/filter` wire format. `GET /api/runs`, `GET /api/runs/:id/fans/:group` and `GET /api/schedules` take filters in `filter[...]` (a filter field sent bare is a `400`, as are unknown fields and operators), `sort` checked against an allow-list (`-createdAt` only on runs, `seq` only on fan members; `key`, `workflow`, `nextFireAt`, `lastFireAt` on schedules), and `page` / `size`, and answer `{ data, meta: { total, perPage, currentPage, lastPage, firstPage } }`. `GET /api/runs` keeps `statuses` next to them and now reports the total (`countRuns`, or a full listing on a port without one). Fan members page by `page` / `size` instead of `offset` / `limit` and filter with `filter[status]=failed` instead of `failed=true`. Schedules gain `filter[workflow]`, `filter[namespace]`, `filter[paused]`. The scope of `POST /api/bulk/:action` and `GET /api/runs/values` is `filter[...]` too (values keeps `groupByCount[limit]` / `[offset]`). `GET /api/workers` answers `{ data }` instead of the bare array, `GET /api/health` `{ data }` instead of `{ groups }`. The console uses `@adonis-agora/filter-client` 1.0 rc. The dev tools `durable_list_fan_members` and `durable_list_schedules` page with `page` / `limit`. Requires `@adonis-agora/filter` 1.0.0-rc.5 or newer. The OpenAPI document declares the new parameters and envelopes.

## 1.0.0-rc.16

### Minor Changes

- [#512](https://github.com/DavideCarvalho/adonis-agora-durable/pull/512) [`a3e57aa`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a3e57aa056a4ed202178e9a0154815c2ff4be87b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `schema` option: the durable tables can live in a database schema of their own (a database on MySQL) while the app's connection keeps its default. Set it once at the top level of `config/durable.ts` (`schema: 'durable'`) for every durable table, or per piece with `stores.lucid({ schema })`, `transports.db({ schema })` and the queue transport's `workerKeysSchema`. Every statement the store, the db transport and the worker-key table issue names the schema, on any connection, the app's own transaction included; nothing changes the connection's `search_path` (which leaks behind PgBouncer in transaction mode). Boot creates the schema when it creates the tables, catalog lookups, the schema-heal lock and index checks are scoped to it, and SQLite with a `schema` fails at boot. `createDurableTables`, `dropDurableTables`, `createDurableTransportTables` and `dropDurableTransportTables` take `{ schema }`, the published migrations carry a `schema` constant, and `agora:doctor --deep` gains a `durable.schema` check. Without `schema`, nothing changes.

## 1.0.0-rc.15

### Patch Changes

- [#511](https://github.com/DavideCarvalho/adonis-agora-durable/pull/511) [`13b6776`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/13b6776c58db0f3b776984e8206a6e4e95d48c41) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db transport's `autoCreate`, the Lucid worker-key store and `createDurableTransportTables` / `dropDurableTransportTables` now create and drop the transport tables on the configured connection (`connection` / `connectionName` / `workerKeysConnection`) instead of always on the default one. The two helpers take an optional `connectionName` second argument, like `createDurableTables`.

## 1.0.0-rc.14

### Minor Changes

- [#507](https://github.com/DavideCarvalho/adonis-agora-durable/pull/507) [`a35cc88`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a35cc8801ee07cba60b4f0d414b549cbaa2623d9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Organizations (tenancy). With tenancy on in `@adonis-agora/context` (or `tenancy` in `config/durable.ts`), every run carries the active tenant (`tenantId`, `tenantKind`; `StartOptions.tenantId` to choose, `null` for none). Child runs, `continueAsNew`, retries, dead-letter runs and persisted schedules keep it, and a run resumed by a timer, a signal or recovery runs with its tenant active again. App-facing reads and control calls (`getRun`, `listRuns`, `cancel`, `signal`, `requeue`, `engine.schedules`, …) only reach the active tenant's runs (another tenant's run reads as missing). New `RunQuery.tenantId` / `tenantIds`, a `tenant` value axis, nullable `tenant_id` / `tenant_kind` columns on runs and schedules (added at boot, schema revision 6), optional `tenantId` / `tenantKind` on the start-run wire message (kept only when the pod's token grants `tenancy:*` or `tenancy:<id>`). Nothing changes until tenancy is turned on.
  
  The console shows the viewer's own organization; `authorize` may return `{ allowed: true, tenants: [...] | '*' }` to grant more, with an Organization picker (`?tenant=`, switches audited) and the organization on each row. The worker-pool filter is now labelled "Namespace".

## 1.0.0-rc.13

### Minor Changes

- [#506](https://github.com/DavideCarvalho/adonis-agora-durable/pull/506) [`affd693`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/affd693c87166eca0f0782531355029e96025a39) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `node ace agora:doctor`: one health check for every installed `@adonis-agora` lib, with `--json`, `--lib`, `--deep`, `--only`, `--strict`, `--verbose` and `--no-boot`; exit `0` (no error), `1` (an error, or a warning with `--strict`) or `2` (the doctor could not run). `node ace durable:doctor` runs durable's checks only: `durable.config`, `durable.verify-tenant`, `durable.tenant-token`, `durable.cron-parser`, `durable.store-tables` (`--deep`), `durable.console-gate`, plus `durable.peers` and `durable.agora-siblings`. New `@adonis-agora/durable/doctor` entry with the checks, read by `--no-boot`.

- [#505](https://github.com/DavideCarvalho/adonis-agora-durable/pull/505) [`4f26653`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4f26653ca10b7dde113a898a8c9d19f7ecdf3e44) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console joins the Agora console switcher. It registers itself in the app's `'agora.consoles'` registry (created by whichever console boots first), and its brand becomes a menu to the other Agora consoles the viewer may open, each checked with that console's own `authorize` (300 ms each, in parallel; `ctx.agoraProbe` is `true` while they run). Ctrl/Cmd-K searches every console the viewer may open; durable answers run ids and workflow names. New routes: `GET <path>/api/consoles` and `GET <path>/api/consoles/search?q=`, behind the console's `authorize`. `registerAgoraConsole` is exported from `@adonis-agora/durable/dashboard` for consoles an app mounts itself. Nothing changes for an app with a single console.

- [#504](https://github.com/DavideCarvalho/adonis-agora-durable/pull/504) [`fcee542`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fcee542faa575256b6e087c7efd0d5c457177fa6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The durable console now serves its data to coding agents on the app's dev MCP endpoint (`/mcp/agora`) when the app registers `@adonis-agora/agent/mcp_provider`. Fourteen `durable_*` tools, gated by the console's own `authorize`: reads (`durable_list_runs`, `durable_get_run`, `durable_list_fan_members`, `durable_count_runs_by`, `durable_get_health`, `durable_list_workers`, `durable_list_schedules`, `durable_get_run_event`) are listed by default and go through the console's `redact` hooks; actions (`durable_retry_run`, `durable_cancel_run`, `durable_continue_run`, `durable_signal_run`, `durable_trigger_schedule`, `durable_pause_schedule`) only when the app opts in, and are recorded by the console's `audit` hook with the actor `mcp:<caller>`. No configuration in this package.
  
  New `anyAuthorize(...authorizers)` in `@adonis-agora/durable/dashboard`: allows a request when any of the given `authorize` forms does, e.g. a console token for MCP clients or a signed-in admin.

## 1.0.0-rc.12

### Minor Changes

- [#502](https://github.com/DavideCarvalho/adonis-agora-durable/pull/502) [`cb9b0dc`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/cb9b0dc88a6c4ba21ee55f0c88a5aad6143dd698) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Tenant authentication works with any auth stack. `tenant.token` now also accepts a function, called before every request so a short-lived token (an OAuth access token, an `@adonisjs/auth` access token read from a vault) can refresh itself; the wire format is unchanged. Two new interfaces, `TenantVerifierContract` (`verify()`) and `TenantCredentialsContract` (`token()`), let you write `verifyTenant` and `tenant.token` as classes: both settings accept a function, a class built through the container (`@inject()` works), a lazy import of one, or an object implementing the contract. `hmacTenantVerifier` and `signTenantToken` are unchanged. A new "Authenticate tenants" guide has working setups for `@adonisjs/auth` access tokens, authkit, any OIDC provider, and HMAC.

## 1.0.0-rc.11

### Major Changes

- [#501](https://github.com/DavideCarvalho/adonis-agora-durable/pull/501) [`7a4df4a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7a4df4aab1b1af3f3e638a404ce2ac974f097a01) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **Breaking: the config's `role` is renamed to `topology`**, with the same values (`'standalone' | 'control-plane' | 'tenant'`), the same default (`'standalone'`) and the same behaviour. No alias: a `role` key in `config/durable.ts` is now a type error, and `defineConfig` throws at boot instead of silently booting it as `standalone`. `role` is reserved across Agora for the split-deployment axis (`'all' | 'api' | 'worker'`); durable covers that with `drive`, `consumers` and `worker.embedded`.
  
  - `StandaloneConfig`, `ControlPlaneConfig` and `TenantConfig` are discriminated on `topology`; `defineConfig` defaults `topology` to `'standalone'`.
  - `StoreRunGateway`'s option is `{ topology }` (was `{ role }`).
  - `dashboardEngineForRole` (from `@adonis-agora/durable/dashboard`) is renamed `dashboardEngineForTopology`.
  - The optional `Transport.useTenantRole()` hook is renamed `useTenantTopology()`; a custom transport that implements it must rename it.
  - `durable:worker`'s warning and the provider's boot errors say `topology`.
  - The docs page "Roles & config" is now [Topology & config](https://davidecarvalho.github.io/agora/docs/durable/cluster/topology-and-config).
  
  Unchanged: `runGateway.topology()` and `GET <path>/api/topology` still answer `{ role, tenant? }`, the wire shape shared with Aviary's `DurableTopology`.

## 1.0.0-rc.10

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

## 1.0.0-rc.9

### Major Changes

- [#496](https://github.com/DavideCarvalho/adonis-agora-durable/pull/496) [`2c9839e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2c9839e59321c7de9f113936aac29478a050e818) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Durable is now the transport behind `@adonis-agora/diagnostics`' `transports.durable()`, and its own `@OnDiagnostic` workflow trigger is removed.
  
  - **New `@adonis-agora/durable/diagnostics` subpath.** With `default: 'durable'` in `config/diagnostics.ts`, every diagnostics listener call runs as a run of the internal `durable.diagnostics.listener` workflow, with the id `diag:<event id>:<listener id>`. The same event never runs a listener twice, even when it is handed over twice or from two processes. The listener runs in the `handle` step with the transport's `retries` / `backoff` / `backoffMs` / `backoffMaxMs` / `jitter` (default: 3 attempts, exponential from 1s, at most 30s). A listener the running process does not know fails the run at once with `E_UNKNOWN_DIAGNOSTICS_LISTENER`. In the console the runs carry the origin `@adonis-agora/diagnostics` and the tags `diagnostics`, `lib:<lib>`, `event:<event>` and `listener:<id>`. They are not echoed back onto the bus as `agora:durable:*` events, so a listener on durable events cannot trigger itself. `@adonis-agora/diagnostics` (1.0.0-rc.1 or later) is a new optional peer, used for types only.
  - **Breaking: `@OnDiagnostic`, `DiagnosticsTriggerConfig` and `static on` entries with `source: 'diagnostics'` are removed**, with no alias. A `static on` entry with that source now fails the app's boot. To start a workflow from a diagnostics event, dispatch it from a diagnostics listener (`MyWorkflow.dispatch(event.payload, { runId: \`evt:${event.id}\` })`), or select `transports.durable()` and put the work in the listener. `@OnEvent`, `@OnWorkflowCompleted` and `@OnWorkflowFailed` are unchanged. See the migration guide.

## 1.0.0-rc.8

### Patch Changes

- [#495](https://github.com/DavideCarvalho/adonis-agora-durable/pull/495) [`ac19140`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac1914059808a48d239fbb52dd9ce26b1d68e493) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console fixes found by a smoke test of the 1.0 console:
  
  - **Actions work under shield.** Every write the console sends (cancel, retry, update, signal, task, bulk, schedules) carries the `XSRF-TOKEN` cookie back as `x-xsrf-token`, and a write is never redirected silently: a refused request (a redirect, or any non-2xx answer) shows as an error on the page instead of looking like nothing happened.
  - **The `window.__DURABLE_BASE__` / `__DURABLE_API__` overrides are gone.** The provider's JSON config block is the only source; without it the console uses `/durable` and `/durable/api`.
  - **The run detail of a waiting run** carries what the run waits on (`run.waiting`, as list rows do), so "Send update", "Deliver signal" and the task actions show whatever page the list is on, and the header reads `awaiting` (or `suspended` for a run parked on nothing named) instead of `running`.
  - **A `cancelling` run** reads "Cancelling" instead of falling through to "Saga compensated".
  - **The status chips' counts (ALL included)** are recounted with every list refresh.
  - The dashboard package no longer lists a README it does not ship.

- [#495](https://github.com/DavideCarvalho/adonis-agora-durable/pull/495) [`ac19140`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac1914059808a48d239fbb52dd9ce26b1d68e493) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **A namespaced engine serves its namespace's steps.** With no `partition`, the db, queue and bullmq transports now consume `<name>@<namespace>` for an engine whose namespace is set (and not `default`), matching what that engine dispatches to and what nestjs-durable's `servingPartition()` does. Before, they consumed the bare `<name>`, so a namespaced engine with no `partition` never ran its own dispatched steps and its runs stayed suspended. An explicit `partition` still wins; `partition: 'default'` keeps serving the bare tokens.

## 1.0.0-rc.7

### Patch Changes

- [#494](https://github.com/DavideCarvalho/adonis-agora-durable/pull/494) [`ecf801b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ecf801bbede4ba7156d2f939797c52e6e59107e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db and queue transports no longer hand work to a handler that they claimed after shutdown began. A poll already in flight when `stop()`/`close()` was called could claim a row or pop a job that arrived meanwhile and run it while the pod was going away (or after a run-queue consumer's own `stop()` resolved). Every claiming loop now gives back what it claimed once the transport (or the loop) is stopping: the db transport's results, heartbeat, control and message loops (decisions, step events, start-run, run requests and replies, tenant events) and its run queue on a transport stop, and every queue-transport loop (tasks, results, heartbeats, control, run queue and the tenant protocol). The db task loop already did.

## 1.0.0-rc.6

### Patch Changes

- [#489](https://github.com/DavideCarvalho/adonis-agora-durable/pull/489) [`001663d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/001663da24ea2c92f503816c173bdc69e139c2cb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Lucid store's Postgres hot path names its columns instead of `select *` / `returning *` (run reads and lease, checkpoint read, buffered signals and events). With `preparedStatements: true`, a `*` statement prepared before the schema added a column (another pod's boot during a rolling upgrade) failed with "cached plan must not change result type". The run and checkpoint reads list the later-wave columns the tables actually have, probed once per store and again after its own `ensureSchema`. `preparedStatements` stays off by default; the Lucid store docs now say when it is safe to turn on (direct Postgres, or PgBouncer 1.21+ with `max_prepared_statements > 0`) and how to check.

## 1.0.0-rc.5

### Patch Changes

- [#488](https://github.com/DavideCarvalho/adonis-agora-durable/pull/488) [`ebc73d3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ebc73d3706a39d91c6a6e6b2793079f23d1e7d72) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The Lucid store works inside an app's own transaction again (AdonisJS `wrapInGlobalTransaction()` in tests):
  
  - **A start that finds its run id taken no longer aborts the surrounding transaction.** `createRun` inserts with `ON CONFLICT (id) DO NOTHING` (Postgres, SQLite) or a no-op `ON DUPLICATE KEY UPDATE` (MySQL) and rejects with the new `RunAlreadyExistsError` when nothing was written, so no statement fails. Before, the plain INSERT's duplicate-key error aborted the outer Postgres transaction, and every later query in the test failed. `insertCheckpointIfAbsent` uses the same insert.
  - **No overlapping queries on a transaction's connection.** The Postgres hot path is skipped when the store's client is a transaction, and the store's calls on a transaction run one at a time, so a background run pickup can no longer send a query while another is in flight (which `pg` deprecates and pg 9 removes) or land inside a savepoint that is being rolled back.

## 1.0.0-rc.4

### Major Changes

- [#490](https://github.com/DavideCarvalho/adonis-agora-durable/pull/490) [`89e0305`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/89e030531c92be31657ba10519ff033b330bcbbe) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel no longer writes or reads a buffered `cancel:<runId>` marker. The persisted `cancelling` status is the durable intent: a turn picks it up at start, and a turn already running on another pod when the cancel lands finds it at its settle (the status check no longer matches) and runs the saga undo there, on every exit (return, throw, continue-as-new, suspend). Every turn exit saves a buffered-signal read and re-write.
  
  Upgrade note: stop pre-1.0 engines before or while deploying 1.0. They rely on the marker 1.0 no longer writes, so while one of them still executes a run, a compensating cancel issued from a 1.0 pod can wait for crash recovery before its undo runs.

### Patch Changes

- [#493](https://github.com/DavideCarvalho/adonis-agora-durable/pull/493) [`267b719`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/267b7199d2e07a5e720d4d2de91b235f736056dc) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The db transport's run queue no longer takes runs after its consumer's `stop()` resolved. A poll that was already in flight when `stop()` was called (waiting on the claim's read) could claim runs dispatched afterwards and hand them to the handler. `stop()` now waits for that poll, and a poll that finds the consumer stopping gives back what it claimed.

## 1.0.0-rc.3

### Major Changes

- [#486](https://github.com/DavideCarvalho/adonis-agora-durable/pull/486) [`ab26861`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ab26861edb93aefad8aa949f32913b6d3681c519) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A compensating cancel now persists a new run status, `cancelling`.
  
  `engine.cancel(runId, { compensate: true })` marks the run `cancelling` before it returns, and returns that status. The run keeps it while the saga's compensations run, then becomes `cancelled`. While it is `cancelling`:
  
  - A repeat `cancel()`, with or without `compensate`, returns `cancelling` and leaves the undo alone. Before, a second cancel without `compensate` marked the run `cancelled` and skipped the compensations still running.
  - Crash recovery re-drives it on any instance, so an undo whose pod died is finished elsewhere.
  - It keeps its singleton and concurrency slot, `waitForRun` keeps waiting, `engine.requeue()` returns it unchanged, and an `overlap: 'skip'` schedule doesn't fire over it.
  - The dashboard and the API show it as its own status, with a filter chip.
  
  A failed write of the cancel request now fails `cancel()` instead of being ignored, and leaves the run as it was.
  
  **Breaking:** `RunStatus` has a new member, `cancelling`. Exhaustive `switch`es over `RunStatus` need a case for it. A custom `StateStore` must return `cancelling` runs from `listIncompleteRuns` and `listOrphanedRuns` (the new `RECOVERABLE_RUN_STATUSES` lists them, and the state-store conformance suite checks it), or recovery won't finish a crashed compensating cancel.

## 1.0.0-rc.2

### Patch Changes

- [#485](https://github.com/DavideCarvalho/adonis-agora-durable/pull/485) [`62466b7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62466b763adaab309d83cc4d35ed4278854ab4e9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The suspend a thin-worker workflow op (`WorkflowTurnCtx.step`, `sleep`, `waitSignal`, `gatherCalls`, …) throws is now a control-flow signal: `isWorkflowControlFlowSignal(error)` returns `true` for it, so a `catch` in the body can rethrow it instead of running cleanup that emits extra commands into the turn.

## 1.0.0-rc.1

### Patch Changes

- [#483](https://github.com/DavideCarvalho/adonis-agora-durable/pull/483) [`20e8c51`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/20e8c510e1acc592f548c20a7e84615913a663f8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `engine.waitForRun` (and the blocking `Workflow.start()` built on it) now re-reads the run every 250 ms while it waits, so it resolves when the run settles on another pod even without a control plane. Set the interval with `waitForRunPollMs` in `config/durable.ts` or `{ pollMs }` on the call; `0` turns the re-read off. A `blocked` run no longer settles the default wait: the engine re-drives it once a capable worker appears, so the wait continues (bound it with `timeoutMs`).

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

## 0.60.0

### Minor Changes

- [#469](https://github.com/DavideCarvalho/adonis-agora-durable/pull/469) [`7253d59`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7253d593d1f0ef8c37c6e7d64526e2021cfa17a2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `runPending` claims a batch of pending runs in one statement and runs it concurrently. New optional `StateStore.claimPendingRuns` leases the oldest free pending runs, skipping rows another instance is claiming right now (`FOR UPDATE SKIP LOCKED`), so instances polling one backlog split it instead of racing for the same rows. The Lucid store implements it (one statement on Postgres, one transaction on MySQL, the lease's compare-and-set per run on SQLite); the in-memory store has it with `roundTripMethods`. A store without it keeps the list-then-lock loop.

- [#469](https://github.com/DavideCarvalho/adonis-agora-durable/pull/469) [`7253d59`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7253d593d1f0ef8c37c6e7d64526e2021cfa17a2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Lucid store on Postgres: the statements every workflow step runs go to the `pg` connection as constant SQL instead of being rebuilt by Knex's query builder on every call (about a fifth of a busy engine's CPU). They run on the same Knex pool (a global transaction's connection inside one) and are still announced as Knex's `query` event; a connection with Lucid's `debug` on keeps the builder. New option `stores.lucid({ preparedStatements: true })` sends them as named prepared statements (off by default: PgBouncer in transaction mode before 1.21 cannot hold them).
  
  `WorkflowSuspended`, thrown at every suspension point as control flow, no longer captures a stack trace.

- [#469](https://github.com/DavideCarvalho/adonis-agora-durable/pull/469) [`7253d59`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7253d593d1f0ef8c37c6e7d64526e2021cfa17a2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - BullMQ: a dispatched `ctx.step`'s result goes back to the engine instance that dispatched it, which holds the workflow body parked on the step, so with several engines the body continues instead of replaying on whichever engine took the result. The engine consumes `<P>-results-to-<instanceId>` while it keeps `<P>:reply-alive:<instanceId>` alive; a worker sends there while the key exists, else to the shared `<P>-results`. A dead engine's routed results are moved to the shared queue by the other transports' sweep, so none is lost. Step fans keep the shared results. The queue, keys and job names are the NestJS transport's and the Python worker's, so a mixed fleet routes too; engines and workers that predate it ignore the field.
  
  New `RemoteTask.replyTo` and optional `Transport.consumeRepliesFor`. Transport options `replyRouting` (default `true`), `replyAliveTtlMs` (15 s), `replySweepMs` (5 s), `replyDrainIdleMs` (90 s). Engine option `routeReplies` (default `true` while the sticky cache is on), and `stickyRuns`, `stickyIdleMs`, `routeReplies` in `config/durable.ts`.

- [#469](https://github.com/DavideCarvalho/adonis-agora-durable/pull/469) [`7253d59`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7253d593d1f0ef8c37c6e7d64526e2021cfa17a2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Sticky continuations: a workflow body parked on dispatched `ctx.step` calls stays in memory and continues when the step's result lands on the same instance, instead of replaying from the top over the run's history. Bounded by `stickyRuns` (default 2000, `0` turns it off) and `stickyIdleMs` (default 5 min); a run moved on by another instance, a cancel, an eviction, a classic suspension (sleep, signal, child) or a primitive called while the body is detached falls back to a replay.
  
  Fewer round trips per dispatched step, through new optional `StateStore` methods, implemented by the Lucid store (one statement each on Postgres): `settleResultsIfPending` (settle results and read the rows and the run back), `tryLockRunAndGet` (take the lease and read the run) and `insertCheckpointIfAbsent` (a first dispatch's `pending` row without reading the position first). The in-memory store has them opt-in (`new InMemoryStateStore({ roundTripMethods: true })`).
  
  Also fixes a resurrection race: a run's first turn moves it `pending` → `running` with a compare-and-set, so a cancel landing between the run's read and its start is no longer overwritten.

### Patch Changes

- [#469](https://github.com/DavideCarvalho/adonis-agora-durable/pull/469) [`7253d59`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7253d593d1f0ef8c37c6e7d64526e2021cfa17a2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The dispatch routing guard never parks a run `blocked` on reused worker descriptors: before parking, it reads them again, so a capable worker that joined inside the descriptor cache window gets the step. On BullMQ, concurrent descriptor reads of one token now share a single `SCAN` (the queue and db transports already did). `Transport.listWorkerDescriptors` takes an optional `{ fresh }`.

## 0.59.0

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

## 0.58.3

### Patch Changes

- [#445](https://github.com/DavideCarvalho/adonis-agora-durable/pull/445) [`ed8b7d0`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ed8b7d0e697f5a3059bd5c5c1530284fe1192937) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Stop a woken run executing on two instances. A queued wake read the run while the same instance's timer hand-off held its short claim, the hand-off released it, and `execute` trusted the read and started a turn holding no lease, so another instance locked the run and ran beside it. `execute` now proves a re-entry with an owner-scoped renewal. A claim in flight, or one begun while the renewal was out, leaves it unproved, and a turn that just locked runs without the proof.

## 0.58.2

### Patch Changes

- fix(deps): update dependency @adonis-agora/filter to v0.11.2 ([#438](https://github.com/DavideCarvalho/adonis-agora-durable/issues/438))

## 0.58.1

### Patch Changes

- fix(deps): update dependency @adonis-agora/filter to v0.11.1 ([#436](https://github.com/DavideCarvalho/adonis-agora-durable/issues/436))

## 0.58.0

### Minor Changes

- [#432](https://github.com/DavideCarvalho/adonis-agora-durable/pull/432) [`5e4dbe2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5e4dbe250812e70fa7f6dc357e147091970dd383) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `log.signal`: an `AbortSignal` on the step logger (also `currentStep()?.signal`) that aborts when the worker starts shutting down, so a long step can stop between units of work instead of being cut off mid-item. Every transport aborts it when `close()` starts; the engine aborts it for `ctx.localStep` bodies on `beginDrain()`/`drain()`.
  
  The bullmq transport now hands a step still running at the end of `closeTimeoutMs` back to the broker (`moveToDelayed(now)` under its lock, no attempt counted), as the queue and db transports already did. Before, the job stayed active under the dead process's lock until BullMQ's stalled check found it, and a job that stalled past `maxStalledCount` failed for good with "job stalled more than allowable limit".
  
  `StepLogger` gains a required `signal` member: a hand-written `StepLogger` (a test double) needs `signal: new AbortController().signal`.

## 0.57.1

### Patch Changes

- [#431](https://github.com/DavideCarvalho/adonis-agora-durable/pull/431) [`ebfb499`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ebfb4996f30b33d4f2e799903ebb6c964a984990) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - perf(engine): a run whose workflow is registered here no longer pays an `await` for the unregistered-workflow check added in 0.57.0. Recovery (`recoverIncomplete`) and the run-queue hand-off (`handOffDue`) check the local registry synchronously first, and only fall back to the async convention-routing lookup when the workflow is not registered locally.

## 0.57.0

### Minor Changes

- [#430](https://github.com/DavideCarvalho/adonis-agora-durable/pull/430) [`61021de`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/61021de638dde8ca4f4ef4828afc4b1226bcfe0b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A run whose `workflow@version` is registered on no instance (the workflow was renamed or deleted with runs in flight) no longer loops forever. Once it has been due for `unregisteredWorkflowGraceMs` (default 24h, counted from its `wakeAt` for a parked run), it moves to `dead` with a `workflow_not_registered` error, fires `onDead` and reaches the dead-letter workflow. Before, every poll tick skipped it and logged `is not registered — keep the prior version deployed` again. A rolling deploy's skew, where the pod on the prior version picks the run up within seconds, is unaffected. Set `unregisteredWorkflowGraceMs: 0` to keep the old skip-forever behavior.

## 0.56.7

### Patch Changes

- [#428](https://github.com/DavideCarvalho/adonis-agora-durable/pull/428) [`95b8233`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/95b823315557473af0ae33e7a307d5351b85970b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - perf(otel): `attachDurableMetrics` no longer leaks memory. Runs that start on this instance but never report a terminal event here (suspended and resumed elsewhere, cancelled) are no longer tracked forever — the oldest of more than 10,000 pending starts is dropped. Duration samples are kept as an exact value histogram, so memory scales with distinct millisecond values instead of sample count and `snapshot()` no longer sorts every sample; reported counts and percentiles are unchanged.

## 0.56.6

### Patch Changes

- [#427](https://github.com/DavideCarvalho/adonis-agora-durable/pull/427) [`38d6d2c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/38d6d2ce86ad3d522595b9a0f53f7d0c7c3559fe) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - perf(engine): settling a step result no longer costs an extra run write, and a crashed turn's re-dispatched steps no longer run twice on BullMQ.
  
  - The owed-resume mark from the crash-recovery fix (a `suspended` run's timer pulled in to one lease
    before its step result is acknowledged) was one extra UPDATE of the run row per result — an indexed
    column, so never a cheap in-place write — and cost one-step workloads several percent of throughput. The
    acknowledgement now waits (at most three seconds) for the background resume instead: when the resumed
    turn ends first, as it almost always does, it has settled or re-parked the run itself and nothing is
    written. Only a resume that outlasts the wait, fails, or finds the run leased elsewhere marks the run,
    and those marks go out as one batched UPDATE per batch of results (new optional
    `StateStore.pullRunWakesIn`, implemented by the Lucid and in-memory stores; other stores keep the
    per-run write). A pod that dies while the acknowledgement waits never acknowledged, so the broker
    redelivers the result to a live instance — the recovery guarantee is unchanged.
  - The BullMQ transport now gives a step's task job a deterministic id, derived from the step, its
    attempt and its checkpoint's enqueue time (a retried step's new attempt, or a `requeue`d step's new
    checkpoint, gets a new id), and the same id as a two-minute deduplication id. When recovery re-sends
    the steps of a turn that died mid-flight and the original job is still waiting or running (a backlog
    behind the surviving workers), or finished moments ago with its result still on the way, BullMQ adds
    nothing instead of queueing a second copy. The job payload is unchanged; other transports behave as
    before.
  - A step result settled while its run's turn is still in flight (`running`) on a pod that then dies
    after parking the run no longer waits out the 5-minute reconcile wake: if the resume has not ended
    within the same bounded wait, the result's acknowledgement first leaves a durable wake request on
    the run (the stamp a refused wake already uses), which survives the park and makes the run due as
    soon as the dead pod's lease lapses.

## 0.56.5

### Patch Changes

- [#423](https://github.com/DavideCarvalho/adonis-agora-durable/pull/423) [`5e11049`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5e110491835743bf4a4081ad37add3f19cb1fdf8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - fix(engine): a pod killed mid-flight no longer strands its runs.
  
  - A step result is now acknowledged only after its run is durably marked as owed a turn (its
    `suspended` timer is pulled in to one lease from now). Before, a pod that settled a result and died
    before — or during — the background resume left the run `suspended` until the 5-minute reconcile
    wake; now any instance's due-timer poll resumes it once the dead pod's lease lapses.
  - A turn that died between writing a step's `pending` checkpoint and handing the job to the broker
    no longer leaves that step undispatched forever. Recovery (an orphaned `running` run, or a
    `suspended` run whose lease holder died holding it) re-sends the steps that turn wrote, under the
    run's lease, with their original `stepId` — a step whose first dispatch did land may run twice,
    within the documented at-least-once contract.

- [#424](https://github.com/DavideCarvalho/adonis-agora-durable/pull/424) [`28ec25e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/28ec25e6a708d55cae4df0421fd042558242ae65) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A fan step's worker no longer publishes a pickup heartbeat for a step that finishes within a second.
  Every remote step's worker beat the moment it picked the task up, so a 40,000-step `ctx.all` fan
  published 40,000 heartbeats, each delivered to every engine instance. For a fan step that beat only
  stamps `lastHeartbeatAt` and feeds the lease renewal (a fan step cannot carry a `timeoutMs`), so the
  engine now marks fan tasks `lazyPickupBeat` and the worker sends the beat once the step has run for
  `PICKUP_BEAT_GRACE_MS` (1 s), or not at all when it settles first; a beat the handler sends itself
  replaces it. Every other step still beats at pickup, and a worker that does not know the field beats
  at pickup as before. A 40k fan with 12 subscribers locally: ~40,000 → ~300 publishes, Redis CPU −18%,
  wall 4.7 s → 4.0 s.

- [#425](https://github.com/DavideCarvalho/adonis-agora-durable/pull/425) [`8b8d192`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8b8d1924cbbd4217df9c3192f334a2e255f44d83) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Make `engine.workerHealth()` (the dashboard's `/workers`, `/health` and `/metrics`) cheap on the BullMQ transport: one shared, single-flight walk of the worker-heartbeat keyspace (reused for 1s) now serves `listWorkerGroups`, every `groupHealth` and `readAllWorkerHeartbeats`, instead of one full-keyspace SCAN walk per call per group; worker-key SCANs use `COUNT 1000`; job counts run alongside the heartbeat read; the transport pool queries its transports in parallel; and the queue/db transports' cached worker-key read coalesces concurrent misses. Response shapes, Redis keys and config are unchanged.

## 0.56.4

### Patch Changes

- [#422](https://github.com/DavideCarvalho/adonis-agora-durable/pull/422) [`7b70467`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7b70467b36b264f033437d50128bbdea64a04269) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix a cross-instance race in the durable step lease renewal: a worker heartbeat renewing a suspended remote step's lease read the checkpoint and then wrote the whole row back unconditionally, so a result (or a lost-dispatch re-dispatch) landing on another pod in between could be undone — a `completed` step put back to `pending` and run a second time, or a re-dispatch's `attempts` and deadline rolled back. The renewal is now a compare-and-set through the new optional `StateStore.renewCheckpointLease` (a single guarded `UPDATE ... WHERE status = 'pending' AND wake_at = <read value>` on the Lucid store, implemented by the in-memory store and forwarded by `CodecStateStore`); stores without it fall back to `saveCheckpointIfPending`, which never touches a settled row.

## 0.56.3

### Patch Changes

- [#421](https://github.com/DavideCarvalho/adonis-agora-durable/pull/421) [`da8dd5e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/da8dd5e859c68dbc9eebf25af92d4fcf9f9caa1e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Step events reach other instances in batches. The engine published every lifecycle event on the
  control plane, one message each, and a wide fan emits two per step: a 40,000-step fan published 80,000
  messages, each delivered to every pod, and each Redis `PUBLISH` stalled every other command behind it.
  Step events now go out, in emit order, in one `{ kind: 'events', events }` message per batch (the
  events emitted while a publish is in flight share the next one, up to 500). A run's own events still go
  out one per message. An instance that does not know the `events` kind ignores it and only misses other
  instances' step events, which no engine logic reads. Interoperable with `@dudousxd/nestjs-durable-core`
  0.85.12, which sends and reads the same message.

- [#420](https://github.com/DavideCarvalho/adonis-agora-durable/pull/420) [`5eb8655`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5eb86558b39e636c9ea1df043618518e46b5057b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Performance sweep, no API or behaviour change:
  
  - The per-step heartbeat write throttle no longer resets wholesale past 1,024 entries (which a fleet with more steps in flight than that hit every few seconds, turning the throttle off); expired entries are dropped and the map is capped at 16,384, oldest first. The lease re-arm throttle and the admitted-queue fallback map are bounded the same way (the latter previously leaked when a result landed on another pod).
  - Postgres: `durable_signal_waiters.token` and `durable_buffered_signals.token` get a `varchar_pattern_ops` index, so the `token LIKE 'prefix%'` reads (event publish, a fan's buffered child completions, the entity sweep) stop scanning the whole table under a non-`C` collation. Schema revision 5.
  - Singleton admission reads only the columns its decision needs under `FOR UPDATE` (not every waiter's payloads); the `maxQueueDepth` check counts instead of loading runs.
  - The console's tag/attribute pickers scan only `tags`/`search_attributes` instead of every run's payloads; column pickers are one grouped pass instead of a self semi-join.
  - The stalled-run sweep reads only pending checkpoints; run-detail and fan-page polls read the run and its checkpoint buckets in one round trip; `/compat` reads each group's descriptors at once; `/metrics` reads worker health alongside the counts; Telescope widgets share concurrent identical reads.
  - Redis admission `release` sends its HDEL and PUBLISH back to back (one round trip).

## 0.56.2

### Patch Changes

- [#419](https://github.com/DavideCarvalho/adonis-agora-durable/pull/419) [`111982a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/111982a0035e0af15e34b1f507ab848a09acff73) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The adaptive concurrency controller (BullMQ and queue transports) takes its no-queuing baseline from the
  window's median latency, smoothed to follow a drop at once and a rise slowly, instead of from the
  window's fastest step. With workers sharing one Redis and one database, a step that landed on a quiet
  moment set the baseline ten times below a steady p50, and held workers at one or two slots. A tick with
  no settled step no longer moves the limit, so an idle worker no longer cuts itself down between bursts.
  Same change as the aviary controller: a 40,000-step fan after a warm-up fan went from 61–67 s to 26 s
  in a six-process bench, level with a fixed concurrency of 32, and tied it when the steps saturated the
  database.

## 0.56.1

### Patch Changes

- [#418](https://github.com/DavideCarvalho/adonis-agora-durable/pull/418) [`ac43f97`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ac43f9710282de4a9053c84e918a8a8d58a77a81) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Three fan fixes from the aviary engine and BullMQ transport:
  
  - **A wide step fan is written and dispatched in rounds of 2,000.** A round's tasks go out once its checkpoints commit, while the next round is written, so workers start on a fan after its first round instead of after every checkpoint of it.
  - **An adaptive worker's limit drops a quarter per queuing tick (at least one slot)** instead of to `limit × gradient`. One slow moment in the 100-step window no longer drops a worker to one or two slots for ten ticks; queuing that persists still halves the limit in under three ticks.
  - **A BullMQ worker publishes step results in batches while an engine reads them.** Results that finish while one batch is being published go out together in the next (up to 256), on a new `<P>-results-batch` queue that only batch-reading engines consume. A worker sends batches only while BullMQ's worker list shows such a consumer (rechecked every 5 s); otherwise, and for older engines or the Python worker, results stay one job each on `<P>-results`. A 5,000-step fan: 66 → 39 Redis commands a step, and 5.8 s → 4.0 s against a Redis with a fifth of a core. `QueueLike.getWorkersCount` is optional; custom deps without it keep one result per job.

## 0.56.0

### Minor Changes

- [#417](https://github.com/DavideCarvalho/adonis-agora-durable/pull/417) [`875e212`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/875e212bffe2939fb0b721ce9188d9dcd0749127) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The dashboard `authorize` hook now accepts the shared Agora dashboard-gate contract: it may return
  `boolean | AuthorizeDecision`, where `AuthorizeDecision = { allowed: boolean; reason?: 'unauthenticated' | 'forbidden' }`
  (both types exported from `@adonis-agora/durable/dashboard`, alongside `normalizeAuthorizeResult`).
  
  - `true` / `{ allowed: true }` → the request proceeds.
  - `{ allowed: false, reason: 'unauthenticated' }` → `401` (`{ error: 'unauthorized' }` for the API, the
    "Sign in required" access-denied page for a browser).
  - `{ allowed: false, reason: 'forbidden' }`, `{ allowed: false }` or `false` → `403`, as before.
  - A hook that throws is now a `403` denial instead of an unhandled error.
  - A hook that already answered the request (a redirect, a body) still keeps its answer — now on API
    requests too when it queued a body, not only when it set `location`.
  
  Only `true` or `allowed: true` passes: a decision object is truthy, and the guard never tests the raw
  value, so `{ allowed: false }` denies. This makes it safe for `@adonis-agora/authz`'s
  `authorizeByRoles` to return decisions.

## 0.55.1

### Patch Changes

- [#415](https://github.com/DavideCarvalho/adonis-agora-durable/pull/415) [`fd820a7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fd820a7d9c6b0219db1dd5fb24b2ce3dbb955d70) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A run of one step costs the Lucid store 28 statements instead of 44, which is what bounds a burst of
  short jobs (2,000 runs of one step: 10.1 s → 8.2 s, 198 → 246 steps/s, on Postgres + BullMQ with two
  engines and two workers).
  
  - A write that is one statement runs without a transaction: `createRun` without search attributes,
    and `updateRun` / `updateRunIf` with a non-terminal patch (a run starting or suspending). A terminal
    settle, and anything carrying search attributes, still runs in one.
  - `takeBufferedSignal` and `takeSignalWaiter` drop their transaction: the `DELETE` by id already
    decides which of two racing takers gets the row, and a token with nothing waiting (the cancel check
    on every turn, a finished run with no parent) is one `SELECT`.
  - `start` of a workflow with no concurrency quota and no singleton inserts the run without reading it
    first; a duplicate id is rejected by the store and the existing run's state is returned, and a
    still-`pending` one is dispatched again, as before.
  - A finished run with no parent stops reading its own run back after finding no parent waiting on it.

## 0.55.0

### Minor Changes

- [#414](https://github.com/DavideCarvalho/adonis-agora-durable/pull/414) [`61008de`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/61008de3a80fe8c4145a5bb99130d9c30ec2a6da) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `app/steps` classes are resolved through the AdonisJS container on every step execution, so a `@Step` body that uses a constructor-injected (`@inject()`) service has it. Discovery used to build every step class once with a bare `new Ctor()`, so those dependencies were `undefined` when the handler ran. The provider's embedded worker and `node ace durable:worker` both pass `(Ctor) => app.container.make(Ctor)` now.
  
  The instance is resolved per execution, as `@adonisjs/queue` does for a job: a service that isn't a container singleton is fresh each time, and an `app.container.swap(Service, () => fake)` made after boot is what the next execution receives. A failure to resolve the class fails that execution.
  
  `registerStepsFromDir(server, dir, factory?)` and `registerStepsFromBarrel(server, barrel, factory?)` take an optional third argument, a `StepClassFactory` (`(Ctor) => instance`, may be async), called on each handler call to build the class with `@Step` methods. Without it nothing changes: each class is built once with `new Ctor()` at registration. `defineStep` handlers are never passed to it. `collectSteps` and `registerSteps` stay synchronous and keep `new Ctor()`.

## 0.54.3

### Patch Changes

- [#413](https://github.com/DavideCarvalho/adonis-agora-durable/pull/413) [`a3102a1`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a3102a17b65dbaf3a02abf260b66ad8145e35b49) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A step fan's join barrier asks whether any step is still pending instead of counting them. Every
  batch of results asked for a `COUNT(*)` over the fan's whole seq range, about 40 ms on a
  40,000-step fan in MySQL, from every instance settling results. Stores get an optional
  `hasCheckpoints` that reads from the top of the range down and stops at the first match (a fan's
  highest seqs settle last): about 0.4 ms on the same fan. The Lucid and in-memory stores implement
  it and `CodecStateStore` forwards it; a store without it is asked `countCheckpoints` as before.

## 0.54.2

### Patch Changes

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`902f12e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/902f12e9a6ca97d24e36e11e6ad819ef8137cfac) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A `bullmq` connection given as options with a `url` (`{ url: 'redis://…' }`) now reaches that Redis
  from every client. BullMQ read the URL for the queues, but ioredis ignores `url`, so the pub/sub and
  heartbeat clients connected to 127.0.0.1:6379 instead: step heartbeats, run replies and tenant
  events were lost, or went to another Redis. Keys set beside the `url` (a `tls` with a CA, a `db`) are kept over the ones the URL implies.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`6433ee6`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6433ee6af00a052c46daf9fcbb93dcc059e54c25) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The adaptive step concurrency no longer collapses to one on fast steps.
  
  The controller read latency jitter as queuing: its baseline is the fastest completion of the
  window, and for 1–5 ms steps p50 sits several times above it with nothing queued, so it shrank to
  one or two at a time. p50 may now reach twice the baseline plus 5 ms before it counts as queuing.
  Growth doubles the limit until the first back-off, then adds √limit a tick (it added one every 2 s);
  until that first back-off, growth is re-decided after each limit's worth of settled steps instead of
  waiting for the 2 s tick.
  Step durations are timed with `performance.now()` instead of whole milliseconds. Same decisions as
  the Aviary controller.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`ad5f847`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/ad5f847e9d60576ed35d108ad496ea20f5eaa3f3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The check a turn makes after suspending on a step, whether that step already settled, is a `COUNT`
  where the store has `countCheckpoints`. It read the step's whole row, so every turn of a
  conversation read back the input of the LLM step it had just sent.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`d9ec346`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d9ec34637d03d95f9b1f62c825bad0501ebed671) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A turn no longer reads the input of every step its run has completed.
  
  Each turn of a run starts by reading the run's checkpoints, and read every column of every row,
  including the `input` of every completed step, which replaying a completed step never uses. Stores
  can now implement the optional `listCheckpointsForReplay(runId)`: `listCheckpoints`, except that a
  `completed` row comes back without its `input`, left out of the query. A `pending`, `running` or
  `failed` row keeps it, for a re-dispatch or a retry. The engine reads a turn (and a remote
  workflow's history) through it, and falls back to `listCheckpoints` on a store without it; the run
  detail, `durable:runs` and `engine.listCheckpoints` still read every input. The Lucid store, the
  in-memory store and `CodecStateStore` implement it: the 20th turn of a run whose steps carry
  100 KB inputs read 2.2 MB on Postgres and MySQL, and now reads about 200 KB, the same as its first.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`7490c16`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7490c16f73ead4cab7e1b34986d2d342db5bddde) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A worker result's settle no longer reads the step's input. It reads the step's row through the new
  optional `StateStore.getCheckpointsForSettle`, `getCheckpoints` without `input`, left out of the
  query itself; the engine uses it only when the store also has `settleCheckpointsIfPending`. The Lucid
  and in-memory stores implement it, `CodecStateStore` decodes what it returns, and the store contract
  checks it when a store has it. With the re-check by count, a turn of a conversation over 100 KB-input
  steps reads about 2 KB of checkpoints where it read about 200 KB.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`9104008`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/910400813e56ade2488de368e10a24fa64e9ec2c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A worker result settles its step without rewriting the step's `input`.
  
  The engine wrote a settled step's whole checkpoint row again, so a step with a large input (an
  agent's LLM step carries its whole prompt) had that input written twice: once when it was
  dispatched, once when its result landed. Stores can now implement the optional
  `settleCheckpointsIfPending(settlements)`, which writes only the columns a result changes
  (`status`, `output`, `error`, `events`, `startedAt`, `finishedAt`) while the row is still `pending`,
  with the same claim as `saveCheckpointsIfPending`. The engine settles every result through it, and
  writes whole rows as before on a store without it. The Lucid store, the in-memory store and
  `CodecStateStore` implement it: settling a step with a 100 KB input wrote about 100 KB of
  checkpoint row on Postgres, MySQL and SQLite, and now writes about 40 bytes.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`2fb0651`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2fb06516c80266a53535d312b259f87c0ff59dd5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A result that lands right after the turn that sent its step suspended resumes the run once. The
  instance that settles a step and resumes its run now remembers it for a lease, and the suspended
  turn's re-check of that step, which found it settled and resumed the run again, leaves it to that
  resume. A remote workflow's re-check, whose decision may postdate that resume, and a re-check on any
  other instance still re-drive the run.

- [#409](https://github.com/DavideCarvalho/adonis-agora-durable/pull/409) [`eaf342e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/eaf342e979cb99faeb54d4e01d22de4c29d01a07) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A wide step fan no longer slows down on its way out and while its steps run.
  
  The `bullmq` and `queue` transports grouped a fan's tasks by queue by copying the group on every
  task, so sending 150k steps took over a minute; it is linear now. The Lucid store's batched settle
  grouped its rows the same way.
  
  Every step's worker beats once when it picks the step up, and each beat was written to the step's
  checkpoint at once: a 40k fan made 40k concurrent `UPDATE`s that took the store's connections from
  the fan's results. Beats are now written one at a time, a newer beat of a step replaces its queued
  one, and a step whose result arrives first never has its beat written. A 40k fan over BullMQ and
  MySQL went from 46 s to 13 s.
  
  With `remoteRedispatchMs` set, a fan's steps are written with their lease already stamped and the
  run parks on it; a pickup beat on the instance that sent the fan no longer reads the step and
  rewrites its lease. The same 40k fan went from 50 s to 14 s.

## 0.54.1

### Patch Changes

- [#405](https://github.com/DavideCarvalho/adonis-agora-durable/pull/405) [`d09f5fd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/d09f5fd4a5afbcd76673a1c6e0f8ac8a41d9f897) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The buffered-signal sweep no longer costs one checkpoint read per buffered row, and no longer holds up the worker tick.
  
  - Each page is decided set-based: one `getRuns` for every parent in it (a gone or finished parent's rows go without a checkpoint read), then one `getCheckpoints` by primary key per live parent, at the seqs the child ids name (`<p>.all.<first>.<i>` at `first + i`, its fold at `first`; wave `k` of a fan in waves folds at `first + k * W`; `<p>.child.<n>` at `n`). A read by name is left only for ids that name no seq, once per parent per page.
  - A sweep call stops after 250 ms of wall-clock time and the next resumes where it stopped. It never runs concurrently with itself.
  - The worker loop (`node ace durable:work` and the embedded worker) starts the sweep beside the tick instead of awaiting it inside, so a slow sweep does not delay the schedules, retention and stalled phases or the next `runPending`. Shutdown waits for a sweep in flight within the drain budget. A failure of the sweep is reported by the next tick.
  - The write-path check of whether a child's completion needs buffering is `getRun` plus one keyed `getCheckpoints`.
  
  On MySQL with a 40k-child parent and ~42k buffered rows, one sweep tick went from 2,012 statements to 15–20.

## 0.54.0

### Minor Changes

- [#404](https://github.com/DavideCarvalho/adonis-agora-durable/pull/404) [`e286d05`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e286d05431804df1d0cd10103c114a7d84006da6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Wide step fans settle in bulk, and child completions no parent will consume are no longer buffered forever.
  
  - The `bullmq`, `queue` and `db` transports hand the engine at least 512 step results at once per instance (`resultConcurrency` only raises it). The `db` transport claims result rows 256 a round and deletes each round's in one statement.
  - The engine settles one run's results in hand as a batch: one batched checkpoint read (`StateStore.getCheckpoints`), one conditional write, and one resume. It skips the fan's barrier count while more of the same fan's results are queued behind the batch, and two instances that both see a wave settle run one turn for it, not two. A turn that runs while a fan is out reads no per-step checkpoint.
  - A fan's dispatching turn writes its pending checkpoints in one call (`StateStore.saveCheckpoints`) and sends its tasks in bulk (`Transport.dispatchMany`: BullMQ `addBulk`, multi-row inserts on `db`, `pushManyOn` on `queue`), falling back to one by one.
  - The Lucid store's `saveCheckpointsIfPending` is set-based (one locked `SELECT`, then multi-row upserts), and it implements `getCheckpoints` and `saveCheckpoints`. On a 20,000-step fan over 6 instances on MySQL, the fan settles in 29s instead of 155s.
  - A child's completion is buffered only when a live parent can consume it: not for a root run, a gone, `completed` or `cancelled` parent, or a parent that already holds the outcome (including a folded fan). A bounded background sweep deletes the orphaned `child:` rows already buffered, through the new optional `StateStore.listBufferedSignals` / `deleteBufferedSignals`.

## 0.53.0

### Minor Changes

- [#396](https://github.com/DavideCarvalho/adonis-agora-durable/pull/396) [`26acf04`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/26acf0477f64352266cafca50140bf63b01de5c0) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Derive every workflow's `origin` (the npm package that declared it) instead of requiring an opt-in. The engine resolves the nearest `package.json` `name` from, in order: the class's declaring file (captured by `@Scheduled` / `@OnEvent` / `@OnDiagnostic`), the discovered module's file (`app/workflows/…`, a built `build/…`, the generated barrel via the app root), or the file calling `registerWorkflowClass` / `engine.register` (a lib registering its own workflows is attributed to the lib). An explicit `static workflow.origin` / `register` `origin` option still wins, and `workflowAnnouncement` applies the same precedence. Derivation never guesses: an unresolvable workflow has no origin, and the provider logs the discovered workflows it couldn't attribute once at boot. `registerWorkflowsFromBarrel` takes an optional `{ appRoot }`, and `registerWorkflowsFromDir` / `registerWorkflowsFromBarrel` now return each workflow's resolved `origin`.

## 0.52.5

### Patch Changes

- [#395](https://github.com/DavideCarvalho/adonis-agora-durable/pull/395) [`00be2b0`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/00be2b08e8333ee4257917ec1c3a35c39f0ca182) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The engine's built-in workflows — the entity runner (`__entity`) and the `onEvent` accumulators (`__evt_debounce`, `__evt_batch`) — are now registered with `origin: '@adonis-agora/durable'`, so their runs land under the library in the console's ORIGIN facet instead of looking like the app's own. Target runs keep their own registration's origin.

## 0.52.4

### Patch Changes

- [#394](https://github.com/DavideCarvalho/adonis-agora-durable/pull/394) [`f0071ee`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f0071ee6aa141af14f45a2bbfcc4f5e2c4882e42) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console ORIGIN facet: the row is now hidden unless at least one run has a named (package) origin, so a plain app no longer shows a useless `all N | unknown N`. Runs with no origin are labelled `app` (the app's own workflows) instead of `unknown`, with an updated tooltip, empty-state and run-header wording. The filter kind (`{ kind: 'unknown' }`) is unchanged.

## 0.52.3

### Patch Changes

- [#388](https://github.com/DavideCarvalho/adonis-agora-durable/pull/388) [`8ed3d2d`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8ed3d2d0555faf9b1b8e62d49b8414dd9f3bbcc1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A child that finishes while its parent's turn still holds the parent's lease no longer leaves the parent waiting for its reconcile wake.
  
  - `ctx.child` writes the child's waiter and `running` placeholder together, before it starts the child (as `ctx.all` already did). The placeholder used to be written after the start, so a child that finished in between had its completion overwritten by the placeholder, with its waiter already consumed and its wake refused by the parent's lease.
  - A wake refused because another instance holds the run's lease is now kept on the run row: it stamps a new `wakeRequestedAt` (`wake_requested_at` column, added by `autoSchema` or the migration; schema revision 4). The holder lets go of the lease only while no stamp is there (new optional `StateStore.releaseRunLockUnlessWakeRequested`, in the Lucid, in-memory and codec stores) and otherwise runs another turn; a `suspended` run carrying the stamp is due for the timer poll (`listDueTimers`). The request no longer depends on the refused instance staying up, and there is no cap on how long the holder may keep the lease. The refused instance still looks again in memory (no longer capped at 30 looks), as the fast path, until a turn served the request.
  - The state-store contract has cases for the stamp, `listDueTimers` and the conditional release. The run-dispatch contract and the new `assertMidTurnChildWake` / `assertSingleInstanceSingletonFan` kits cover `ctx.all`, `ctx.allSettled` and `ctx.child` (holder skipping its re-check, keeping the lease past 30 looks, a store that cannot keep the stamp, the refused instance and the holder going down), and a one-instance `singleton` parent with search attributes and remote steps around its fan, on every transport.

## 0.52.2

### Patch Changes

- [#390](https://github.com/DavideCarvalho/adonis-agora-durable/pull/390) [`83bf740`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/83bf7406538916d22cae0245b99b7aff321b92b7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Schedule jitter follow-ups: `runSchedules` documents that it must be called with the same `engine` object every time (deferred windows are remembered per engine), and it drops a schedule's jitter memo once the schedule no longer has a jitter.

## 0.52.1

### Patch Changes

- [#389](https://github.com/DavideCarvalho/adonis-agora-durable/pull/389) [`0343752`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/034375223d1a78ff058a1d99b9cb3ef23cf7bac1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Schedule `jitter` no longer blocks the worker tick. `runSchedules` used to `sleep` each due schedule's jitter inside the tick, one schedule after another, so every other schedule and the rest of the tick (pending runs, timers, recovery) waited behind it. After a restart, with several jittered windows due at once, schedules fired many minutes late: about 7, then 5 minutes, on an app with 90–120 s jitters. Each window now gets its own fire time, up to `jitter` after the worker first sees it due, and a later tick starts it once that time has arrived. A window deferred past its interval still fires. Run ids and exactly-once are unchanged. The `sleep` option of `runSchedules` is deprecated and no longer called.

## 0.52.0

### Minor Changes

- [#385](https://github.com/DavideCarvalho/adonis-agora-durable/pull/385) [`4952135`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/49521350232823b6f0b4444488242bc71a3e11f8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Runs spread over the engine instances on `bullmq`, `queue` and `db`, and wide `ctx.all` fans survive crashes and scale-downs.
  
  - **Run queue.** A transport can now carry runs as well as steps: `Transport.dispatchRuns(runs, { namespace? })` and `Transport.onDispatchedRun(handler: (run: RunDispatch) => Promise<void>, { concurrency, namespace? })`, with `RunDispatch = { runId, priority?, reason?: 'start' | 'wake', key? }` (`key` names the `pending` state a start is for). Each namespace has its own run queue: an engine dispatches to and consumes its own namespace's (an operator, with no namespace, the transport's own), so a pool's runs stay on that pool's instances. `priority` is the run's: the BullMQ job priority and the `queue` job priority (higher = more urgent); the `db` transport claims oldest first. `bullmq` (`<P>-runs`, `addBulk` in chunks of 500, a start's job id `start-<runId>-<key>`: a start re-sent for the same pending state is queued once, a run that went `pending` again gets a new job even while the previous one is active), `queue` (`<prefix>:runs`, `pushManyOn` when the adapter has it) and `db` (`run` rows of `durable_transport_messages`, claimed under a lease) implement it; `eventEmitter` and `memory` do not. With such a transport and the default dispatcher, the engine consumes the run queue (on driving instances only: not with `drive: false`, not on a control plane) and sends through it every run it would otherwise execute on the instance that triggered it: starts (and so schedules, event triggers, `signalWithStart`, dead-letter and `onError` handlers), `ctx.child` / `ctx.all` child starts, `continue-as-new`, `requeue`, runs put back to `pending` by crash recovery, signal and child-completion wakes, due timers (claimed for `leaseMs` before the hand-off) and freed singleton or queue slots. Runs of one burst go out in batches. The consumer skips a start whose run is no longer `pending` and a wake for a finished run. A failed enqueue leaves a start `pending` for the pending-run poll and resumes a wake locally. `drain()` stops the consumer first and hands back what it takes while draining. New `engine.consumeRuns()` (the engine calls it itself when built; returns the consumer's stop, or `undefined` without a run queue) and `engine.runEnqueued(run)`: the consumer acts on the run's state (runs a `pending` run, resumes a suspended one, skips a finished one).
  - **Lost child completions.** Every turn of a `ctx.all` / `ctx.allSettled` parent reads the children it still waits on in batches of 500 through the new optional `StateStore.getRuns(runIds)` (Lucid, in-memory and `CodecStateStore`; `getRun` per child on a store without it) and lists the fan's buffered completions once, instead of two reads per child, and settles the finished ones (failed, cancelled and dead ones as failures: `rejected` entries of `allSettled`). A child settled that way is tagged `durable:child:delivered`, so a notification arriving later is dropped instead of leaving a buffered signal nobody reads. A child's notification to its parent retries store errors with backoff (4 tries) and `drain()` waits for it. A cancelled child (`cancel()`, a compensating cancel) now notifies its parent at once, like a failed or dead one. The state-store contract has a `getRuns` case and `runRunDispatchContract` (on `/testing/conformance`) is new. The Lucid store contract and the `db` transport's run queue are tested on SQLite, Postgres and MySQL.
  - **Suspended runs whose step finished.** A wake that finds the run leased by another instance is retried once the lease is free, so a holder that dies mid-turn no longer strands the run until its timer. With `remoteRedispatchMs`, a run waiting on a dispatched `ctx.step` parks no later than `reconcileMs`.
  - **Bounded per instance.** An instance executes at most 256 in-process runs and child starts at once (the rest wait as run ids) and takes at most 64 runs from the run queue at once. These bounds are internal; there is no option.
  
  **Migration.** `engine.signal()` (and `completeTask`, `failTask`, `update`, which deliver through it) on a `bullmq`, `queue` or `db` transport resolves once the wake is handed to the run queue, with the run's current status (usually `suspended`), instead of after the resumed turn. Code that read the outcome from the returned `RunResult` should `await engine.waitForRun(runId)` after it. `null` still means no run was waiting (the payload was buffered). This is a breaking change, shipped as a minor bump under the 0.x line.

## 0.51.1

### Patch Changes

- [#382](https://github.com/DavideCarvalho/adonis-agora-durable/pull/382) [`42db817`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/42db817b2d9daebd459842a1be712bdfaf1e1db8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A `standalone` engine on a broker transport (`bullmq`, `queue`, `db`) no longer logs `run-request responder started WITHOUT a tenant verifier` on every boot. Apps that never run tenant pods saw it as noise, and broker access already grants full trust there. An explicit `role: 'control-plane'` without `verifyTenant` still warns. `RunRequestResponder` gains a `warnWithoutVerifier` option (default `true`) for direct use.

- [#379](https://github.com/DavideCarvalho/adonis-agora-durable/pull/379) [`dda3a1b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/dda3a1bc8ca6ef4feea0796f048eaaf4ba254318) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `controlPlanes.redis()` and `admissions.redis()` crashing app boot with `Cannot read properties of undefined (reading 'connection')`. Both read `@adonisjs/redis/services/main`, which is only assigned after the app has booted, while the durable provider builds them during its own boot. They now resolve the Redis manager from the container (`'redis'`), and fail with an actionable error when `@adonisjs/redis` is not registered.

## 0.51.0

### Minor Changes

- [#376](https://github.com/DavideCarvalho/adonis-agora-durable/pull/376) [`6fb9c6c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6fb9c6c72a595ea140c0bea17390fedee1e4bbe5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `config.schedules` names the workflow with a lazy import, the way the Adonis router takes controllers: `{ key: 'nightly-report', workflow: () => import('#workflows/daily_report_workflow'), cron: '0 2 * * *' }`. A workflow class or a registered name works too.
  
  - The import is called once, when `durable:work` or the embedded worker starts, after boot. Importing the class directly into `config/durable.ts` can hang the boot, because a service the workflow imports (`db`, `logger`) waits for the boot the config is part of.
  - A module without a default export, or a class without `static workflow = { name }`, stops the worker from starting instead of failing on every tick.
  - `ScheduledWorkflow<LazyWorkflowImport<typeof DailyReportWorkflow>>` (with `import type`) checks `input` against the class's `run`.
  - New exports: `resolveSchedules` (resolves the lazy imports and classes to registered names; `runSchedules` refuses an unresolved lazy import), `resolveSchedule`, `LazyWorkflowImport`, `ScheduleWorkflowRef`, `ScheduleInputOf`. `mergeSchedules` returns the schedules with registered names.

- [#375](https://github.com/DavideCarvalho/adonis-agora-durable/pull/375) [`f5ff558`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f5ff5586b765cba0f43c1cb65f349506cfeeceb8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `SchemaValidationError` now says which schema rejected the value, with the codes `@dudousxd/nestjs-durable` uses: `invalid_input` for a step's `input` schema or a workflow's `inputSchema` (at `start` and when a stored input no longer parses), `invalid_output` for a step's `output` schema. A rejected `searchAttributes` write and a direct `validateStandard` call keep `schema_validation`.
  
  An `onError` route for `schema_validation` (or `code: SchemaValidationError`, whose `static code` is still `schema_validation`) keeps catching input and output failures when no route names `invalid_input` or `invalid_output`. Code that compares `error.code === 'schema_validation'` on a run, a checkpoint or a caught error — an alert, a test — must also accept the new codes. `validateStandard` and `validateStandardSync` take an optional fourth argument, the code.
  
  The message changes to the `@dudousxd/nestjs-durable` format as well: `invalid step "billing:charge" input: amount: Expected number` (was `step "billing:charge" input failed schema validation — amount: Expected number`); an issue with no path is just its message (was `(root): …`). A test or an alert matching the old message must be updated. `code` and `details.issues` are the fields to match on.

- [#371](https://github.com/DavideCarvalho/adonis-agora-durable/pull/371) [`3e0181c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3e0181ca64a54ebe3f5431e3aa610af1e8f8f3df) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A workflow's `inputSchema` no longer stores its parsed value. The run stores the input as it was sent, and `run(ctx, input)` receives the schema's output, re-parsed from the stored input before every turn, replays included.
  
  Storing the parsed value broke any schema whose output isn't plain JSON. The SQL stores keep the input in a JSON column, so a `Date` from `z.coerce.date()` came back as a string on Lucid (in production) while the in-memory store kept it a `Date` (in tests). A body calling `input.placedAt.toISOString()` passed its tests and failed in production. Re-parsing gives every turn the same value on every store.
  
  - The schema must be deterministic (no `default(() => Date.now())`, no random ids), and changing it is a breaking change to the workflow: bump `version`. An in-flight run whose stored input no longer parses fails with a `SchemaValidationError`.
  - A remote workflow's task carries the parsed input, re-parsed each turn. It travels as JSON, so coercions and defaults apply but a non-JSON value arrives as its JSON form. The run keeps the input as sent.
  - `validateInput` still receives the parsed value.
  - Singleton and concurrency keys are now computed from the stored input, which is the value the singleton gate re-reads when it re-checks admission.
  
  This matches `@dudousxd/nestjs-durable`'s `@Workflow({ input })`.

## 0.50.0

### Minor Changes

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`de4aee3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/de4aee3583e4bb0f86fea14e3075f62e803bbea3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Singleton admission is now an atomic, durable store claim. The gate used to re-scan the key's `running`/`suspended` runs by `(createdAt, id)` on every check, so two replicas could admit past `limit`, an older run picked up after a younger one was admitted alongside it, a same-millisecond start whose id sorted first displaced the holder, and a denial landing after a concurrent `cancel` wrote the run back to `suspended` (resurrecting it).
  
  - New optional `StateStore.tryAdmitSingleton(runId, tag, workflow, limit, retryWakeAt?)`. In one transaction it reads the key's active (`pending`/`running`/`suspended`/`blocked`) runs and claims a slot for the oldest waiter, or parks a denied run `suspended` on its retry timer (never a run that is no longer active). The Lucid store locks the rows with `SELECT … FOR UPDATE` on Postgres/MySQL and takes the write lock first on SQLite. The in-memory and `CodecStateStore` stores support it too.
  - A slot is recorded on the run as the reserved tag `durable:singleton:admitted`. It is held through sleeps, signals, `blocked`, recovery on another instance and an expired lease, and released by the terminal settle (`updateRun`/`updateRunIf` drop it). Fresh runs can't supply or inherit the tag (`retryWithInput` copies tags), and `requeue` drops a stale one.
  - Notify-on-release no longer wakes a sleeping holder. `maxQueueDepth` also counts `blocked` runs.
  - The decision helpers `singletonAdmissionTags`, `singletonAdmissionDenialPatch`, `SINGLETON_ADMITTED_TAG` and `SINGLETON_ACTIVE_STATUSES` are exported for custom stores, and the state-store conformance suite covers the claim.
  
  No schema migration, and not breaking: a custom store without `tryAdmitSingleton` keeps the previous scan-based admission (not atomic) and the engine prints a one-time warning naming `StateStore.tryAdmitSingleton`. Implement it to get atomic admission. Runs already in flight carry no admission tag. The claim counts the ones an old replica's scan treats as admitted as holders, so old and new replicas can be mixed during a rolling upgrade.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`522f51a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/522f51a5d0231ff4ecc5f15ce61a60a86982d0de) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - BullMQ, run-gateway and observability fixes and features ported from the NestJS library.
  
  **BullMQ transport**
  - Pub/sub subscribers heal after a silent connection loss. The heartbeat, run-reply and tenant-event subscribers never write on their own, so a VPN/NAT/idle timeout that dropped their TCP connection left them deaf (Redis had dropped the subscription while ioredis still reported `ready`) until the process restarted. A shared watchdog now PINGs each one every `pingIntervalMs` (default `30_000`, `0`/`false` disables) and reconnects a dead one, so ioredis resubscribes. Each subscriber also gets an `error` listener (the first error of a burst goes to `onError`) instead of risking an unhandled `error` event.
  - New opt-in `stepTimeoutMs`: a step handler still running at the ceiling is failed RETRYABLE, so a wedged `await` can no longer hold its job forever (BullMQ renews the lock on a timer, so such a job never stalls).
  - New `readAllWorkerDescriptors()` / `readAllWorkerHeartbeats()` fleet-wide reads.
  
  **Run gateway**
  - `RunRequestResponder` always replies. A gateway that threw in `listRuns`, `workerHealth` or the pre-verb ownership read, or a tenant verifier that threw, left the request unanswered and the tenant waited out `requestTimeoutMs`. An unknown verb is now answered with the `unsupported-request` code before the gateway is touched.
  - Run detail survives version skew: against a control plane older than `getRunDetail` / `getFanMembers`, `ProxyRunGateway` builds the detail and fan pages from `getRun` + `getCheckpoints` + `getRunChildren` and summarizes on the tenant, remembering the old control plane for a minute.
  - New gateway verbs, in the NestJS shapes: `retry`, `continue`, `retryWithInput`, `runFacets`, `runValueFacets`, `waitingFor` (optional on the interface, implemented by both gateways, tenant-scoped by the responder). A tenant pod's console now retries in place, continues breakpoints, fixes and replays, fills its value pickers server-side and names what a suspended run waits on.
  
  **Observability**
  - A fleet with a control plane counts each lifecycle event once. Every pod used to forward the events it heard from other pods too, so Telescope, `collectMetrics`, `attachDurableMetrics` and `attachDurableOtel` counted (or traced) each event once per pod. They now handle only local events (`isRemoteEvent(event)`; `attachDurableDiagnostics(engine, { includeRemote: true })` restores the old behaviour), and Telescope's entry-backed providers collapse copies already recorded (`dedupeRunEvents`).
  - Telescope: the state-breakdown donut showed completed in red and failed in blue; the "Starved worker groups" panel is renamed "Worker health"; a new per-instance **Workers** table (`durable.workerStatus`).
  - Dashboard: `GET <path>/api/metrics` (Prometheus counters plus backlog and worker gauges), `GET <path>/api/runs/:id/events/:key` (the latest `ctx.setEvent` value) and `POST <path>/api/webhooks/:token` (resumes a run parked on a `ctx.webhook()`; webhook tokens only, only while a run waits on it, behind the console's guard).
  - `currentStep()`: the step logger, reachable from code a step calls without being handed it, on local and remote steps.
  
  **Engine**
  - `StartOptions.version` pins a start to a registered version and throws for an unregistered one, never falling back to the newest.
  - `engine.remote(name, { group, version? })` registers a remote workflow without building the executor by hand.
  - `engine.workflowDirectory()` / `engine.announcedWorkflows()`: every workflow the live fleet can run in this engine's partition, declared or observed, and why the list is empty when it is.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`43a7c70`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/43a7c70afbf63d6585e407c88412b26cd42176d3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `db` transport no longer runs a step twice when a step outlives `leaseMs`. It also gains `concurrency`, `groupHealth`, a poison-task bound, hand-back on close and dispatch priority, as on the `queue` transport.
  
  **Fix.** The task loop claimed up to `batchSize` (20) rows per poll, ran them one at a time, and renewed only the row it was running. The rest of the batch kept its claim-time timestamp. When an earlier step outlived `leaseMs`, an idle worker reclaimed those rows and ran them, and the first worker then ran them again and wrote a second result. One worker could also hold 20 rows while others sat idle. The results, heartbeat and control loops had the same flaw: a slow result handler let another engine take the rest of its batch. Now:
  
  - the task loop claims only as many rows as it has free slots;
  - every held claim is renewed every `leaseMs / 3`;
  - a row runs only after its claim is re-checked;
  - the task delete and result insert happen in one transaction, and only while `claimed_by` is still the worker's token. A worker that lost its claim drops its result and reports it to `onError`.
  
  **New options on `transports.db()` / `DbTransport`:**
  
  - `concurrency`: a number (default 1), `'adaptive'`, or `{ mode: 'adaptive', ... }`. It sets how many task rows a worker runs at once. One poll loop serves every handler name, so more slots add no polling. It uses the same adaptive controller as `queue` and `bullmq`.
  - `resultConcurrency` (default 1): how many results the engine side settles at once.
  - `idleBackoffMax` (default 4): idle task, heartbeat and control loops double their sleep up to this many poll intervals. The results loop never backs off.
  - `maxStalledCount` (default 3): past this many takeovers of a lapsed claim, the row is deleted. A retryable failed result (`remote step worker failed: claim lapsed more than N times`) is published, so the engine's retry policy decides what happens next. Before, such a row was re-delivered forever.
  - `closeTimeoutMs` (default 5000): after this drain, `close()` hands every claim it still holds back. That covers running tasks and any result, heartbeat or control batch. Each claim is cleared only where it is still the worker's own, and not counted, so another worker picks the row up at once instead of after `leaseMs`. A deploy therefore never pushes a long step toward the poison bound. A worker that dies without closing still leaves a lapsed claim, and that still counts.
  - Dispatch priority: the engine's `priority` (higher = more urgent) is now stored on the task row, and rows are claimed highest priority first, then oldest. An absent priority is `0`, "normal", which is where the `queue` transport places an unprioritised job too.
  - `workerHeartbeatIntervalMs` (default 10s) and `onError` (default `console.error`).
  
  **Worker health.** Workers now beat `durable-worker-heartbeat:<token>:<instance>` keys carrying their `WorkerStatus` into `durable_transport_worker_keys`. `DbTransport` implements `groupHealth`, so `engine.workerHealth()`, the dashboard and Telescope report db groups. `depth` counts pending and claimed task rows.
  
  **Schema.** `durable_transport_tasks` gets two columns, `reclaims` and `priority` (both integer, not null, default 0). `autoCreate` (on by default) and `createDurableTransportTables` add them to existing tables, so no new migration is needed. The published migration stub includes them for new apps. With `autoCreate: false`, add them yourself. Until you do, tasks run as before: without `reclaims` the poison bound is off, without `priority` rows are claimed oldest first, and the transport reports each missing column once through `onError`.
  
  **Behaviour change.** An unconfigured worker used to claim up to 20 rows per poll. It now claims one row at a time (default `concurrency: 1`). Raise `concurrency` to run steps in parallel.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`cf3bd6f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/cf3bd6f3d4c5b4e513f46b833dd6733226accfd8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `db` transport now carries remote workflow turns and store-less `tenant` pods, which used to need `bullmq` or `queue`.
  
  - Remote workflows: `dispatchWorkflowTask` / `handleWorkflow` / `onDecision` and streamed step events. A turn is a task row of kind `workflow` on the workflow's routing token, next to the steps of the same name. It is claimed by priority, runs in a `concurrency` slot, and is renewed, handed back on close and bounded by `maxStalledCount` like a step. Its decision is a row addressed to the engine instance that dispatched the turn, so with several engine replicas a decision never lands on one that is not waiting for it. Every `onDecision` handler on that instance sees it.
  - Tenant pods: run starts and read/control requests are rows any control-plane instance may take. A reply is a row addressed to the requester only. A live-tail event is one row per pod subscribed to its tenant. A pod on `db` reaches the control plane's database by definition, so it writes its own subscription and inbox keys to `durable_transport_worker_keys` and nothing is relayed through the control plane. A janitor on every instance that addresses rows deletes rows older than `inboxTtlMs` whose recipient is gone. New options: `inboxTtlMs`, `tenantSubscribersCacheMs`, `inboxSweepIntervalMs`.
  - Schema: a new `durable_transport_messages` table and a `kind` column on `durable_transport_tasks` (default `'step'`). `autoCreate` adds both. `node ace configure` publishes a new `create_durable_transport_messages` migration, which creates the table and adds `kind` to an existing tasks table. Without them, steps run as before; the transport says once through `onError` that the protocol is off the first time something uses it, and run starts, requests and remote turns fail at once instead of timing out.
  - `autoCreate` no longer fails when several processes create the transport tables at the same moment: a `CREATE` or `ALTER` that loses the race to another process now counts as success. With four processes booting at once on an empty Postgres schema, all but one used to fail.
  - A `standalone` or `control-plane` engine on `db` now starts the run-request responder, as it already did on `bullmq` and `queue`: it polls the start-run and run-request rows (with idle backoff), and logs a warning at boot unless `verifyTenant` is set.
  
  Compared with `bullmq`, replies and events are polled rather than pushed, a new subscription can miss events published in its first second or so, and each event costs one row per subscribed pod. The rows are this package's own wire: Python and NestJS workers speak `bullmq` only.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`9710315`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/971031593d1b6954a1fd12d4d3b2f23f5f642d06) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `consumers` (`'auto'` / `'never'` / `'always'`) now works on the `bullmq` and `db` transports, not only `queue`.
  
  Both started consuming in every process that booted them. A `node ace` command or REPL could claim step jobs and die holding them, and could take results meant for the long-lived engine — the bug the `queue` transport fixed in 0.17. With `bullmq` a claimed job stays held until BullMQ's stall check; with `db`, until the row lease expires.
  
  They now implement `deferConsumers()` / `startConsumers()`:
  
  - `bullmq` creates no `Worker` until consumption starts: the task, results, decisions, step-events, start-run and run-request workers. Their `failed` bridges and adaptive `concurrency` assignments are replayed onto the real workers. Pub/sub subscriptions (heartbeats, run replies, tenant events) are broadcast and still start right away.
  - `db` parks its task, result, heartbeat and control poll loops.
  
  With the default `'auto'`, console and REPL processes are pure producers on every broker transport, and `durable:work` re-enables consumption for itself.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`623415e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/623415e8beab4144f6c8a2fb80d951fdc945c48a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `config/durable.ts` options and one behaviour change.
  
  - **`drive: false`**: the process never executes the runs it starts, requeues or recovers; they stay `pending` for `node ace durable:work` (which drives through its poll whatever the value) or a control plane. Pair it with `consumers: 'never'` on web pods whose workflow bodies are heavy, instead of a hand-written no-op `runDispatcher`. An explicit `runDispatcher` still wins, and `drive: false` together with `worker: { embedded: true }` throws at boot.
  - **Drain on shutdown, always.** The provider now drains the engine on every app shutdown before it closes the transport and control plane, not only when the embedded worker runs. A web process mid-turn no longer has its transport closed under it. The budget is `worker.drainTimeoutMs` when set, else the new `drainTimeoutMs` (default 10 000), and the embedded loop is not drained twice. The `app.terminating(...)` hook the production docs used to suggest is no longer needed.
  - **`queues`**: flow-control queues declared in config, registered on the engine at boot (`engine.registerQueue` shape). A queue named twice throws.
  - **`deadLetterWorkflow`**: a fleet-default dead-letter workflow in config, a per-workflow `deadLetterWorkflow` (`static workflow`, `register`/`registerRemote` options), or an inline `deadLetter(ctx, dead)` method on a `BaseWorkflow` (registered as `<name>.dlq`). A run that goes `dead` starts it as `dlq:<runId>` with a `DeadLetter` input (`{ deadRunId, workflow, input, error }`), in the dead run's namespace. Declaring both the method and the option throws at boot.
  - **Retention by count**: a `retention.policies` entry takes `maxCount` (keep the N newest runs of its status set within its scope), alone or with `maxAge` (a run goes once it is past either). A policy with neither now throws at boot.
  
  **Behaviour change: an absent `namespace` is the `'default'` pool on a standalone engine.** It used to make the engine an operator that drove, recovered and resumed the runs of every namespace, so a standalone process with no namespace sharing a store with other pools (a laptop pointed at a shared database, a second app) would execute their runs. It now drives only `'default'` runs and rows written before namespaces existed (which read back as `'default'`). Only multi-pool deployments sharing one store are affected: a standalone process that was meant to drive every pool must become a `role: 'control-plane'`, which keeps the operator meaning when its namespace is unset. `scopeReads: true` with no `namespace` on a standalone engine now fences reads to `'default'` (it fenced nothing before).
  
  The `config/durable_dashboard.ts` stub now says what the dashboard actually does (it fails closed in every environment unless `DURABLE_DASHBOARD_TOKEN`, `authorize`, `dashboardAuth` or `allowUnauthenticated` says otherwise), and carries the `#start/env` import its commented example needs.

- [#363](https://github.com/DavideCarvalho/adonis-agora-durable/pull/363) [`52f1200`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/52f1200429bd354dac7cfcfe03d9b50ff3ea85c8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Workflow and step discovery can scan several directories, for modular apps that keep one folder per bounded context. `workflowsPath` and `stepsPath` in `config/durable.ts` now accept `string | string[] | false`, and an empty array is the same as `false`. The provider's runtime scan and `node ace durable:worker` walk every directory.
  
  The `workflowsHook` / `stepsHook` codegen hooks take `source: string | string[]`. With several directories each hook still writes a single barrel at the same output path. The barrel is an array with one entry per root, each module imported through a relative path, and the file watcher regenerates it on a change in any root. A single directory produces the same barrel as before, byte for byte.
  
  When two directories define the same workflow name and version, or the same step name, with different classes or handlers, boot now fails with a `DuplicateDiscoveryError` that names both files, and nothing is registered. Duplicates inside one directory behave as before.
  
  `WorkflowEngine.handle(name, fn)` serves a step on the engine's transport, so app code can register an extra directory from a preload with `registerStepsFromDir(engine, dir)`. `registerWorkflowsFromDir` and `registerStepsFromDir` accept an array of directories too.
  
  Also fixed: a single-directory barrel with a sub-directory (`app/workflows/billing/refund_workflow.ts`) crashed the provider at boot, because the generator nests those entries and the loader called the nested object as a function. Nested entries now register.

- [#351](https://github.com/DavideCarvalho/adonis-agora-durable/pull/351) [`c6c7550`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c6c7550f8a1b498f48f13bfcbc1fd5d003983fd3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport can run several jobs of one step at once, and idle workers stop hammering the backend.
  
  - `transports.queue({ concurrency })`: each step name's task loop awaited one job before popping the next, so a worker ran one job of a step at a time however deep the backlog. With `concurrency: N` the loop keeps up to N jobs in flight. The slots share the single poll loop, so they add no polling, and every in-flight claim is renewed and drained on `close()`. The default stays 1.
  - `transports.queue({ resultConcurrency })`: the engine settles up to N results at once (default 1), as on `bullmq`.
  - `transports.queue({ idleBackoffMax })`: every loop polled at `pollIntervalMs` forever, so an idle worker serving 30 step names hit the backend about 150 times a second. Idle task, heartbeat and control loops now double their sleep after each empty poll, up to `idleBackoffMax × pollIntervalMs` (default 4, so 800ms), and the first job found resets them. That costs up to 800ms of pickup latency on the first job after a quiet spell; `1` restores the fixed cadence. The results loop never backs off.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`da958fa`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/da958fac7ef253fc5e14b1a256af61fce4c3d26d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport now has worker health, adaptive concurrency and the poison-job bridge, as on `bullmq`.
  
  - Worker health: a queue worker now writes a liveness key for each step name it serves into the worker-key store (refreshed every 10s, expires after 35s). The key carries the worker's `WorkerStatus`: concurrency mode and live limit, in-flight count, RSS, CPU, throughput, p95 and the last adjustment. The transport implements `groupHealth` from these keys, so `engine.workerHealth()`, the dashboard's `/api/workers` and `/api/health` and the Telescope worker panel now report queue groups and render the worker cards. Before, they were empty on this transport. `depth` is the task queue's pending count (`adapter.sizeOf`). It is narrower than BullMQ's depth: the `@adonisjs/queue` adapter contract cannot count jobs in flight or delayed retries. Without a worker-key store (`workerKeys: false`, or no database), nothing can report liveness, so `groupHealth` is not offered. A process with deferred consumers (`node ace` console/REPL) writes no liveness key until it starts consuming.
  - `transports.queue({ concurrency: 'adaptive' })`, or `{ mode: 'adaptive', min, max, start, tickMs, ramCeilingPct, cpuCeilingPct }`, uses the same controller as `transports.bullmq({ concurrency })`. Each step name's task loop reads the live limit on every poll and wakes as soon as the limit rises. Before this change the option was not accepted and the transport fell back to a fixed 1. A numeric `concurrency` behaves as before.
  - Poison jobs: when the stalled sweep fails a task that stalled more than `maxStalledCount` times, the transport now publishes a retryable failed `StepResult` for that step (`remote step worker failed: stalled more than N times`), like BullMQ's terminal-failure bridge. The engine re-dispatches the step while it has retries left, then fails it into the workflow. Before, the run waited on that step's `pending` checkpoint forever. This works on `@adonisjs/queue` 0.7. On 0.6 the adapter deletes such a job inside its own sweep and reports only a count, so nothing can be published; use `timeoutMs` or `remoteRedispatchMs` there. Stalled result, heartbeat and control jobs are still only failed.

- [#349](https://github.com/DavideCarvalho/adonis-agora-durable/pull/349) [`7096117`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7096117e37f4f558599138fa94239844304ad67e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport now renews the claim of every job it is still working on, so a long step is never re-delivered and a dead worker's job is recovered in minutes instead of half an hour.
  
  The transport drives the `@adonisjs/queue` adapter directly and bypassed the `Worker` class's heartbeat along with its stalled recovery, so a claim's `acquiredAt` was never refreshed: its age was the step's runtime. The stalled threshold therefore had to exceed the longest step — a 30-minute default that left a crashed worker's job unrecovered for 30 minutes, while a step that ran longer than the threshold was re-delivered and ran twice. The transport now calls `adapter.renewJobs` every half `stalledThresholdMs` for its in-flight claims (leases on `@adonisjs/queue` 0.7, job ids on 0.6), so a claim's age measures how long its worker has been silent.
  
  - `stalledThresholdMs` defaults to 2 minutes when the adapter can renew (every `@adonisjs/queue` 0.6/0.7 driver), and keeps the 30-minute default on an adapter without `renewJobs`. An explicit value is unchanged.
  - A renewal that finds a claim already re-delivered (the worker was silent past the threshold, e.g. a synchronous step blocked the event loop) is reported to `onError`, since the step may be running twice.
  - Rolling upgrade: an old worker that does not renew can have a long step reclaimed by a new instance's 2-minute sweep. Durable steps are idempotent, so this is the usual at-least-once double run; pin `stalledThresholdMs` to the old value until every worker is upgraded if repeats are expensive.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`9745d7e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9745d7e1a599c6e83ceceb6d428fa9a4523cd98f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport now carries remote workflow turns and store-less `tenant` pods, which used to need `bullmq`.
  
  - Remote workflows: `dispatchWorkflowTask` / `handleWorkflow` / `onDecision` and streamed step events. A turn rides the workflow name's task queue next to its steps (told apart by shape); decisions return on `<prefix>:decisions`, local steps on `<prefix>:step-events`. Every `onDecision` handler sees each decision, so several remote workflows can share one transport.
  - Tenant pods: run starts and read/control requests are jobs on `<prefix>:start-run` and `<prefix>:run-request`. Replies, which `bullmq` broadcasts on Redis pub/sub, go to a queue of the requesting instance only (`<prefix>:run-replies:<instanceId>`), so two pods never receive each other's replies. Live-tail events are pushed to `<prefix>:tenant-events:<instanceId>` of every pod subscribed to that tenant: a pod announces its subscriptions on `<prefix>:inbox-registrations` and the control plane records them in its worker-key store, so the pod needs no database. A pod with no key store forwards its worker advertisement the same way, so the control plane still sees its workers. A control-plane janitor drains the queues of pods that died. New options: `inboxTtlMs`, `tenantSubscribersCacheMs`, `inboxSweepIntervalMs`.
  - The provider already picks a transport for the `tenant` and `control-plane` roles by its methods, so `transport: 'queue'` now works for both. It also calls a new optional `Transport.useTenantRole()` hook on a tenant pod's transport; `bullmq` does not implement it and is unchanged.
  - `verifyTenant` is now typed on the `standalone` role too. A `standalone` or `control-plane` engine whose transport carries this protocol starts the run-request responder, as it already did on `bullmq` — so a `standalone` app on `queue` now starts it, and logs a warning at boot unless `verifyTenant` is set.
  
  Compared with `bullmq`: replies and events are polled rather than pushed; a new subscription can miss events published in its first second or so; each event costs one job per subscribed pod; and live-tail needs a worker-key store on the control plane.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`64a3251`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/64a32511043a943ed69f58016db22e101fbda2d1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Remote workflow turns are now safe with several engine replicas, and a turn whose worker died is re-driven instead of hanging or failing the run.
  
  **Fix.** `RemoteWorkflowExecutor` waited for each turn's decision in an in-memory map. On `bullmq` and `queue`, `<P>-decisions` is a point-to-point queue every replica consumes, so a decision was often taken by a replica that had not dispatched the turn. It found no waiter and dropped the decision, and the dispatcher waited forever with the run leased. The executor also numbered turns with a per-process counter, so two replicas could send the same `taskId` (the `db` transport then ignored the second turn). Now:
  
  - The engine mints a random `taskId`, records it on the run (`WorkflowRun.awaitingDecisionTaskId`), suspends the run and releases its lease, and only then enqueues the turn. A decision cannot arrive ahead of its marker.
  - Every engine that registers a remote workflow consumes decisions. The replica that takes one leases the run, checks that it still awaits that `taskId`, and applies the decision durably. A stale or duplicate decision is dropped.
  - A wake that lands while a turn is out (a step result, a signal) no longer dispatches a second turn over it.
  - `waitForRun` does not resolve on the suspend of a run awaiting a turn.
  
  **New: `remoteAdvanceSilenceMs`** (engine option and `config/durable.ts`). A turn with no decision and no run-scoped heartbeat for this long is re-dispatched by the timer poller under a fresh `taskId`, with the same history. A run-scoped heartbeat (`{ runId, seq: 0, group }`, no `stepId`) pushes the deadline forward, throttled to one write per half window; the Python `durable-worker` already sends them, and the `bullmq`, `queue` and `db` transports now send one every 5 s while a TypeScript worker replays a turn. A `RemoteWorkflowExecutor`'s `timeoutMs` is now the per-workflow version of this window (the shorter wins) and re-drives the turn instead of failing the run. An inline executor (one that returns its decision in-process) that goes silent past the window releases its lease to crash recovery rather than failing; it throws the new `RemoteWorkflowTimeout`. Unset, a turn waits for its decision as before.
  
  **Convention routing is per run and tenant-aware.** A workflow started by name with no registration routes to the group of the run's namespace, `<name>@<tenant>` (bare for the default namespace), the same rule steps follow. An operator starting a tenant's run reaches the tenant's worker, and the group is re-checked on every start. In a transport pool the turn goes out on the transport that reports the live group.
  
  **Breaking for direct callers of the executor:** `WorkflowExecutor.advance` is now optional and joined by `dispatch(run, history, taskId, pendingSignals?)`, `subscribeDecisions(handler)` and `decisionTimeoutMs`. `RemoteWorkflowExecutor` implements `dispatch` and no longer has `advance`. `Heartbeat.stepId` is optional.
  
  **Schema.** `durable_workflow_runs` gains a nullable `awaiting_decision_task_id` column. `createDurableTables` creates it, and `ensureSchema()` adds it to an existing table at boot (reported once, like any repair).

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`2e9e85a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2e9e85aa0088888743cb48ab79159cf28d326de5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Schemas are now [Standard Schema](https://standardschema.dev) based instead of zod-specific, so any library implementing `~standard` works: zod 3.24+ / 4, valibot, arktype, effect schema and others. **`zod` is no longer a runtime dependency** of the package, and neither the emitted JavaScript nor the `.d.ts` files import it. Existing zod 4 schemas keep working with no code changes. The Standard Schema V1 type is vendored (types only) and exported as `StandardSchemaV1`, together with a `validateStandard(schema, value, label)` helper.
  
  - `@Step({ input, output })` and `defineStep` accept any Standard Schema. Sync and async validators both work. The handler receives the input schema's output value (parsed or coerced), and the caller receives the output schema's output value. When the handler is unannotated, `defineStep` infers its types from the schemas: the ref takes the input schema's input type and resolves to the output schema's output type. An annotated handler keeps its own types, as before.
  - A value that fails a schema now throws `SchemaValidationError`, a non-retryable `FatalError` with code `schema_validation`. The issues are in `issues` and `details.issues` as `{ message, path: string[] }[]`. Before this change a zod step-schema failure threw a retryable `ZodError`, so a bad payload was retried until `retries` ran out. It now fails on the first attempt.
  - New `inputSchema` option on `static workflow`, `engine.register` and `engine.registerRemote`. The input is validated at `start` before a run is created, and the schema's output value becomes the run's input. It runs before the existing `validateInput` function, which is kept and receives the parsed value. An `onEvent` subscriber whose schema rejects a payload is skipped, as with `validateInput`.
  - Typed search attributes. Declare `static workflow = { searchAttributes: schema }` (or `searchAttributesSchema` on `engine.register`) and every `ctx.upsertSearchAttributes` validates the merged attributes; a write that doesn't match throws `SchemaValidationError`, and nothing is written or recorded. The schema must validate synchronously. `WorkflowCtx<A>` (and `DynamicWorkflowCtx<A>`) narrows `upsertSearchAttributes` to `Partial<A>`, and the default `WorkflowCtx` behaves as before. `InferSearchAttributes`, `readSearchAttributes(schema, run)` and `attributesOf(WorkflowClass, run)` read attributes back typed. Reads are lenient: history that fails the schema reads as `{}`.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`f79db4c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f79db4c5985cd4ed107f5fd8e4dc9ddd78cd2c22) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Lucid store schema fixes, and store-level batching and aggregates.
  
  **Schema (Lucid).**
  
  - On MySQL the JSON columns (run and checkpoint `input`/`output`/`error`, `events`, `tags`, `search_attributes`, `heartbeat_progress`, the buffered payloads, the schedule documents) are `longtext`. MySQL `text` stops at 64KB: a larger output or event log was rejected (strict mode) or cut off and then failed to parse on read. An existing `text` column is widened with one `ALTER TABLE … MODIFY` per table and reported in the repair warning. MySQL rebuilds the table for it, so run `node ace migration:run` in a maintenance window for a large checkpoints table. Postgres and SQLite DDL is unchanged.
  - `createDurableTables` records a fingerprint (`DURABLE_SCHEMA_REVISION` plus the collation) in a new one-row table, `durable_schema_meta`. A boot against a current schema reads that row and returns: two statements instead of a probe per table, column and index. A missing or stale row runs the full check under a cross-process lock (`pg_advisory_xact_lock` on Postgres, `GET_LOCK` on MySQL, none on SQLite), so pods booting together against a fresh database no longer race the same `CREATE TABLE` (on the previous release, 7 of 8 concurrent boots failed on both Postgres and MySQL). `{ force: true }` runs the check behind a current marker. `dropDurableTables` drops the marker too.
  - New `collation` option (`stores.lucid({ collation })`, `createDurableTables(db, name, { collation })`), MySQL only: new durable tables are created with it, and an existing one with another collation is converted, so JOINs with the app's tables stop failing with `Illegal mix of collations`. Defaults to the Knex connection's `collate` setting when it has one.
  - New index `durable_step_checkpoints_group_idx` on `(run_id, parallel_group, seq)`, for the run detail's per-fan reads.
  - A JSON column that does not parse now reads back as `undefined` for that field instead of throwing. One damaged row used to fail `listRuns`, the run detail and every other read that touched it. Each damaged row and column is reported once with `console.warn`; route it with `onCorruptJsonColumn(reporter)`.
  
  **New optional `StateStore` members**, implemented by the Lucid and in-memory stores, forwarded by `CodecStateStore`, and required by the conformance kit:
  
  - `saveCheckpointsIfPending(checkpoints)`: `saveCheckpointIfPending` for a batch, atomic as a whole. A run's step results that land together (`resultConcurrency > 1`) are settled in batches of up to 256: one batched write, the step fan's barrier asked once, one resume. A batch of one takes the single-result path unchanged. A rejected batch write is retried row by row, so one bad row fails only its own result. Without the method each result gets its own write.
  - `checkpointStats(runId, { group? })` and `queryCheckpoints(runId, query)`: a `GROUP BY` over a run's checkpoints, and paged, filtered reads. `engine.getRunDetail` / `engine.getFanMembers` (new) and the gateways build the summarized run detail and fan pages from them, reading a few rows per wide fan instead of the whole history.
  - `deleteRuns(runIds)`: retention and `purgeRuns` delete a pass with one call (a few `IN (...)` statements in one transaction) instead of four statements per run.
  - `runFacets(query)`: `(status, origin)` counts in one `GROUP BY`; `engine.runFacets(query)` uses it.
  - `pruneBufferedEvents(publishedBefore, limit)`: deletes expired buffered events across every name.
  
  **Dashboard.** `GET /runs/:id` and `GET /runs/:id/fans/:group` send an `ETag` with `Cache-Control: private, no-cache` when the store has the aggregates. A poll whose `If-None-Match` still names it gets a bare `304`, answered without reading a checkpoint row. The browser adds the header to the console's polls itself. `?full=true` and stores without the aggregates answer in full as before.
  
  **Config.** `eventBufferTtl` (duration): a buffered event older than this is never delivered, and the worker tick's retention phase deletes expired ones. `scopeReads: true` (with `namespace`): the engine reads through `store.withScope({ namespace })`, a view whose run reads only see that namespace; writes are unaffected. `LucidStateStore` and `InMemoryStateStore` have `withScope`.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`667a004`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/667a004a2fe2dc0224985bd8f04cb58ddcc6d4c7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The dashboard's `POST /webhooks/:token` buffers a callback that lands before the run reaches `wait()` (`202 { buffered: true }`) when the token's run exists, is not terminal and has not consumed that webhook yet; the later `wait()` consumes it. Unknown or terminal runs and duplicates still answer `404` and buffer nothing.
  
  Entities: an operation stored in an entity's buffer whose wake was lost (the process died between storing it and waking the entity) is now applied by the worker loop's entity reconcile, at most once a minute (`engine.reconcileEntityWakes()` runs a pass by hand). Stores gain an optional `listBufferedSignalTokens(prefix, limit)`, implemented by the Lucid and in-memory stores and covered by the conformance kit.

### Patch Changes

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`8954aec`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8954aecf1e19a08a6ff9121cff0e5e72ad5dc7b1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fixes for bugs found while auditing the docs against the 0.51 code.
  
  - `ctx.webhook().wait()` consumes a callback that arrived before the wait. `engine.signal` had buffered it, but the wait never read the buffer, so the callback was lost and the run waited forever. The wait now checks the buffer, registers, then checks again, like `ctx.waitForSignal`. The dashboard webhook route still answers `404` to a callback that arrives before the wait.
  - `ctx.callEntity` and `ctx.signalEntity` are exactly once across replay. A replay of a `callEntity` still waiting for its reply used to send the operation again, and a turn that died after a `signalEntity` dispatch sent it twice. The operation is now stored durably, tagged with the caller's `<runId>:<seq>`, before the caller checkpoints. `callEntity` records a pending intent that it marks as sent with a conditional write. The entity skips a copy re-sent with the same id.
  - A child moved to `dead` by recovery (`maxRecoveryAttempts`) now notifies its parent right away as a failed child (`ctx.child` throws, `ctx.all`/`allSettled` record it). Before, the parent waited for its reconcile wake.
  - An empty-string namespace is the default pool. An engine configured with `namespace: ''` stamps and polls `'default'`. The Lucid and in-memory stores write `''` as `'default'`, read legacy `''` rows back as `'default'`, and match those rows with every `'default'` filter (polls, recovery, `listRuns`, scoped views, schedules).
  - `node ace make:workflow OrderWorkflow` (or `order_workflow`) no longer generates `OrderWorkflowWorkflow`.
  - Event triggers: a start or publish that fails (unregistered workflow, invalid input, quota, store error) is reported through the bridge's new `onError` option (default `console.warn`). Before, it was an unhandled rejection. Other background promises now catch their rejections too: the run-request responder's tenant-event re-publish, the Redis admission backend's first liveness write, the bullmq heartbeat handler, the dashboard's audit and hook-warning logging (including an async `audit` hook), and the provider's unserved-onError-routes report.
  - A tenant pod's top-level `partition` and `instanceId` now reach its transport (queue, db, bullmq, eventEmitter), so it consumes the `<name>@<tenant>` queues the control plane dispatches to. A value set on the transport still wins.
  - New `transportPool` config: transports listed there are built next to `transport`, in failover order, with the same consumer deferral, namespace and shutdown. `ctx.step(..., { transport })` can pin any of them by name. Pinning a transport that isn't built now fails with an error that lists the built ones, and `default` still means the primary transport.
  - bullmq: a process with deferred consumers (`node ace`, `consumers: 'auto'` in the console or REPL, or `'never'`) no longer advertises worker liveness until it starts consuming.
  - db transport: payload columns are `longtext` on MySQL instead of `text`, which capped them at 64KB. Existing tables are widened at boot, and the migration stubs are updated.
  - `transports.db()` forwards `workerKeysCacheMs`.
  - `controlPlanes.redis()` (an `@adonisjs/redis` connection) gets the subscriber PING watchdog and a `pingIntervalMs` option.
  - The bullmq transport and `RedisControlPlane` fall back to the default `pingIntervalMs` when given a negative, NaN, Infinity or out-of-range value. Before, the watchdog pinged about every millisecond.
  - `workflowsPath: false` no longer skips registering `app/steps` or starting the run-request responder.
  - Lucid store: `cancel` and `requeue` no longer fail with an unknown column on a runs table that predates `awaiting_decision_task_id` (`autoSchema: false` with an older migration).
  - queue transport: a control plane without a worker-key store now warns once that it drops forwarded worker advertisements.
  - queue, db and bullmq transports: when one `onDecision` handler fails, every handler still runs to completion and each failure is reported before the decision is redelivered. Before, the redelivery started while the other handlers were still running, so they ran again concurrently.
  - `InMemoryStateStore.withScope` views share the store's state by reference, so counters no longer drift between a view and its base.
  - The `create_durable_tables` migration stub comment now lists all seven tables.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`6cc6e20`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/6cc6e20d197bf61d3cf214d0cd3e08940b8250b5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - On the `bullmq` transport, a second (or later) remote workflow no longer hangs. The engine builds one remote-workflow executor per remote workflow, and each subscribes to decisions, ignoring the turns it isn't waiting for. `onDecision` kept only the first subscriber, so decisions for every other remote workflow went to an executor that dropped them, and those runs never advanced. Every subscriber now receives every decision.

- [#369](https://github.com/DavideCarvalho/adonis-agora-durable/pull/369) [`4db7864`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4db786434d2a47cf55a097bf9c1dc4984a54dd5e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A run whose turn fails on a store error no longer raises an unhandled rejection, `drain()` now waits for an in-process pickup that has not started executing yet, the `db` transport never runs more rows than its live adaptive limit, and worker heartbeats no longer pile up writes behind a slow key store.
  
  - The engine dropped a finished execution from its in-flight set with a `finally` chain nothing awaited, so a turn whose store write failed (a lost connection, a missing table) was handled by its caller and ALSO surfaced as a process-level unhandled rejection — fatal under Node's default `--unhandled-rejections=throw`.
  - The default in-process dispatcher's pickup (lease, read, then execute) is tracked from the moment of dispatch, so `drain()` can no longer return while it is about to write onto a connection being closed. A failed pickup is reported with an `[adonis-durable]` warning instead of being swallowed silently; the run is retried by the pending-run poll or recovery, as before.
  - The `db` transport sized each claim round from the adaptive limit read before the claim's round trips. When the RAM brake lowered the limit during a round, every row the round won still ran. Rows beyond the live limit are now handed back before running.
  - The `db` and `queue` transports' worker heartbeat no longer starts a liveness-key write while the previous one for the same routing token is still in flight. A key store slower than `workerHeartbeatIntervalMs` used to pile up writes without bound, each holding a pool connection that the claim loop and `groupHealth` then waited behind.

- [#350](https://github.com/DavideCarvalho/adonis-agora-durable/pull/350) [`137028a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/137028abb9159d67c5ace93f22c3ac25ab23405b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A remote step with `timeoutMs` no longer times out on a live worker when its heartbeats are consumed by another engine instance.
  
  On a point-to-point transport (the `queue` transport) every instance competes for the heartbeat queue, so a worker's beat can land on an instance that did not dispatch the step. That instance persisted it on the checkpoint, but only the dispatcher holds the liveness timer — it never heard the beat, fired, and failed or re-dispatched a step that was still running. When the window runs out, the dispatcher now reads the checkpoint's `lastHeartbeatAt` first: a beat from this attempt still inside `timeoutMs` re-arms the timer for the rest of the window, and only a step silent on every instance times out. Because another instance persists a step's beats at most once every 10s, the beat on the checkpoint can trail the newest one by that much: once the dispatcher sees a persisted beat it did not hear itself, it allows up to 10s of extra silence, so a dead worker is detected within `timeoutMs` + 10s on a multi-instance fleet and within `timeoutMs` on a single instance, as before. The throttle is configurable as the `heartbeatPersistThrottleMs` engine option.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`de4aee3`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/de4aee3583e4bb0f86fea14e3075f62e803bbea3) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Recovery, cancellation and shutdown fixes:
  
  - **Orphan recovery no longer dead-letters a run whose remote step is in flight.** A run found `running` with a free lease while a remote step is still `pending` on the transport is parked `suspended` on the step's deadline or the `reconcileMs` wake, and `recoveryAttempts` is not counted. Before, every pass counted an attempt, so a slow step could reach `maxRecoveryAttempts` and be moved to `dead` while its worker was still busy.
  - **`requeue` resets `recoveryAttempts` to 0 when it resurrects a `failed`/`dead` run**, so a retried dead-letter isn't killed again by the next recovery pass. Requeueing a live run keeps its count.
  - **One bad run no longer aborts a recovery, timer or pending sweep.** It is logged with its id and `workflow@version` and skipped, and the rest of the batch runs. A lease taken while drain began is handed back instead of starting the run.
  - **A compensating cancel is never lost when the turn doesn't suspend.** If the turn running when `cancel(runId, { compensate: true })` lands returns, throws or continues-as-new, it now runs the compensations and settles `cancelled`, instead of completing, failing or forking the next run. This also works when that turn runs on another instance (through the durable `cancel:<id>` marker).
  - **A failed turn no longer causes an unhandled rejection.** The in-flight bookkeeping used `p.finally(...)`, which re-rejected.
  - **Shutdown stays within one `drainTimeoutMs`.** `engine.beginDrain(spentMs)` reports wait already spent and it is deducted from `drain()`, including a drain already waiting. Non-finite or negative values are ignored. The worker loop (`durable:work`, embedded worker) charges the drain for the time spent waiting for its in-flight tick, and stops waiting for a tick that outlives the whole budget.
  - **`reconcileMs` and `blockedPollMs` are now `config/durable.ts` fields.** A non-finite or negative `reconcileMs`, or a non-finite or sub-1 `blockedPollMs`, falls back to the default instead of silently disabling the reconcile net or hot-looping blocked runs.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`9d5da23`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9d5da23d3c6cdf073731d189f4abd42ccb897f1e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A remote workflow run awaiting a dispatched turn's decision now honours `cancel(id, { compensate: true })`: it settles `cancelled` (a remote workflow has no engine-side saga compensations) instead of the cancel being swallowed by the turn-in-flight hold, and the late decision is dropped. `requeue` and `cancel` clear the run's `awaitingDecisionTaskId`. `DURABLE_SCHEMA_REVISION` is 3 (the `awaiting_decision_task_id` column), so every Lucid database runs the full schema check once on its next boot.
  
  A remote workflow run whose turn was lost with a call still in flight (an inline `advance` that hit `remoteAdvanceSilenceMs`, or a replica that died applying a decision) is now re-driven by the timer pass about a second after orphan recovery parks it, instead of after the whole `reconcileMs` window; the in-flight call is not dispatched again. `ProxyRunGateway.runFacets` degrades against an older control plane: it counts the cells from `runValueFacets`, or from `listRuns` on one older still, instead of rejecting with `unsupported-request`.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`feb4e57`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/feb4e57088b09b4ffe3946a668d0a46fd40f7c33) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - An instance restarted under the same stable `instanceId` (a pod name) after a `SIGKILL`/OOM kill now reclaims the `running` runs its previous process left leased to that id at once, instead of waiting up to `leaseMs` for those leases to expire.
  
  - For the first `leaseMs` after boot, `recoverIncomplete()` also lists the runs leased to its own `instanceId`. It reclaims one only when nothing in the process is executing it (no execution in its run gate, no tracked execution lease) and the lease was written before the engine started. The stale lease is released inside the run's in-process gate, so a resume landing at the same moment queues behind it, and the run then goes through normal orphan recovery (it counts a `recoveryAttempts`). A live instance never reclaims a run it is executing. Other instances still wait for the lease to expire.
  - `StateStore.listOrphanedRuns(nowMs, limit, namespace?, owner?)` gains an optional `owner`: also return `running` runs whose lease is held by that owner. Implemented by the Lucid store, the in-memory store and `CodecStateStore` (passthrough, and the in-process fallback). A custom store that ignores it keeps the expiry-only behaviour. The state-store conformance suite has a case for it.
  
  This needs `instanceId` to be unique per live process, as the docs already required: two live processes sharing an id read each other's leases as their own.

- [#368](https://github.com/DavideCarvalho/adonis-agora-durable/pull/368) [`feb4e57`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/feb4e57088b09b4ffe3946a668d0a46fd40f7c33) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Singleton admission counts holders admitted by 0.50-and-older replicas, so mixing old and new replicas over one store during a rolling upgrade never puts a second run on a key beside an old holder — including one an old replica admitted out of order, past an older `pending` run.
  
  A 0.51 replica now stamps the reserved `durable:singleton:tracked` tag on a singleton run's first execution (in the same write that sets it `running`, before it competes) and on every denial; admission swaps it for `durable:singleton:admitted`, and terminal settlement and requeue drop both (`withoutSingletonMarkers`). Both are stripped from user start tags. `singletonAdmissionTags` — and so `tryAdmitSingleton` on every bundled store — counts as holders the untagged `running`/`suspended` runs of the key that lack the tracked marker (an old replica executed them) or sit in the old scan's `limit`-oldest window (every tagged holder keeping its seat), never the candidate itself, inside the same locked claim. FIFO and handover are unchanged. A waiter an old replica parked may wait about one retry longer, until a new replica marks it. A custom store built on the exported helpers gets this for free; one that writes tags itself must drop both markers on a terminal status.

- [#358](https://github.com/DavideCarvalho/adonis-agora-durable/pull/358) [`2631706`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2631706ed3c4084f1c4126e33bae236277adfdd1) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Transport hardening found while auditing the transports against each other:
  
  - **`bullmq`: a connection string was ignored.** `transports.bullmq({ connection: 'redis://host:port/db' })` passed validation, but the string was then spread into the ioredis/BullMQ options character by character. Every client silently connected to `127.0.0.1:6379`. A `redis://`/`rediss://` URL is now parsed into connection options (host, port, credentials, db, TLS), and a malformed URL throws at boot.
  - **`eventEmitter`: a failing result handler could crash the process.** The engine's result and heartbeat handlers were called as `void handler(...)`, so a rejection (the store briefly unreachable while settling a checkpoint) became an unhandled rejection. That is fatal under Node's default, and the result was lost. Failures now go to a new `onError` option (default `console.error`). A failed result is redelivered from memory with backoff until `close()`, and a failed heartbeat is dropped.
  - **`queue`: `closeTimeoutMs`.** The close drain was a hardcoded 5s. It is now the `closeTimeoutMs` option (default 5000), as on `bullmq` and `db`.

## 0.49.1

### Patch Changes

- [#345](https://github.com/DavideCarvalho/adonis-agora-durable/pull/345) [`4d65110`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4d651102f09715daaecce4987ff25078adb2c6ff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - BullMQ adaptive concurrency controller fixes, mirrored from `@dudousxd/durable-worker`:
  
  - The worker heartbeat's `throughputPerMin` is a rate over the trailing minute. It decays while a worker is idle and reads 0 once a minute passes with no completed step, instead of reporting the last burst's rate forever.
  - With a fixed `concurrency` the controller no longer runs its control-loop timer. The limit stays the fixed value, and the heartbeat samples CPU itself, at most once every 2s, so `cpuPct` is still reported.
  - `AdaptiveController` takes optional `readCpuUsage` and `readCpuCount` readers (defaults `process.cpuUsage()` and `os.cpus().length`), so the CPU ceiling can be driven in tests.

## 0.49.0

### Minor Changes

- [#336](https://github.com/DavideCarvalho/adonis-agora-durable/pull/336) [`5860613`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5860613b342aaa00df71514ebbdb8588d87bc691) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `transports.bullmq({ concurrency: 'adaptive' })`: workers size their own step concurrency, the same controller as aviary's
  
  - **`concurrency` takes `'adaptive'` or `{ mode: 'adaptive', min, max, start, tickMs, ramCeilingPct, cpuCeilingPct }`.** Every `tickMs` the worker sets the `concurrency` of all its task queues at once: up by one while steps saturate the limit at a steady latency, down by the latency gradient when they queue, down by one on a step error rate above 20%, a stall or the CPU ceiling, and down 20% when RSS reaches `ramCeilingPct` of the memory limit (cgroup v2, then v1, then host total). A task queue registered later starts at the current limit. Only step durations feed the latency window; workflow turns count as in-flight work and progress.
  - Defaults: `min` 1, `max` 32, `start` `min`, `tickMs` 2000, `ramCeilingPct` 85, `cpuCeilingPct` off. A non-finite or out-of-range field falls back to its default, as in aviary.
  - A number still pins the limit (default 1, a non-finite or sub-1 value falls back to 1). In adaptive mode the decisions, step-events, start-run and run-request consumers run at 1.
  - The worker heartbeat's `status` now comes from the controller in both modes: the per-queue limit (not the number of task queues), in-flight work, RSS against the memory limit, CPU, step throughput and p95, and the last adjustment with its reason. Throughput and p95 count steps only.
  - `AdaptiveController`, `resolveConcurrency`, `readMemoryLimitBytes` and the `ConcurrencyOption` types are exported.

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

## 0.48.0

### Minor Changes

- [#335](https://github.com/DavideCarvalho/adonis-agora-durable/pull/335) [`79dc29a`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/79dc29a2e3144cd55f968f59569d974e4725f0c9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Workers announce the workflows they run (handshake §7.9): `WorkerDescriptor.registrations` (name, version, group, requires, origin, onError), with `aggregateAnnouncements` to fold a fleet's statements. `WorkerRuntime.registerWorkflow(name, body, meta)` announces them, and `workflowAnnouncement(Class)` builds `meta` from a class. A workflow the engine serves by convention is now routed by the onError routes its live workers announce; workers that disagree route nothing and emit `run.unrouted`. The canonical descriptor hash adds `registrations` only when present, so existing hashes are unchanged; the golden fixtures `descriptor-registrations.json` and `descriptor-on-error.json` pin the cross-SDK hashes.

- [#332](https://github.com/DavideCarvalho/adonis-agora-durable/pull/332) [`7697630`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/76976300ba2c887695de8c4cc74ee4a594f34352) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `ctx.allSettled(workflow, inputs, { concurrency })`: the same fan as `ctx.all` in `waitAll` mode, resolving with one `{ status: 'fulfilled', value } | { status: 'rejected', id, error }` per input, in input order, instead of throwing a `GatherError`. A `FatalError` thrown in a dispatched step is no longer retried: it carries `retryable: false`, which the step result builders already honour.

- [#334](https://github.com/DavideCarvalho/adonis-agora-durable/pull/334) [`3e68dbd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3e68dbd3014a061cb6b0282c5c76a3fba5a40e11) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - onError and allSettled follow-ups: retrying a run whose failure was handed off runs its body again (the previous handoff is retired as `onError:retried:<id>`; handler runs are `<runId>.onError.<attempt>`, handoff checkpoints sit at seq 1,000,000,000 and up). `FatalError(message, code?, details?)`: `code`/`details` reach the run's error, an onError handler, `allSettled` rejected items and a failed `ctx.child`'s `FatalError`. A handed-off run is tagged `onError:<code>` and emits `run.routed`. `engine.unservedOnErrorRoutes()`, and a boot warning from the provider.

- [#338](https://github.com/DavideCarvalho/adonis-agora-durable/pull/338) [`b57b8ac`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b57b8ac458023e0da6fcdbd78ea23934af06f4f9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - onError polish: `collectMetrics` and `attachDurableMetrics` count `run.routed` / `run.unrouted` (`runs.routed`, `runs.unrouted`, `routedByCode`, Prometheus `durable_runs_routed_total{code}`), and the OTel bridge records them as span events. The dashboard shows a failure's `code` and `details`. The boot warning for an unserved onError route rechecks after 30s. A retry drops the run's `onError:<code>` tag. The Lucid store's `listCheckpointsByNamePrefix` escapes `_` / `%`, like its `listSignalWaiters` already did.

- [#340](https://github.com/DavideCarvalho/adonis-agora-durable/pull/340) [`4291d52`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4291d52a8c4a1fc1756223eb84e5ee2fa13d277e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport carries the worker advertisement: workers' descriptors and heartbeats go to a `WorkerKeyStore` beside the queues — by default the app database's `durable_transport_worker_keys` table (the one the db transport uses), created on first use — and `listWorkerDescriptors` / `listWorkerGroups` read them back, so capability routing, convention workflows and announced onError routes work on it. New options `workerKeys` (any `WorkerKeyStore`, or `false`), `workerKeysConnection`, `workerKeysCacheMs`. With no database the transport advertises nothing, as before.

- [#337](https://github.com/DavideCarvalho/adonis-agora-durable/pull/337) [`be3727e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/be3727e7d3ebfd1f4d4f315ca0a6700512b07c61) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `db` and `eventEmitter` transports carry the worker advertisement (design §7.2): `createDescriptorRedis()`, `listWorkerDescriptors(token)` and `listWorkerGroups()`, so a thin worker on them is visible to capability-aware routing, and a workflow served by convention is routed by the onError its workers announce. The `db` transport keeps it in a new `durable_transport_worker_keys` table (created by `autoCreate`, or by the new published migration `create_durable_transport_worker_keys`), with reads reused for `workerKeysCacheMs` (default 5s). The `eventEmitter` transport keeps it in memory, shared by every transport over the same emitter. The `queue` transport has no such store: its queues are point-to-point.

- [#333](https://github.com/DavideCarvalho/adonis-agora-durable/pull/333) [`da08aa4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/da08aa4fd2452e53c5422745624a25391a1253d8) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `onError` routes: when a run ends `failed` with an error whose `code` matches, the engine starts a handler workflow (`<runId>.onError`, input `{ runId, workflow, input, error }`) instead of failing the run, and the run settles with the handler's outcome. The run only follows its handler from then on; its body never runs again. Engine-orchestrated, so it holds for in-process and remote bodies. Declared with `static workflow = { onError: [{ code?, workflow }] }` (a code string or an error class with a `static code`), or `engine.register` / `registerRemote({ onError })`. `NonDeterminismError` now carries `code: 'non_determinism'`, which is never routed.

### Patch Changes

- [#333](https://github.com/DavideCarvalho/adonis-agora-durable/pull/333) [`0559885`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/055988599820c651e9e7b4329ee9e15525a67c0f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The console links an onError handler run (`<runId>.onError`) to the run it handles, and a run waiting on its handler reads "awaiting · failure handler <workflow>". `parentRunIdOf` reads `<parent>.onError` too, so the diagnostics bridge stamps the handler's `parentRunId`.

## 0.47.0

### Minor Changes

- [#327](https://github.com/DavideCarvalho/adonis-agora-durable/pull/327) [`64efe2e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/64efe2e4cd7419600ed60e4d65aca0e15591636a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A step result is no longer overwritten back to `pending`. A turn that stamps a pending step's redispatch deadline (or re-dispatches it) wrote the row it had read a moment earlier. If the worker's result landed in between, the step went back to `pending` with no result, the run parked until the deadline, and the step ran a second time.
  
  - `StateStore.saveCheckpointIfPending` (optional, new) writes only while the stored row is still `pending` and reports whether it wrote. The engine uses it for the redispatch stamp, the redispatch itself, and for settling a step from its result. A result that loses the race is treated like a redelivery (the resume is re-driven, the step is not settled twice). The Lucid, in-memory and codec stores implement it, and the shared store contract covers it. A store without it falls back to `saveCheckpoint`.
  - BullMQ result jobs are retried (5 attempts, exponential backoff) when the engine's handler throws, failed ones are kept for 24h instead of deleted, and a result given up on is logged. Before, one store error at peak load dropped the result silently.

## 0.46.1

### Patch Changes

- fix(deps): update dependency @adonis-agora/filter to v0.11.0 ([#326](https://github.com/DavideCarvalho/adonis-agora-durable/issues/326))

## 0.46.0

### Minor Changes

- [#321](https://github.com/DavideCarvalho/adonis-agora-durable/pull/321) [`1dcbdc6`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/1dcbdc642ab781ed0313b890c9c30342af893118) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Shutdown fixes. No unhandled "Connection is closed." when closing while pub/sub subscriptions are still connecting (BullMQ transport, Redis control plane, Redis admission backend): the rejection is ignored once closing has begun, otherwise sent to the transport's `onError` or logged. `BullMQTransport.close()` closes workers first, then queues, under one `closeTimeoutMs` deadline (default 5000, `0` skips the wait; also available on `transports.bullmq()`, which now forwards `onError` too) and always disconnects, so an in-flight step can still publish its result. New `WorkflowEngine.beginDrain()` (called by `drain()` and by the worker loop the moment a stop is requested) sets `draining`: recovery, timer, pending, schedule and timeout sweeps stop locking or starting runs mid-tick, and `runOne` refuses broker-delivered runs.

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

## 0.45.0

### Minor Changes

- [#312](https://github.com/DavideCarvalho/adonis-agora-durable/pull/312) [`1f49991`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/1f49991ed7fe3c7388d4040e75dad0fd04d9047a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Support `@adonisjs/queue` 0.7
  
  The `@adonisjs/queue` peer range is now `^0.6.0 || ^0.7.0`. Both versions are tested.
  
  `@adonisjs/queue` 0.7 runs on `@boringnode/queue` 0.9, which changed the adapter contract that the `queue` transport uses directly. Every claim now carries a lease token, and `completeJob`, `retryJob` and `failJob` take that lease instead of the job id. The transport used to pass the job id. On 0.7 that finished no job: Redis left the job `active` without saying anything, and the database driver threw on every call. The stalled sweep would then deliver the job again, so every step would have run twice. The transport now reads the contract from each claim. It uses the lease when there is one and the job id on 0.6. Jobs that stalled more than `maxStalledCount` times are now failed by the transport, because 0.7 gives them back to the caller instead of failing them itself.
  
  The durable provider (and the dashboard provider's diagnostics hook) no longer build the engine when the app boots in `warmup` mode. That build opened the transport and store connections. `node ace codegen` and other warmup commands now exit instead of hanging on a queue, Redis or database connection that nothing closes. This is the same fix `@adonisjs/queue` 0.7 made for its own manager. The engine is still built on first use.
  
  Upgrading an app to `@adonisjs/queue` 0.7:
  
  - Stop every process on the old version first, then run `node ace queue:migrate` before you start the new ones (see the [`@adonisjs/queue` 0.7 upgrade notes](https://github.com/adonisjs/queue/releases/tag/v0.7.0)). Durable stores no schedules or dedup ids in the queue backend, so its own queues need nothing else.
  - `defaultJobOptions` (`maxRetries`, `retry`, `timeout`, `failOnTimeout`) and `worker.unknownJobRetries` do not apply to durable's jobs. `queue:work` never runs them, and step retries, timeouts and backoff still come from the step options.
  - Don't point `queue:work` at durable's `<prefix>:…` queues.

## 0.44.0

### Minor Changes

- [#301](https://github.com/DavideCarvalho/adonis-agora-durable/pull/301) [`96f9921`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/96f99219266c411820e1f1130fd4878385c6719f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Drop Node 20, which reached end-of-life on 2026-04-30, and Node 22, which AdonisJS 7 does not support (it requires Node >=24): `engines.node` is now `>=24`. The supported Node lines are 24 and 26, and CI runs the test suite on each of them.

## 0.43.6

### Patch Changes

- [#183](https://github.com/DavideCarvalho/adonis-agora-durable/pull/183) [`010d071`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/010d071ac81141270f05bedb4549fdb09f1fa8dd) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A stale gather turn no longer orphans its run
  
  A turn is computed from a SNAPSHOT of history, and the ops it declares can all have settled while its decision was in flight. The canonical case is a `gather_calls` fan-out whose last call lands while the turn holding the run lease is still deciding: that call's `resume` reaches `execute`, finds the lease contended and returns silently — no retry, no reschedule — so its wake is spent for nothing, and the decision then parks the run on a `call` that is already complete.
  
  Every call settled, nothing holding the lease, no wake scheduled: the run sits `suspended` until the `reconcileMs` orphan sweep re-drives it, minutes later.
  
  After a turn parks, the engine now checks whether any `call` it parked on has already settled, and re-drives the run if so. Ported from the NestJS sibling, where the same shape stalled 23% of a seven-call fan-out's runs for 301 seconds each.

## 0.43.5

### Patch Changes

- fix(deps): update dependency zod to v4.6.7 ([#291](https://github.com/DavideCarvalho/adonis-agora-durable/issues/291))

## 0.43.4

### Patch Changes

- fix(deps): update dependency zod to v4.6.6 ([#286](https://github.com/DavideCarvalho/adonis-agora-durable/issues/286))

## 0.43.3

### Patch Changes

- [#264](https://github.com/DavideCarvalho/adonis-agora-durable/pull/264) [`8b063a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8b063a4c6f4f2a7122a267b9aa38694704eb1b4a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A run no longer executes twice at once in one process. The run lease is per engine instance, so a resume landing while this same process was still executing the run (a signal delivered while the run was parking, a late step result, a second signal, an explicit `resume()`) went straight past it and ran the body concurrently: a step whose checkpoint was not written yet ran twice. Resumes of a run are now serialized in-process: one landing mid-execution is queued and re-drives the run once that execution has settled and released its lease (resumes queued meanwhile coalesce into it), so the wake is neither doubled nor lost. Across processes the lease still decides, unchanged.

## 0.43.2

### Patch Changes

- fix(deps): update dependency @adonis-agora/filter to v0.10.0 ([#243](https://github.com/DavideCarvalho/adonis-agora-durable/issues/243))

## 0.43.1

### Patch Changes

- [#240](https://github.com/DavideCarvalho/adonis-agora-durable/pull/240) [`66600ed`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/66600ed753bf647f282bf08481c493bcce3b8287) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Terminal runs are immutable, and workflow primitives fail fast inside step bodies.
  
  - `cancel()` on a `failed` run is now a no-op, like on `completed`/`cancelled`/`dead`: it returns the current state, never rewrites the run to `cancelled`, and never cascades to the run's children. Previously cancelling a failed run relabelled it and cancelled its live children — e.g. the next queued chat turn an agent queue had already started as a child of the turn that failed. `cancelWhere` inherits the fix.
  - `recheckWaitSeqs` and every other implicit wake-up (a delivered signal or child completion, a late step result, a due timer, a redelivered dispatch, a queue-slot wake) no longer re-drive a `failed` run. Only an explicit retry does: `requeue` (dashboard retry) or a direct `resume(runId)` call.
  - New `NestedWorkflowCallError` (a `FatalError`, code `nested_workflow_call`): calling a ctx primitive (`ctx.startChild`, `ctx.child`, `ctx.step`, `ctx.sleep`, `ctx.sideEffect`, …, or a `BaseWorkflow.start()`/`.dispatch()` static through the ambient ctx) from inside a `ctx.localStep`/`ctx.transaction`/`ctx.sideEffect`/`ctx.now` body now throws at the call site. Before, the nested call wrote a journal entry that replay never reproduces, and the run failed later with a `NonDeterminismError`. Journals recorded before this change (where the nested entry is already at that position) still replay unchanged.
  - Dispatched step handlers run outside the ambient workflow ctx, so in-process transports behave like remote workers: `BaseWorkflow.dispatch()` in a handler starts a top-level run and does not write into the suspended parent's journal.

## 0.43.0

### Minor Changes

- [#222](https://github.com/DavideCarvalho/adonis-agora-durable/pull/222) [`9540e66`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/9540e66f942c3bbae6440ca6657909ffd6cc3734) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **Persisted schedules** — port of nestjs-durable#338. Temporal-style schedules managed at runtime and stored next to the runs, alongside the code-declared `schedules` config / `static schedule`.
  
  - `engine.schedules`: `create` / `upsert` / `get` / `list` / `pause(note?)` / `resume` / `trigger` / `delete` / `tick`. A schedule starts `workflow` with `input` on a `cron` (+ IANA `timezone`) or a fixed `every` interval, with a stable per-window `jitter`, `overlap` (`allow` / `skip` while the previous run is in flight), `catchup` (`latest` missed window once, or `skip`), `tags` (also stamped on its runs, plus `schedule:<id>`), `searchAttributes`, `priority` and `namespace`. Failed starts are recorded as `lastError`; `get`/`list` report next/last fire, last run and fire count.
  - **Multi-worker safe without locks**: a window's run id is deterministic (`sched:<id>:<windowMs>`) and advancing a schedule is a compare-and-set on its `next_fire_at`.
  - `persistedSchedules: true` in `config/durable.ts` makes the worker tick (`durable:work` / the embedded worker) fire due schedules — off by default.
  - New `durable_schedules` table, created by `createDurableTables` (auto-schema on boot; with `autoSchema: false`, add a migration that calls `createDurableTables` again — it only creates what's missing), and five optional `StateStore` methods (`saveSchedule`, `getSchedule`, `updateSchedule` with CAS, `deleteSchedule`, `listSchedules`) implemented by the Lucid and in-memory stores; `CodecStateStore` forwards them, encoding the schedule input. Covered by the shared contract.

- [#226](https://github.com/DavideCarvalho/adonis-agora-durable/pull/226) [`edab227`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/edab227f547e2804688ec7b8596c085a71240393) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A persisted schedule can carry a **concurrency quota** (port of nestjs-durable#340): `engine.schedules.create/upsert({ …, concurrency: { key, limit, countStatuses? } })` applies it to every run the schedule starts, like `StartOptions.concurrency`. An over-limit window is skipped and recorded as the schedule's `lastError`; the schedule moves on to its next window.

## 0.42.0

### Minor Changes

- [#221](https://github.com/DavideCarvalho/adonis-agora-durable/pull/221) [`448b3b1`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/448b3b129c0f586b19b35036cf76a4e3982d7a60) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `DynamicWorkflowCtx` type — port of nestjs-durable#337: `WorkflowCtx` with ONE string-addressed signature for each of its overloaded methods (`step`, `child`, `startChild`, `all`). Every `WorkflowCtx` is assignable to it, so code that drives the ctx by names (a graph interpreter) and test fakes can depend on it — or on a `Pick` of it — instead of re-declaring a narrow interface and casting `ctx as unknown as …`. A type-test pins the assignability.

- [#219](https://github.com/DavideCarvalho/adonis-agora-durable/pull/219) [`614ca9b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/614ca9bd259e48710738a88f73dc227d4f9844c2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Retention can be **scoped**, and a tenant's runs can be **purged** through the engine — port of nestjs-durable#335.
  
  - **`retention.policies`** (engine: `retentionPolicies`): scoped rules next to the per-status ages — each deletes terminal runs in its `statuses` that match its `scope` (`namespace(s)`, `workflow(s)`, `tag`/`tags`, search-attribute `attributes` — the new `RunScope` type) once their last activity is older than `maxAge`. Swept by the same throttled `sweepRetention`, with the same `onEvict` archival hooks and subtree cascade. A namespaced worker never sweeps another partition's scope.
  - **`engine.purgeRuns(scope, { batchSize?, cancelLive?, children? })` / `engine.purgeNamespace(ns)`**: hard-delete every run a scope matches with its child subtree (children inherit `namespace`, not `tags` — they go with their root either way), in bounded batches, sweeping their buffered signals. Live runs are cancelled first (`cancelLive: false` keeps them). An empty scope is rejected.
  - New exports: `RunScope`, `isNonEmptyRunScope`, `TERMINAL_RUN_STATUSES`, `TerminalRunStatus`, `ScopedRetentionPolicy`.

- [#220](https://github.com/DavideCarvalho/adonis-agora-durable/pull/220) [`0d19781`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/0d1978138af2bb5f7348b49dd618fad77aa4c200) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - **Start-time concurrency quotas** — port of nestjs-durable#336. Cap how many runs sharing a key can be in flight and reject the start that would exceed it ("a tenant can have at most 8 turns executing"), without a hand-rolled count gate.
  
  - `static workflow = { concurrency: { key: (input) => …, limit, countStatuses? } }` (also `engine.register` / `registerRemote`), or per start with `StartOptions.concurrency: { key, limit, countStatuses? }` (overrides the workflow's). The key is global, so several workflows can share one quota; `limit` may be an async function of the key; `countStatuses` narrows what occupies a slot (default: every non-terminal status).
  - Over the limit `start` throws **`ConcurrencyLimitError`** (`key`, `limit`, `active`, `workflow`) and creates nothing; an idempotent re-start of an existing run id is never rejected. Quota-bearing runs carry the engine-minted tag `concurrency:<key>`.
  - New optional `StateStore.countRuns(query)` — one `COUNT(*)` over the `listRuns` predicates — implemented by the Lucid and in-memory stores and `CodecStateStore`, and covered by the shared contract. The engine falls back to counting a listing for a custom store.
  
  A soft cap under a race (count and insert are separate statements); use `singleton` for a strict, queueing per-key limit.

## 0.41.1

### Patch Changes

- [#202](https://github.com/DavideCarvalho/adonis-agora-durable/pull/202) [`573a198`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/573a198ae5e1e69503f3a37d3b9817da07b038c4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A run is no longer counted, dead-lettered or executed twice when its turn settles while the orphan sweep is looking at it.
  
  Port of the same race fixed in the NestJS core (nestjs-durable#331), seen there as intermittently hung durable chat turns where an in-process worker answers a dispatched step in a couple of milliseconds:
  
  - **A turn releases its lease only after its settled state is written.** `runExecution` returned `this.settleRun(...)` (and `this.parkBlocked(...)`) without awaiting it inside `try … finally { releaseRunLock }`, so the `finally` ran first: a first turn that completed, failed or parked `blocked` sat unlocked while its row still read `running`, which is what `listOrphanedRuns` returns for a crashed turn. Every settle in that block is now `return await`ed. (The suspend settle was already awaited.)
  - **`recoverIncomplete` decides on the run it locked, not the one it listed.** It trusted the listed `running` status: a run that settled between the listing and `tryLockRun` got a recovery attempt counted and, past `maxRecoveryAttempts`, an unconditional `dead` written over a completed or suspended run. It now re-reads the run under the lease and releases it again unless it still reads `running`. The dead-letter write is also conditional on `running`, so a lease-free `cancel()` landing after that re-read is not overwritten with `dead`.
  - **A replay re-reads a `pending` remote step before acting on it.** With `remoteRedispatchMs` set, a replay that found its step pending in its start-of-execution snapshot stamped the lease by writing `{ ...snapshot, wakeAt }` back, overwriting a result that had landed since with `pending` and parking the run on a lease an hour out. The step is now re-read from the store first; a result that has landed is replayed instead.

## 0.41.0

### Minor Changes

- [#198](https://github.com/DavideCarvalho/adonis-agora-durable/pull/198) [`2b74239`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2b74239efc6defb62d7f978d8df060384791447a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Re-drive a `gather_calls` step whose worker was killed mid-step, instead of orphaning it forever.
  
  A polyglot workflow's turn declares its fan-out as `call` commands; `applyCommands` writes a
  `pending` checkpoint and dispatches each one. On every later turn the worker's replay RE-EMITS the
  calls it is still waiting on, and the engine skips a command whose checkpoint already exists — the
  guard that stops a partially-settled fan-out from double-dispatching its live siblings.
  
  That guard had no notion of a LOST job. A worker killed mid-step (an OOM kill) takes its in-flight
  job with it, and the transport cannot always put it back: the `bullmq` transport's terminal-failure
  bridge (`worker.on('failed')`) only exists inside a JS consumer, so a first-class Python fleet (see
  `docs/python.mdx`) has none; the `queue` transport's stalled-claim sweep gives up past
  `maxStalledCount`, and never runs at all on an adapter without `recoverStalledJobs`. Nothing then
  publishes a `StepResult`, so the checkpoint stayed `pending` — "out for delivery" — and every turn
  skipped it: the run woke on the `reconcileMs` sweep, dispatched a turn, had the calls re-emitted,
  skipped them, and slept. Forever, with `attempts` never leaving 1 and the checkpoint's `wakeAt` NULL.
  
  Those two tells named the gap exactly. `callRemote` (the `ctx.step` path) stamps a re-dispatch
  deadline on the pending checkpoint's `wakeAt` and honours `remoteRedispatchMs`; the `call` path did
  neither — so the self-heal `docs/reliability/failure-modes.mdx` documents as acting "on the
  checkpoint regardless of which transport lost the job" **did not exist for a fan-out**, no matter how
  it was configured.
  
  Now the two paths share one policy, and a pending remote checkpoint's `wakeAt` means the same thing
  in both: the step's LEASE.
  
  - A settled checkpoint always wins — a step that completed just before the crash is never re-run.
  - `remoteRedispatchMs` unset (still the default) keeps the by-design "re-suspend, never
    re-dispatch": a merely-slow worker is never double-run.
  - Set it and the dispatched step carries a lease, and the run suspends ON it (never later than the
    `reconcileMs` sweep would have woken it anyway). Only a LAPSED lease re-dispatches, bounded by
    `remoteRedispatchMax` (default 10); past the bound the step is failed `remote_step_lost`, which
    enters the run's history so the workflow's own error path surfaces it rather than the engine
    looping.
  - A step-scoped heartbeat now RENEWS that lease durably, so a worker still holding a long step keeps
    it — the in-memory rearm only ever protected a `timeoutMs` step, and only on the instance that
    dispatched it. The renewal is throttled by the lease itself (a write only once the window is half
    spent), so a worker beating every few seconds costs one read + one write per half
    `remoteRedispatchMs`, not one per beat — the same concern that throttles the liveness write in
    `persistHeartbeat`. And it is best-effort end to end: the renewal runs on the transport's SERIAL
    heartbeat handler, so no read or write of it can reject into that loop — a store hiccup that took the
    beat loop down would lapse every lease at once.
  - Observability: a re-drive emits `step.started` with `redispatched: true` and appends a `warn`
    `step.redispatched` event to the checkpoint's own trail (`step.lost` at the bound), so "re-driven
    after a lost worker" reads differently from a failure retry — in the dashboard and in the database.
  
  No schema change and no new config knob: `remoteRedispatchMs` / `remoteRedispatchMax` (already
  carried through from `config/durable.ts`) now simply mean what they say for a fan-out too.

## 0.40.0

### Minor Changes

- [`b62ce42`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b62ce428e6262cf78f55ac96ef1433a3197c1878) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Require cron-parser 5
  
  The optional `cron-parser` peer narrows from `^4.0.0 || ^5.0.0` to `^5.0.0`, and the
  scheduler no longer recognises v4's `parseExpression` entry point — an unsupported major
  now fails at load with a message naming the version it wants, rather than resolving to a
  parser this code no longer drives correctly.
  
  Only projects that schedule workflows by cron are affected, and only those still on
  cron-parser 4: install cron-parser 5. Nothing about cron expressions, timezones or fire
  times changes; the scheduler computed identical fires under both majors, which is what
  the compatibility suite asserted before this.

## 0.39.1

### Patch Changes

- [#168](https://github.com/DavideCarvalho/adonis-agora-durable/pull/168) [`eb7e642`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/eb7e642f0e956b00b0c177d34f30cb5747389f49) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A failing lease release no longer escapes the turn's `finally`.
  
  The `finally` that ends a turn releases the recovery lease — including on the failure path, where the thing that failed the run is frequently the same store the release has to talk to. A step that violates a DB constraint leaves Postgres refusing every further statement on that connection, so the release throws out of the `finally`, and in a turn driven as a background resume that surfaces as an unhandled rejection rather than a failed run.
  
  Now swallowed and warned, by the same argument `releaseInflightLocks` already makes: a lease is a lease. It expires, and `recoverIncomplete` re-drives whatever is still held. A lost release costs one lease window of latency; an escaping one costs the diagnosis.
  
  Found in an application whose test deliberately violates NOT NULL inside the persist transaction to prove the workflow ends in `error`. Every assertion passed and the suite still exited non-zero, with a lease UPDATE as the only clue.

## 0.39.0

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

### Patch Changes

- [#138](https://github.com/DavideCarvalho/adonis-agora-durable/pull/138) [`4916be2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4916be2b7129d6bceba2e7d2fc9c302b00d2c283) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Routine dependency refresh.
  
  `@adonis-agora/durable`'s optional `vitest` peer now accepts `^5.0.0` too (`^3.0.0 || ^4.0.0 || ^5.0.0`). The testing kit is exercised against vitest 5 in CI and the range only widens, so nothing that resolved before stops resolving. The package's stale `zod` devDependency (`3.25.76`) is realigned with the `zod@4.5.4` it already declares — and pnpm already resolved — as a runtime dependency; no published dependency range changes.
  
  `@adonis-agora/durable-eslint-plugin` picks up `@typescript-eslint/utils@8.69.0`.

## 0.38.3

### Patch Changes

- [#135](https://github.com/DavideCarvalho/adonis-agora-durable/pull/135) [`f6ebc53`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f6ebc5349c7a28ab1ad49a4d2597fbecea63d1ab) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Index-only schema repair now PROBEs the catalog before `CREATE INDEX` instead of blindly creating and swallowing the `already exists` failure. The old pattern is safe only in autocommit: inside an open transaction (e.g. a test suite's global transaction, or `ensureSchema` run under one) the failed `CREATE INDEX` aborts the whole transaction, and the swallowed error leaves callers with a poisoned transaction and no signal — every later statement cascades with "current transaction is aborted". The probe is a read-only catalog `SELECT` (`pg_indexes` / `sqlite_master` / `information_schema.statistics` by dialect; dialects outside the store's three declared targets keep the legacy best-effort path), so the repair never touches the database unless the index is genuinely missing — and when it is, the re-created index now counts as a repair and appears in the one-shot warning, like the column repairs already do.

## 0.38.2

### Patch Changes

- [#132](https://github.com/DavideCarvalho/adonis-agora-durable/pull/132) [`dfd0d81`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/dfd0d81de83dbe5bb5d3c9f8dd63e01bb18af924) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A consumed remote-step result no longer wedges the serial results loop behind the run it resumes.
  
  The engine's result handler awaited the resumed turn, and that turn can itself await the NEXT remote step in-memory (a `timeoutMs` step parks on its `pending` waiter) — whose result arrives on that SAME serial loop. One result then held its job un-acked while the awaited next result queued behind it: a self-deadlock broken only when the step's liveness timer fired (minutes) or the run failed — observed as handlers executing in ~2s while results piled in `active`, checkpoints stayed pending, and holders timed out.
  
  Semantics now: consuming a result settles its checkpoint (awaited, so the ack only lands once the completion is durable) and kicks the run's resume fire-and-forget (tracked for `drain`, rejection-captured). At-least-once resume is preserved via run state, not by holding the job: the run stays `suspended` with its reconcile `wakeAt`, so timer recovery re-drives it if the background resume throws or the process dies mid-turn. One visible contract change: a result popped by a pod that cannot resume the run (rolling-deploy skew) is now acked after settling instead of redelivered — the finished checkpoint survives and the next recovery tick replays past it.

## 0.38.1

### Patch Changes

- [#128](https://github.com/DavideCarvalho/adonis-agora-durable/pull/128) [`0968a3e`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/0968a3e6512381f2594b642aa0d0bca3e728c15f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `attachDurableOtel`'s root span now closes (error status, matching `run.failed`) when a run parks `blocked` via `capability.unavailable`/`protocol.incompatible`, instead of leaking — those two events never previously reached `endRoot()`, so a run stuck waiting on a missing capability or an incompatible worker fleet held its root span (and its entry in the bridge's internal `roots` Map) open for the rest of the process's life. Resuming a blocked run doesn't re-emit `run.started`, so no second root span opens for it later.

## 0.38.0

### Minor Changes

- [#123](https://github.com/DavideCarvalho/adonis-agora-durable/pull/123) [`a051483`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/a0514831ffeabb0ba8ba713a22f4d263dedcb542) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Security wave for the console and the multi-tenant trust boundary.
  
  **⚠️ Behavior change — the console now fails closed everywhere.** The default `authorize` guard no
  longer opens the dashboard outside `NODE_ENV=production`: it requires `DURABLE_DASHBOARD_TOKEN` in
  every environment, denying all requests when the var is unset. That old branch left dev boxes,
  staging, and any deployment with an unset/misspelled `NODE_ENV` serving an unauthenticated console
  whose destructive endpoints (bulk cancel-with-compensation on an empty filter, fix-and-replay with
  arbitrary input) a malicious page could fire as simple cross-origin POSTs. **Migration:** configure
  `dashboardAuth`, set `DURABLE_DASHBOARD_TOKEN` / your own `authorize`, or — for local development
  only — spell out `allowUnauthenticated: true` (it warns at boot). When `dashboardAuth` is
  configured, the session guard is the gate and the default token guard steps aside.
  
  Also in this wave:
  
  - **Cross-site rejection**: browser-originated cross-site mutating requests (by `Sec-Fetch-Site`,
    else `Origin` vs `Host`) get a 403 before any handler — CSRF defense-in-depth over the Lax
    session cookie. Non-browser clients are unaffected.
  - **Session roles + audit**: a `dashboardAuth` session with a NON-EMPTY `roles` list must include
    `operator`/`admin` to hit mutating routes (empty list keeps full access — back-compat). Every
    mutating attempt is audited (actor, method, path) via the app logger or a config `audit` hook.
  - **Payload caps**: fix-and-replay input and signal/update/task bodies are capped at 1 MiB (413).
  - **Open-redirect fix**: `sanitizeReturnTo` now rejects backslash variants (`/\evil.com` — browsers
    normalize `\` to `/`).
  - **Query-string token restricted to GET**: `?token=` exists only for the SSE live-tail
    (`EventSource` cannot set headers); it no longer authorizes mutating routes.
  - **Session hardening**: `Secure` cookie forced in production even behind a proxy without
    trustProxy; login/session-mint endpoints rate-limited (10/min per address); `POST /logout` added
    alongside the GET.
  - **500s stop leaking**: handler failures return a generic body; the detail (driver messages,
    stacks) goes to the app logger.
  - **SSE budget**: per-instance (100) and per-address (10) caps on open event streams, plus a 25s
    server heartbeat so dead clients are reaped instead of holding engine subscriptions forever.
  - **Tenant trust boundary**: the run-request responder logs a LOUD warning when started without a
    `verifyTenant` (the wire tenant claim is then trusted verbatim); `signTenantToken` gains optional
    expiry (`{ ttlMs }`, signed into the claim so it can't be stripped) and `hmacTenantVerifier`
    accepts a secret list for two-step rotation — both additive, legacy tokens keep verifying.
  - **Codec coverage made honest**: `CodecStateStore` documents that the default covers only
    `input`/`output`, and gains `{ coverage: 'extended' }` to also encode step events, errors and
    heartbeat progress (fresh tables / self-detecting codecs only — see the docs). It also forwards
    `recordStepHeartbeat` now (wrapping a store with a codec used to silently drop persisted step
    liveness). New dashboard `redact` config hooks strip PII from the serialized run/checkpoint
    shapes the console renders.
  - **LIKE escaping**: tag values and picker search needles containing `%`/`_` now match literally in
    the Lucid store instead of widening into patterns (the conformance suite asserts it).

## 0.37.0

### Minor Changes

- [#120](https://github.com/DavideCarvalho/adonis-agora-durable/pull/120) [`db4386c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/db4386cbe3596ca4a4d85b29c2f45f52f0fdce09) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Widen the optional `@adonisjs/redis` peer to also accept `^11.0.0` (was `^9.2.0 || ^10.0.0`).
  
  `RedisAdmissionBackend` and `RedisControlPlane` duck-type over `ioredis`/`@adonisjs/redis`'s `RedisConnection`, and the compile-time assignability check in `test/types/redis-pubsub-assignability.ts` still passes unchanged against `@adonisjs/redis@11` — its `RedisConnection`/pub-sub shape didn't change in a way that affects this package's surface. No code changes; peer ranges only ever widen.

## 0.36.0

### Minor Changes

- [#115](https://github.com/DavideCarvalho/adonis-agora-durable/pull/115) [`19fcf54`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19fcf5447f5112e51a4c2c701503c691c9f23aff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Everything durable: every correctness-critical piece of engine state that used to live only in one
  pod's memory now has a durable anchor in the store, and lease fencing keeps zombie executors from
  writing over the new owner's work.
  
  - **Lease fencing.** `StateStore.releaseRunLock` gained an optional `owner` argument (conditional,
    atomic — like `renewRunLock`); the engine releases owner-scoped everywhere, so a stale executor
    can no longer wipe the lease of the instance that took over (which could cascade into a third
    concurrent executor). A renew that reports takeover — or a `drain()` timeout release — now FENCES
    the in-flight turn: its settle degrades to a read-only echo and the new owner's writes win.
    Custom stores implemented against the old single-argument signature keep working (they just skip
    the fencing).
  - **Continue-as-new is crash-safe.** The continuation run is persisted BEFORE the parent's terminal
    write (previously it only existed as an in-memory deferred start — a SIGKILL in the gap lost the
    chain forever, undetectably). The continuation also inherits the parent run's `namespace` now.
  - **Child completions re-derive from the store.** If a child's terminal notify signal is lost
    (crash between the child's settle and the signal write), the parent's `ctx.child` / `ctx.all` /
    remote `startChild` re-registration reads the child's run row and synthesizes the exact
    completion the signal would have carried — instead of re-suspending forever. A cancelled child
    now surfaces to a waiting parent as a failure. `notifyParent` retries once and warns instead of
    swallowing delivery errors silently.
  - **Saga compensations are checkpointed.** Each compensation owns a reserved negative checkpoint
    seq (`-2 - idx`): dispatched undos persist `pending` before dispatch and settle on the outcome,
    so a worker result consumed by ANOTHER pod (shared results queue) completes the unwind instead of
    being dropped, a re-driven unwind skips undos already done (no double refunds) and resumes the
    attempt count, and a dispatched undo with no `timeoutMs` is bounded by the new
    `compensationTimeoutMs` config (default 5 min) instead of awaiting forever.
  - **Compensating cancel survives crashes and pod handoffs.** `cancel({ compensate: true })` also
    persists a durable `cancel:<runId>` marker; whichever pod next drives the run honors it, even if
    the pod that took the cancel request couldn't run the workflow.
  - **Flow-control slots release cross-pod.** The admitted queue is persisted on the step's `pending`
    checkpoint (new nullable `queue` column, auto-repaired on boot), so the instance that receives
    the result frees the slot — previously an in-memory map on the dispatching pod leaked the slot
    whenever another pod completed the step, starving `concurrency: N` down to zero. A `{ queue }`
    on a `timeoutMs` step is no longer silently ignored: the same admission gate now applies.
  - **Racing starts converge.** `StateStore.createRun` must reject a duplicate id (SQL stores already
    did via their primary key; the in-memory store now matches, and the conformance suite asserts
    it). The engine converges a losing `start`/`signalWithStart`/scheduler-tick race on the winner's
    run instead of surfacing a unique-constraint error (which could abort a scheduler tick or lose a
    `signalWithStart` signal).
  - **`recoverIncomplete` can't resurrect a settled run.** The `running → pending` recovery flip is
    now a conditional write under the held lease, so a redelivered result that settled the run in the
    gap wins — no more clobbering `completed` back to `pending` and re-executing a finished run.
  - **`sweepTimeouts` cancels properly.** An execution-timeout sweep now cascades to the child
    subtree, notifies the owning worker to abort, wakes a waiting parent, frees a singleton slot, and
    times out each run against the version it started on.
  - **Small hardening.** Backoff exponents are clamped (no more `Infinity` → hot retry loop past
    ~attempt 40); liveness windows above Node's `setTimeout` max (≈24.8 days) no longer fire
    immediately; a transient store error inside `waitForRun`'s check no longer surfaces as an
    unhandled rejection.

- [#115](https://github.com/DavideCarvalho/adonis-agora-durable/pull/115) [`19fcf54`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/19fcf5447f5112e51a4c2c701503c691c9f23aff) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Performance wave + new features.
  
  **Performance** — the poll loops now push their predicates into the store instead of fetching
  everything and filtering in process:
  
  - Recovery asks for ORPHANS only (`listOrphanedRuns`: running + free/expired lease, bounded) —
    previously every worker fetched every running run once per second and issued one doomed lock-probe
    UPDATE per row. The execution-timeout sweep and the blocked-run poll each become one bounded query
    (`createdBefore` / `wakeBefore` pushdown); due-timer polls are capped per tick.
  - Checkpoint saves and signal-waiter registrations are single native upserts
    (`INSERT … ON CONFLICT … DO UPDATE`) instead of a read-then-write transaction — the hottest write
    path drops from 4 round trips to 1.
  - The dashboard resolves each page's `waiting` column via the indexed `listSignalWaitersByRunIds`
    instead of scanning the entire signal-waiter table per page load; new `run_id` and `created_at`
    indexes ship via the schema auto-repair.
  - Picked-up runs execute with bounded parallelism (8) per tick, so one slow turn no longer
    serializes the rest; worker-health queries fan out in parallel; the BullMQ worker-descriptor
    lookup is memoized (5s TTL) and SCAN pages read via MGET.
  - `deleteRun` sweeps the run's buffered `child:`/`cancel:` signals (previously an unbounded leak —
    one row per never-joined spawn, forever). Pollers add ±20% sleep jitter (thundering herd) and
    opt-in idle backoff.
  - A suspension now records WHICH checkpoint seqs it waits on, and the settle re-checks them — a
    signal/result that landed mid-turn (whose resume no-oped on the held lease) re-drives immediately
    instead of waiting out the reconcile interval (or forever with `reconcileMs: 0`).
  
  **Features**:
  
  - **Console human-in-the-loop**: `POST /api/runs/:id/signal` (guarded to tokens the run actually
    waits on; `force` to buffer), `POST /api/runs/:id/update/:name` (validator-gated, 422 with the
    reason), `POST /api/runs/:id/tasks/:name/complete|fail` (honest delivered-vs-buffered reporting).
  - **Runtime schedule control**: `engine.listSchedules()` (fire windows + effective pause state),
    `engine.setSchedulePaused(key, paused)` — fleet-wide via a `schedulePause` control-plane message,
    a runtime override that wins over the config until redeploy — and `engine.triggerSchedule(key)`
    (idempotent run-now); exposed at `GET /api/schedules` + `POST /api/schedules/:key/:action`.
  - **Retention**: `retention: { completed: '30d', … }` hard-deletes terminal runs past their age (by
    last activity) as a throttled worker-tick phase; `engine.onEvict((run, checkpoints) => …)`
    archives before deletion (a throwing hook skips that run's delete).
  - **Run origin attribution**: `WorkflowOptions.origin` / `register(…, { origin })` /
    `StartOptions.origin` stamp which package produced a run; filterable (`RunQuery.origin`),
    facetable, on the run summary — lighting up the console's origin sidebar.
  - **Worker telemetry**: BullMQ worker heartbeats carry a `WorkerStatus` payload (concurrency,
    in-flight, RSS, CPU%, throughput/min, p95) — lighting up the console's worker cards.
  - **Delayed starts**: `StartOptions.startAt` parks the run on its durable wake timer — no
    `ctx.sleep` polluting the body or its history.
  - **Stalled-run pager**: `engine.onStalled(listener)` + `stalledAfter: '15m'` pages once per
    stranded episode (wake-forever suspensions, old pending remote steps with silent heartbeats).
  - **Sliding-window rate limit**: `rateLimit: { …, algorithm: 'sliding' }` counts admissions over a
    rolling window (in-process and Redis-Lua backends) — no 2× burst at window boundaries, precise
    earliest-retry instants.
  - **Replay-CI loop**: `node ace durable:export <runId> [--out fixture.json]` + `captureHistory` +
    `parseRunHistory` feed `assertReplayable`, so a step rename/reorder fails CI before it corrupts an
    in-flight run on deploy.
  - **OpenAPI**: `GET <path>/api/openapi.json` serves the dashboard API's machine-readable contract,
    with a drift-guard spec pinning it to the route table.
  - **Dashboard API filters**: `createdAfter`/`createdBefore` (epoch ms or ISO) and `origin` now push
    down server-side.

## 0.35.1

### Patch Changes

- [#113](https://github.com/DavideCarvalho/adonis-agora-durable/pull/113) [`e967eb7`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/e967eb77cb5314745fd32f46698e961152462223) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `drain()` now releases the recovery leases of runs still tracked in-flight on return, on both the settled and timeout paths. A shutting-down process hands off fast: the next boot's recovery reclaims the frontier work in seconds instead of waiting out the lease expiry.

## 0.35.0

### Minor Changes

- [#111](https://github.com/DavideCarvalho/adonis-agora-durable/pull/111) [`c2609c2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c2609c2318edaecee3d3afba0407a1bb47a9b719) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Adiciona `namespace` em `ScheduledWorkflow`/`static schedule`: a janela disparada nasce carimbada com o pool nomeado, independentemente de qual `durable:work` ganhou a corrida do tick. Sem isto, uma schedule colocada é descoberta por TODOS os pools que carregam o workflow, e um pool sem a capacidade exigida pelos steps (ex.: o worker de chat, sem Chrome) pode criar o run no próprio namespace — onde ninguém serve as filas dos steps, e a janela morre em `RemoteStepTimeout`/erro de binário ausente. O pin não toca no run-id (ainda o bucket de tempo): a garantia exactly-once entre instâncias correndo o mesmo tick é preservada, e a verificação de namespace do `resume` já garante que só o pool-alvo pega o run. `namespace` ausente = comportamento histórico (herda o namespace do engine que dispara).
  
  O pin também fica visível: a extensão de telescope agora reporta `namespace` como `pool` do schedule (mirror estrutural do `ScheduleContribution` do `@adonis-agora/telescope`), então a tela Live Schedules mostra para qual pool cada agenda manda seus runs.

## 0.34.0

### Minor Changes

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Adiciona `consumers: 'never'`: o processo vira um produtor puro — despacha runs e lê o store, mas nunca inicia os consumer loops do broker, em qualquer ambiente. Para frotas web que dividem um Redis com o `durable:work`, eliminando a corrida por entregas ponto-a-ponto (tasks, resultados, heartbeats); o worker reabilita o consumo para si via `engine.startConsumers()`.

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Filtros do console sobre o `@adonis-agora/filter` no estilo unificado: a listagem, os pickers e o bulk falam o envelope `filter[...]` construído com as classes do `filter-client` (`new FilterQueryBuilder()`, pickers via `.groupByCount()`), e o servidor os serve com a classe `RunFilter` (`BaseFilter<RunQueryDraft>`, um método por chave) — listagem via `applyCustomFilter`, valores via `groupByCountFromRequest` com o adapter do console. A grafia plana (`?tag=&attr=key:op:value`) continua valendo pelo mesmo pipeline; atributos viajam opacos (`filter[attr]=key:op:value`) porque as chaves são dinâmicas. Filtro estruturado recusado responde `400` em vez de alargar em silêncio. Requer `@adonis-agora/filter@0.9.0` e `@adonis-agora/filter-client@0.3.0`.

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console passa a filtrar por selects com autocomplete e texto: os filtros de tag, tenant e atributos do dashboard viram value pickers — listam o que os runs realmente contêm (contados no servidor, com busca e paginação), aceitam vários valores por eixo e aceitam valor digitado. Inclui o endpoint `GET /runs/values`, filtros multi-valor em `RunQuery` (`workflows`/`tags`/`namespaces`, operador `in` nos atributos) e a enumeração `runValueFacets` nos stores Lucid e in-memory — o mesmo comportamento do console do nestjs-durable.

### Patch Changes

- [#109](https://github.com/DavideCarvalho/adonis-agora-durable/pull/109) [`f1e2194`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/f1e21949fb5c1f4e1139513cc9dde4c18561fe0c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Salva timeout espúrio de step remoto cujo resultado já foi gravado: no vencimento da janela de liveness, o engine re-lê o checkpoint — concluído, resolve com o output gravado em vez de estourar `RemoteStepTimeout`. Cobre o caso de fila de resultados compartilhada (web+worker), onde outra instância consome o resultado e completa o checkpoint sem resolver o await in-memory de quem despachou.

## 0.33.0

### Minor Changes

- [#107](https://github.com/DavideCarvalho/adonis-agora-durable/pull/107) [`5722157`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5722157a3861d4203412317287405ca66cedec1d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Adiciona `consumers: 'never'`: o processo vira um produtor puro — despacha runs e lê o store, mas nunca inicia os consumer loops do broker, em qualquer ambiente. Para frotas web que dividem um Redis com o `durable:work`, eliminando a corrida por entregas ponto-a-ponto (tasks, resultados, heartbeats); o worker reabilita o consumo para si via `engine.startConsumers()`.

### Patch Changes

- [#107](https://github.com/DavideCarvalho/adonis-agora-durable/pull/107) [`5722157`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5722157a3861d4203412317287405ca66cedec1d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Salva timeout espúrio de step remoto cujo resultado já foi gravado: no vencimento da janela de liveness, o engine re-lê o checkpoint — concluído, resolve com o output gravado em vez de estourar `RemoteStepTimeout`. Cobre o caso de fila de resultados compartilhada (web+worker), onde outra instância consome o resultado e completa o checkpoint sem resolver o await in-memory de quem despachou.

## 0.32.1

### Patch Changes

- [#105](https://github.com/DavideCarvalho/adonis-agora-durable/pull/105) [`af1d790`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/af1d790aacc52528ba3b06b7e395ef3e0ff74358) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Salva timeout espúrio de step remoto cujo resultado já foi gravado: no vencimento da janela de liveness, o engine re-lê o checkpoint — concluído, resolve com o output gravado em vez de estourar `RemoteStepTimeout`. Cobre o caso de fila de resultados compartilhada (web+worker), onde outra instância consome o resultado e completa o checkpoint sem resolver o await in-memory de quem despachou.

## 0.32.0

### Minor Changes

- [#103](https://github.com/DavideCarvalho/adonis-agora-durable/pull/103) [`34a3f17`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/34a3f17213535bd7917633e78a63694cc2a5f9cf) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - O tick diz o que ele é: trabalho de scheduler, e sondagem que não vale entry
  
  O worker dá um tick por segundo, e cada tick faz quatro leituras que só perguntam ao
  store "tem trabalho?". Numa janela medida de 12h em produção elas viraram 182.868 das
  320.754 entries do telescope daquele app — 57% de tudo, contra 6.363 queries do app
  inteiro. O laço não estava caro no banco (4 queries/s a ~1,2ms), estava caro na atenção
  de quem precisa ler o painel.
  
  Duas marcações, e a diferença entre elas é o ponto:
  
  - as quatro leituras de sondagem (`listPendingRuns`, `listIncompleteRuns`,
    `listDueTimers` e o `listRuns` dos `blocked`) rodam dentro de `asHeartbeat` — uma
    ferramenta de observabilidade pode descartá-las;
  - o tick inteiro roda dentro de `withScheduleOrigin`, então o que ele ENCONTRA é gravado
    dizendo de onde veio, em vez do genérico "manual".
  
  O limite é estreito de propósito: a sonda some, o trabalho que ela acha fica. Lease,
  checkpoint e resultado da run continuam registrados — é isso que alguém abre o console
  para ver quando um workflow trava.
  
  Nada disso cria dependência: o driver é lido do slot global
  `Symbol.for('@agora/telescope:origin-scope')` de forma estrutural, exatamente como o
  `protocol.ts` já lê o `@adonis-agora/context`. Sem telescope instalado, tudo roda direto.

## 0.31.3

### Patch Changes

- [#97](https://github.com/DavideCarvalho/adonis-agora-durable/pull/97) [`3a84725`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/3a847258404174446ff2e553ad230ac934246c1f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - O link "abrir este run" do dashboard do telescope levava a um 404.
  
  O default era `/durable/runs/{runId}`, errado em duas coisas: o console é um SPA roteado
  por **hash** (`App.tsx` casa `window.location.hash` contra `#/run/<id>`), então um caminho
  comum nunca chega nele — quem responde é o router do app, com 404 — e o segmento estava no
  **plural** contra o singular que o SPA espera.
  
  Agora o default é `/durable#/run/{runId}`. Quem monta o console em outro path continua
  passando o seu via `runHref`, porque o template precisa carregar o mount path e este
  módulo não tem como sabê-lo.

## 0.31.2

### Patch Changes

- [#100](https://github.com/DavideCarvalho/adonis-agora-durable/pull/100) [`b2297e2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/b2297e2d5f567ab5b0b3d707457c68d6c596a668) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `node ace configure` now writes the `#workflows/*` and `#steps/*` subpath imports into the app's `package.json`.
  
  The barrels the assembler hooks generate import each module by alias (`#workflows/foo_workflow`), the way `@adonisjs/core`'s controllers barrel uses `#controllers/*`. The difference is that `#controllers/*` ships in the app skeleton and `#workflows/*` does not — so `configure` wired up barrels that named a specifier Node cannot resolve, and the app died at boot with `ERR_PACKAGE_IMPORT_NOT_DEFINED`, after a build that reported success.
  
  Existing apps: add these to `package.json` → `imports` (or re-run `configure`, which is now a no-op when they are already present and never overwrites an alias you point elsewhere):
  
  ```json
  "#workflows/*": "./app/workflows/*.js",
  "#steps/*": "./app/steps/*.js"
  ```

## 0.31.1

### Patch Changes

- [#98](https://github.com/DavideCarvalho/adonis-agora-durable/pull/98) [`4d61da2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/4d61da2cb0bf977706bdd62382cdd8f49bf7ee0f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix the assembler codegen hooks, which broke the build of every app that ran `node ace configure @adonis-agora/durable`. The configure step writes both hooks into `adonisrc.ts` by itself, and the build then died with:
  
  ```
  TypeError: handler.handle is not a function
  ```
  
  `@poppinss/hooks` — the runner the assembler drives its `init` hooks with — invokes a handler as `typeof handler === 'function' ? handler(...data) : handler.handle(action, ...data)`, so a non-function handler must expose `handle`. Both hooks exported `{ run }`. The same shape also mismatched the assembler's own `DefineHook` type, so a consumer's typecheck failed too.
  
  `workflowsHook()` / `stepsHook()` and the default exports of `@adonis-agora/durable/hooks/workflows` and `/hooks/steps` are now plain functions. If you called `workflowsHook().run(...)` directly, call the returned value itself; the wiring in `adonisrc.ts` is unchanged, and it now works instead of throwing.

## 0.31.0

### Minor Changes

- [#95](https://github.com/DavideCarvalho/adonis-agora-durable/pull/95) [`cef9b99`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/cef9b99d1a784828d002537b672e7a92219e24eb) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Add an embedded worker loop: `worker: { embedded: true }` in `config/durable.ts` runs the same loop `durable:work` drives inside the web process, so an app whose only background work is a cadence ships one image and one process instead of a second idle container.
  
  The loop starts only in the `web` environment — without that gate `node ace migration:run` would become a worker and `durable:work` would run two loops in one process. Shutdown stops and drains the loop before the transport and control plane close.

## 0.30.1

### Patch Changes

- [#93](https://github.com/DavideCarvalho/adonis-agora-durable/pull/93) [`2b42ba5`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/2b42ba5ed58b29744bc71b24a6c6dc04a38d7f77) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - O tick do agendador para de perguntar ao banco o que já sabe.
  
  O run id de um schedule é derivado da **janela** de disparo, então ele é constante
  durante toda ela. Mesmo assim, cada tick fazia `getRun` naquele id — uma consulta cuja
  resposta não podia ter mudado desde o tick anterior.
  
  Numa instalação real isso deu **~28 `select … where id = ?` por segundo** (14 schedules
  × 2 lookups × 2 pods), todos devolvendo a linha que o processo já tinha buscado. Um cron
  horário não está vencido em 3.599 dos 3.600 segundos, e o antigo perguntava em todos.
  
  Agora cada processo memoiza os ids que já observou existir, e o tick não faz I/O nenhum
  quando não há janela nova. A checagem de `overlap: 'skip'` também saiu do caminho quente:
  ela só importava quando havia algo a iniciar, e rodava a cada tick.
  
  **A idempotência entre workers não muda.** A memoização só pula trabalho que aquele
  processo viu acontecer; ela nunca é consultada para um id que ele não observou. Processo
  novo, e o primeiro tick de cada janela nova, continuam indo ao store — que é onde a
  corrida entre workers concorrentes é decidida. Há teste para isso.

## 0.30.0

### Minor Changes

- [#91](https://github.com/DavideCarvalho/adonis-agora-durable/pull/91) [`5c3100c`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5c3100c4e6101bd87f8180a95ef0ea31c49b3201) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A extensão do telescope agora contribui os `@Scheduled` descobertos para a tela Live
  Schedules.
  
  Essa tela lista o que `registerSchedule()` foi informado que existe, e ninguém informava
  — então ela vinha vazia. A alternativa era o app repetir a lista à mão, uma cópia dos
  decorators que diverge na primeira mudança de cron, em silêncio.
  
  O engine já tem a lista: `discoveredSchedules` **é** o que o `@Scheduled` declarou. A
  extensão responde o novo hook `schedules()` do telescope com ela, então o console mostra
  os decorators e não uma cópia deles. Segue sem importar `@adonis-agora/telescope`: é mais
  um método do contrato que o `telescope-sdk.ts` já espelha estruturalmente.
  
  Requer `@adonis-agora/telescope` com o hook `schedules()`.

## 0.29.0

### Minor Changes

- [#88](https://github.com/DavideCarvalho/adonis-agora-durable/pull/88) [`8873c6b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/8873c6b9f0a8c6a90af046368b8aa6309a2c7ad6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Dashboard: a refused page navigation now gets a real page instead of `{"error":"forbidden"}`.
  
  Opening the console without permission used to answer the browser with the same JSON the API
  gets. It now serves a built-in access-denied page in the console's own visual language — the
  status, a sentence explaining the refusal, a "Back to app" link and, when `dashboardAuth.login`
  is configured, a "Sign in" button. The Mode-A-only "Open this console from your application."
  notice uses the same page. API requests are unchanged (the SPA still relies on their JSON), and
  an `authorize` hook that redirects still wins.
  
  The page carries no inline `<script>`, so a nonce'd `script-src` CSP cannot break it; its inline
  `<style>` takes `@adonisjs/shield`'s request nonce when one exists.
  
  New `accessDenied` option on `config/durable_dashboard.ts` to customise it — an object
  (`brand`, `title`, `message`, `homeHref`, `loginHref`, `accent`, labels) to tweak the built-in
  page, or a function `(info, ctx) => html | void` to render it yourself or redirect.
  
  Also: the built-in `dashboardAuth` login page no longer dies under a nonce'd CSP. It is now a real
  HTML form that works without JavaScript — a form submit is answered with a redirect (to the page
  the operator came from, or back to the form with the error shown) while the page's own `fetch`
  keeps getting JSON — and its inline script/style carry `@adonisjs/shield`'s request nonce.
  `renderLoginPage` takes an optional `{ nonce, error, returnTo }`.

## 0.28.0

### Minor Changes

- [#84](https://github.com/DavideCarvalho/adonis-agora-durable/pull/84) [`5f8c6bd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5f8c6bd7dbd9e9afd723ce5dd0a0f29a706059b2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Remove the `GET <path>/legacy` route and the `renderDashboard` export behind it.
  
  `/legacy` served the console as it was before the React SPA: one self-contained page whose whole
  UI was an inline `<script>`. It was kept "for an environment where the SPA bundle cannot be
  served", but it could not have worked under the CSP a shield-hardened host runs
  (`script-src 'self' 'nonce-…'` drops that script whole, leaving a blank page behind a live,
  guarded route). The JSON API it called is unchanged — `GET /api/health` in particular stays — so
  a hand-written client keeps working; only the page is gone.

### Patch Changes

- [#84](https://github.com/DavideCarvalho/adonis-agora-durable/pull/84) [`5f8c6bd`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/5f8c6bd7dbd9e9afd723ce5dd0a0f29a706059b2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Dashboard: every API request 404 under a nonce CSP — fixed.
  
  The provider used to hand the SPA its mount/API base as an inline `<script>` setting
  `window.__DURABLE_BASE__`/`__DURABLE_API__`. A host with `script-src 'self' 'nonce-…'`
  (`@adonisjs/shield`'s `@nonce`, the recommended setup) drops that script silently; the SPA then fell
  back to `/durable/api`, and on any other mount path every request from a console that rendered
  perfectly well answered 404. The config now travels as a `<script type="application/json">` data
  block, which is never executed and so cannot be refused. Nothing to change on the host; the globals
  are still honoured as a fallback for tests and hand-embedding.

## 0.27.0

### Minor Changes

- [#82](https://github.com/DavideCarvalho/adonis-agora-durable/pull/82) [`fd47f0f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fd47f0f042f92872c5bf928efe8aaaedd3c2a604) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `cron-parser` v5 works, and the Redis-side peers accept their new majors
  
  The scheduler only spoke `cron-parser` v4 (`parseExpression`), while the peer range already
  promised `^4 || ^5` — installing v5 made every cron schedule throw at load. The parser shape is
  now detected when the module loads: v5's `CronExpressionParser.parse`, v4's `parseExpression`,
  and the ESM/CJS interop wrappers around either. A compat test loads the real v4 and v5 packages
  side by side and checks they agree on fire times across timezones and six-field expressions.
  
  Peer ranges widened, never narrowed: `@adonisjs/redis` `^9.2 || ^10`, `ioredis` `^5 || ^6`,
  `bullmq` `^5 || ^6`, `vitest` `^3 || ^4` (for the `testing` subpath). The suite runs against the
  new majors.

## 0.26.0

### Minor Changes

- [`c4a32e0`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c4a32e0d0d5938305785e988391069ab6e54ccca) - **Event-triggered workflows** — start a workflow when an external event fires, the sibling
  of `static schedule`:

  - `@OnEvent({ event })` — subscribe to an Adonis emitter event (exact name).
  - `@OnDiagnostic({ lib, event? })` — subscribe to an `@adonis-agora/diagnostics` channel
    (`agora:<lib>:<event>`), exact, regex over events, or every event of a lib.
  - `static on = [...]` — the colocated literal form (decorators only stamp it).
  - The durable provider bridges the Adonis emitter + the diagnostics registry into the
    engine: exact triggers route through `publishEvent` (idempotent by `evt:<id>:<workflow>`),
    regex/any triggers start the workflow directly with the event payload as input.

  ```ts
  @OnDiagnostic({ lib: "payments", event: "payment.succeeded" })
  export class ProcessPaymentWorkflow extends BaseWorkflow {
    static workflow = { name: "process-payment" };
    async run(ctx, input) {
      /* input = the payment.succeeded payload */
    }
  }
  ```

## 0.25.1

### Patch Changes

- [#78](https://github.com/DavideCarvalho/adonis-agora-durable/pull/78) [`bb587ec`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/bb587ec36d9bf0742b72eb74abd653fe349dd9ea) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Add TanStack Intent AI-agent skills

  Ships seven `SKILL.md` agent skills co-located with their packages and published in the npm tarballs via a new `"skills/"` entry in each package's `files` array:

  - `packages/adonis/skills/` — durable-setup, durable-workflows, durable-determinism, durable-transports-stores, durable-reliability, durable-cluster
  - `packages/dashboard/skills/` — durable-observability

  Each package also gains the `tanstack-intent` keyword and a devDependency on `@tanstack/intent`. Discovery artifacts (`_artifacts/domain_map.yaml`, `skill_spec.md`, `skill_tree.yaml`) live at the repo root, and `.github/workflows/check-skills.yml` validates skills on PRs.

## 0.25.0

### Minor Changes

- [#74](https://github.com/DavideCarvalho/adonis-agora-durable/pull/74) [`7cde22b`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7cde22b05ab0c67c3a6220e09e74bccecc898849) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - An engine with no `namespace` now drives every namespace, instead of only `'default'`.

  `namespace` was normalised to `'default'` at construction, so it was always a scope and never a
  wildcard: every engine polled exactly one pool, and `resume` of a run from another threw
  `NamespaceMismatch`. Serving several tenant pools therefore meant one control plane per pool.

  Leaving `namespace` unset now makes the instance an **operator**: its poll paths (`runPending`,
  `recoverIncomplete`, `resumeDueTimers`, `sweepTimeouts`, and the blocked poll) act on runs of every
  namespace, and the `resume` guard does not apply to it. Setting a `namespace` scopes an instance to
  one pool exactly as before, and a scoped engine still refuses a foreign run.

  Routing follows the run rather than the engine, which is what makes one operator able to serve many
  pools: a step now dispatches to `<name>@<run.namespace>`, with an explicit `StepDef.partition` still
  winning. A child run (`ctx.child`, `ctx.startChild`, and a remote worker's `startChild` command)
  inherits the **parent run's** namespace rather than the executing engine's — without that, an
  operator recovering a tenant's parent would dispatch its children to the operator's own pool.

  Additive for a deployment that never set `namespace`: runs are still stored in the `'default'` pool,
  `undefined`/`''`/`'default'` still collapse to the bare queue token, and the wire names are
  byte-identical. The one visible change there is that an operator no longer calls `useNamespace` on
  its transports — not propagating is what keeps it on the bare prefix every pool's queues derive from.

## 0.24.3

### Patch Changes

- [#72](https://github.com/DavideCarvalho/adonis-agora-durable/pull/72) [`fcd35eb`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/fcd35eb02fbc0d66e7140f5c1375d7e51e3b3503) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Restore the stub doc comments that `0.24.2` flattened.

  `0.24.2` fixed `configure` throwing by removing the backticks from four stub bodies. Removal was not necessary: Tempura accepts an **escaped** backtick, and renders it to a real one. The prose is now restored verbatim and escaped instead, so the generated `config/durable.ts`, `config/durable_dashboard.ts` and both migrations come out byte-identical to what the stubs always intended — with `` `createDurableTables` ``, `` `lucid` `` and the rest reading as code again in an editor tooltip.

  Those comments are load-bearing: they are what explain why the migration delegates instead of carrying its own DDL, and why `static disableTransactions = true` is required rather than a preference. No behaviour changes; the generated files differ from `0.24.2` only in that comment styling.

  The `{{{ … }}}` header keeps its unescaped backticks, as it must — it is evaluated as JavaScript.

## 0.24.2

### Patch Changes

- [#70](https://github.com/DavideCarvalho/adonis-agora-durable/pull/70) [`c3cadf2`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/c3cadf2f0d24ec8b8f63509688b92cfd680c358e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `node ace configure @adonis-agora/durable` aborting without writing any files.

  Adonis compiles a stub's body with Tempura, which builds it into a JavaScript template literal — so a backtick or a `${` anywhere in the body terminates that literal early and the stub throws at generation time. Four of the five published stubs carried backticks in their doc comments (the ordinary `` `memory` `` / `` `lucid` `` prose style), and `configure` throws on the first one it renders. Every published version therefore updated `adonisrc.ts` and then died with `Unexpected identifier 'transport'`, leaving the user with **no `config/durable.ts`, no `config/durable_dashboard.ts` and no migrations**.

  The four stub bodies now use plain identifiers instead. Nothing in the generated output changed except that comment styling, and `make:workflow` was already unaffected. The `{{{ … }}}` header keeps its backticks: it is evaluated as JavaScript, so `` app.migrationsPath(`${new Date().getTime()}_create_durable_tables.ts`) `` is both legitimate and required there.

  Two specs now guard it, both driving the real `app.stubs` pipeline that `codemods.makeUsingStub` runs: one asserts every stub renders to a non-empty file, the other that no body contains a backtick or `${`. The text assertion is deliberately scoped to the body so it never flags the header's legitimate use.

## 0.24.1

### Patch Changes

- [#66](https://github.com/DavideCarvalho/adonis-agora-durable/pull/66) [`1049422`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/104942213fc2aadf61e2e7c8199e56cbbaa735b7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Remove the `<23` upper bound from `engines.node`.

  `0.24.0` shipped `">=20.6.0 <23"` while every other package in the ecosystem declares `">=20.6.0"`. `engines.node` states which runtimes a package supports, so the ceiling asserted that durable does not run on Node 23 or newer — which is false. The practical effect was to exclude consumers already on Node 24: an install that only warns normally becomes a hard failure under `engine-strict`.

  There is no technical basis for the bound. It arrived in a commit titled "align Node to CI", which set it to the Node that CI happens to run rather than to a runtime constraint, and it was never applied to the sibling packages. The library uses no Node API that changed in 23+ (only long-stable builtins, with no version gates anywhere), the full test suite passes on Node 26, and an end-to-end run — durable execution, replay from checkpoints, saga compensation, `AsyncLocalStorage`-backed context, lifecycle events — behaves identically on Node 22 and Node 26.

  A new `engines.spec.ts` now pins the range across all three published packages and fails on either shape this field has gone wrong in before: an upper bound, or an exact pinned version.

## 0.24.0

### Minor Changes

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Export the ace-command building blocks and the schema-logger types from the package root.

  `runWorkerLoop`, `runTick`, `listRuns`, `retryRun`, `renderRunsTable`, `attachLiveness`, `filterStale`, `staleHint`, `parseDurationMs` and `DEFAULT_STALE_MS` back `durable:work` / `durable:runs` / `durable:retry` and were documented as composable, but lived in an internal barrel with no `exports` entry — importing any of them failed. `CreateDurableTablesOptions` and `DurableSchemaLogger` are exported too, so the third argument of `createDurableTables(db, connection, { logger })` is nameable in a migration.

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `config/durable.ts` now accepts `webhookUrl`, `admission`, `traceparent` and `trackStepStart`.

  All four existed only as `WorkflowEngineDeps`, reachable solely by constructing a `WorkflowEngine` by hand — so there was no supported way to configure a webhook callback URL or a fleet-wide flow-control backend from an AdonisJS app, and passing them in `defineConfig({ ... })` was an excess-property error (or, once cast away, a silent no-op). The provider now reads and forwards each one:

  - `webhookUrl: (token) => string` — populates the `url` on the object `ctx.webhook()` returns.
  - `admission: AdmissionBackend | AdmissionFactory` — a ready backend, or a lazy thunk built with the new `admissions` factory namespace. `admissions.redis({ connection })` resolves an `@adonisjs/redis` connection by name and makes every `{ queue }` concurrency/rate cap fleet-wide instead of per-pod, importing the peer dependency only when selected.
  - `traceparent: () => string | undefined` — an explicit builder wins over the `@adonis-agora/diagnostics-otel` global slot the provider already consumed, so a tracer durable does not know about can be bridged.
  - `trackStepStart: boolean` — turn off the extra in-flight `running` checkpoint on hot paths with many short local steps.

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `transports.queue(...)` and `transports.db(...)` now forward the isolation and reclaim options their transports already supported.

  Both factories silently dropped everything the underlying `QueueTransport` / `DbTransport` accepted beyond a handful of fields, so documented knobs were unreachable from `config/durable.ts`: there was no way to run two worker pools on one backend (`partition`), to segment a namespace explicitly, to tune the stalled-job reclaim sweep (`stalledCheckIntervalMs`, `stalledThresholdMs`, `maxStalledCount`), or to route poll-loop failures into the app logger (`onError`). All of them now pass through, and `group` is marked deprecated on both configs to match the transports, which route by handler name.

### Patch Changes

- [#64](https://github.com/DavideCarvalho/adonis-agora-durable/pull/64) [`81bc949`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/81bc949c007dd691aec1a361615e629ec6925841) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix "Cancel + Undo" in the dashboard silently performing a plain cancel.

  The console sends `POST /api/runs/:id/cancel?compensate=true` on the query string with no request body, but the handler read `compensate` from the JSON body only. The flag was therefore dropped on every cancel issued from the console: the request answered `200`, the UI reported success, and **the saga compensations never ran**. An operator who clicked a button labelled "Cancel and run saga compensations (undo completed steps in reverse)" was told it worked while completed steps were left in place — a wrong answer delivered silently, which is worse than a failed request.

  `cancelRun` and `bulkAction` now read the flag from either channel. An explicit body value still wins, so every existing body-based caller behaves exactly as before and the query string is purely additive.

  The coercion is an allowlist rather than a truthiness test — `?compensate=false` and `?compensate=0` mean **no**, where `Boolean(raw)` would have read both as yes and run an undo nobody asked for. Accepted: `true`/`1`/`yes`/`on` (and a bare `?compensate`) for yes, `false`/`0`/`no`/`off` for no, case- and whitespace-insensitive. An unrecognised value is now a `400` instead of falling back to a default the caller did not choose; previously `bulk` read any non-`'true'` value as no.

  Also on the client: `durableClient.bulk(...)` accepts `compensate`, so the bulk endpoint's documented `?compensate=true` is reachable from the SPA client at all — it previously had no way to send it.

- [#63](https://github.com/DavideCarvalho/adonis-agora-durable/pull/63) [`62a44a4`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/62a44a44b99c58d60fdb6d24767478e0c3cf19e5) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Declare `engines.node` as a supported RANGE again, and stop Renovate from re-pinning it.

  All three packages shipped an exact runtime string (`"node": "v22.23.2"` / `"node": "v26.7.0"`) instead of a range. `engines.node` states which runtimes a package supports, so an exact value warns on every consumer install on any other Node and fails hard under `engine-strict`. The values were rewritten by Renovate's global `rangeStrategy: "pin"`, so `renovate.json` now disables updates for the `engines` dep type — otherwise the fix is undone on the next cycle.

## 0.23.0

### Minor Changes

- [`7742d2f`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7742d2fada29de36f083be95394b3c9a805838fa) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `GET /runs` (the dashboard's runs list) now stamps `waiting` on a `suspended` run parked on a signal/webhook/child-await/breakpoint, resolved from one bulk `listSignalWaiters` scan — matching `@dudousxd/nestjs-durable-dashboard`'s list rows. Verified by running both dashboards side by side with live data: a run suspended on `ctx.waitForSignal` previously showed a generic "RUNNING" badge in the runs list (the underlying `listSignalWaiters` primitive existed on the store, but nothing wired it into the dashboard's list endpoint); it now shows "AWAITING / signal `<name>`" the same as the NestJS console. The single-run detail view was unaffected (it already derives this from the run's timeline).

- [`7cbd668`](https://github.com/DavideCarvalho/adonis-agora-durable/commit/7cbd668a3462f801fd0ef9fd516a54b88d19e8c4) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `durableTelescopeExtension()` now contributes `entryTypes` (`{ id: 'durable', label: 'Workflows', dot: 'bg-amber-400' }`), matching `nestjs-durable`'s extension — the "Workflows" nav badge now shows up in the Telescope dashboard's entry-type navigation.

## 0.22.0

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

### Patch Changes

- [`1aace98`](https://github.com/DavideCarvalho/adonis-durable/commit/1aace980b3294c52090e7affe0233917cf0aa118) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `MockAdapter` missing `renewJobs`, added to `@adonisjs/queue`'s `Adapter` interface

  A recent `@adonisjs/queue` bump added a `renewJobs` method to its `Adapter` interface. The queue
  transport's `MockAdapter` (used by the in-memory/testing transport) didn't implement it, which broke
  structural assignability to `Adapter`. It now has the same "unsupported" stub as the adapter's other
  not-yet-implemented methods.

## 0.21.1

### Patch Changes

- [`940f85b`](https://github.com/DavideCarvalho/adonis-durable/commit/940f85b1ed60717ebde2b1bb3c38abe40504ec8b) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Workflow classes can now use constructor dependency injection

  `registerWorkflowClass`/`registerWorkflowsFromDir`/`registerWorkflowsFromBarrel` accept an optional
  **workflow class factory**. The `durable_provider` passes `(Ctor) => app.container.make(Ctor)`, so a
  workflow's constructor is resolved by the AdonisJS IoC container — constructor parameters are
  injected just like `@adonisjs/queue` jobs. Without a factory (library/tests), the class is still
  instantiated with `new Ctor()` as before. The factory may return a promise (the container's `make`
  is async), so the registration functions are now async.

## 0.21.0

### Minor Changes

- [`fd02d95`](https://github.com/DavideCarvalho/adonis-durable/commit/fd02d955599d85c0daa4787e80bbf7fc6ff2c471) - `RedisPubSub` can now actually be satisfied by the two clients it advertises. Its docblock claimed "BOTH a raw `ioredis` instance and an `@adonisjs/redis` connection satisfy it structurally". Against the real typings, **neither did** — passing either one to `RedisControlPlane`/`defineConfig`'s `connection` was a compile error, on an API whose own feature detection is built on the assumption that callers can:

  - A real `Redis` failed on `subscribe`. The port declared `subscribe(channel, handler?)` — that is the `@adonisjs/redis` shape. ioredis's real overloads are `(...channels: (string | Buffer)[], callback?)`, where `callback` is a node-style `(err, result)` _completion_ callback, not a per-message handler; the two are not structurally compatible in either direction.
  - A real `RedisConnection` failed on `on`. The port declared `on?(event: string, listener)`; `@adonisjs/redis`'s is emittery-style `<Name extends keyof ConnectionEvents>(eventName, listener, options?)`, which a plain `string` event does not satisfy.

  It survived because every unit test hands the driver a hand-written fake, and the one spec that used a real client cast the mismatch away at the seam.

  `RedisPubSub` is now a union of the two real shapes — `IoredisPubSub | AdonisRedisPubSub` (both newly exported, along with `IoredisSubscriber`, the narrower surface of the `duplicate()`d subscriber, which cannot publish or re-duplicate). A named type guard maps the existing runtime feature test (`duplicate()` present ⇒ raw ioredis) onto the right arm, so the call sites narrow instead of casting. The three per-event `on` overloads also let the driver drop the `as never` it needed on every listener.

  No runtime behaviour changed: the detection, the channel name, the payload and the watchdog are all untouched, and the suite is unmoved at 984 passing.

  Marked minor rather than patch because `RedisPubSub` stops being an `interface`: a consumer writing `class MyFake implements RedisPubSub` no longer compiles (a class cannot implement a union) and must pick the arm it models. Values assignable to the old shape generally still are — this repo's own fakes needed only that one-word change.

- [`96f2ddf`](https://github.com/DavideCarvalho/adonis-durable/commit/96f2ddf4de29faa7b873bd640196f53c894c01ac) - The generated migration no longer copies the durable schema, and the schema self-heal is no longer silent.

  **Do you need to do anything?** Only if you want the repair recorded in your migration history — nothing is broken today, and nothing breaks on upgrade.

  - **You are on `autoSchema: true` (the default) and your app boots fine.** You may now see one new warning at boot, naming columns like `durable_step_checkpoints.last_heartbeat_at`. That is not a new fault — it is the library finally saying out loud something it has been doing silently at every boot: your database is missing columns the installed version writes, and `ensureSchema()` is adding them for you. Your data is fine and the columns are correct. To make it stop (and to stop depending on a runtime repair for your schema), add one migration:

    ```ts
    import { BaseSchema } from "@adonisjs/lucid/schema";
    import db from "@adonisjs/lucid/services/db";
    import { createDurableTables } from "@adonis-agora/durable";

    export default class extends BaseSchema {
      static disableTransactions = true;
      async up() {
        await createDurableTables(db, this.db.connectionName);
      }
      async down() {} // convergence only — it did not create these tables
    }
    ```

    It is idempotent, additive-only, and a no-op where the self-heal already ran. `static disableTransactions = true` is required: the DDL runs on a connection the `Database` manager checks out itself, so on a `pool: { max: 1 }` connection the migrator's transaction would hold the only connection and the migration would hang.

  - **You see no warning.** Nothing to do. Your migrations are current — the warning fires only on an applied repair, never on a schema that is already right, and never on a fresh database.

  - **You are on `autoSchema: false`.** You are the case that could actually be broken, because nothing repairs your schema at boot. If your `durable_step_checkpoints` lacks `last_heartbeat_at` / `heartbeat_progress`, step heartbeats have been silently discarded (the engine's heartbeat write is fire-and-forget, so it never surfaced). Run the migration above.

  **Why the change.** The migration stub reproduced the DDL that `createDurableTables` already produces, and the copy drifted twice — most recently missing `last_heartbeat_at` and `heartbeat_progress`, which `LucidStateStore.recordStepHeartbeat` writes on every beat. Fixing the stub did not help anyone who had already run `node ace configure`: their migration file is a frozen copy of the old DDL, and their app only worked because `ensureSchema()` patched the database at every boot with nothing recorded anywhere. A consumer audit found an app in exactly that state, byte-identical to the published stub, for eleven minor versions.

  So the schema now lives in one place. `node ace configure @adonis-agora/durable` generates a migration that calls `createDurableTables(db, this.db.connectionName)` (with `db` from `@adonisjs/lucid/services/db`) and `dropDurableTables` in `down()`, instead of a DDL snapshot that can go stale. The trade, taken deliberately: a migration that calls the library is not a frozen snapshot, so a fresh database follows the installed version rather than the version you generated under. That is what already happened at boot via `autoSchema`, `createDurableTables` only ever adds tables and nullable/defaulted columns, and the schema belongs to the library — hand-versioning it is what drifted in the first place.

  `createDurableTables(db, connectionName?, options?)` takes an optional third argument, `{ logger }`, to route the applied-repair warning into your own logger instead of `console`. Existing two-argument calls are unaffected. No exports moved and no signature broke; the DDL itself is unchanged.

  Not changed on purpose: `autoSchema`'s default (the repair stays on, and apps in production depend on it), the repair itself (it warns, it does not throw), and the engine's fire-and-forget heartbeat write (a lost liveness update genuinely never harms a run).

- [`e3a1a5e`](https://github.com/DavideCarvalho/adonis-durable/commit/e3a1a5ec5bc7c6f49a8f36982aab89d61695fefd) - Fix: an operator's `cancel` (or a timeout sweep, or crash-recovery's dead-letter) landing WHILE a run's in-flight turn was still executing used to be silently undone. `settleRun`'s `completed`/`failed` branches wrote the run's terminal status with an unconditional blind patch — no status predicate at all — so a turn that started from a snapshot taken before the cancel would finish and overwrite `cancelled` back to `completed`, and the waiting parent workflow would be told the child succeeded. The `suspended` branch had a narrower guard (re-reading the run and checking only for `cancelled`), but that read-then-write was itself a TOCTOU race across the same `await`.

  All three branches — plus `sweepTimeouts` (an unconditional `cancelled` write in a loop with awaits between iterations) and `parkBlocked` (a read-then-write guard that checked only `cancelled`/`completed`, missing `failed`/`dead`) — now go through a new atomic compare-and-set: the write applies only if the run's currently persisted status is still one it's legitimate to transition from, and the predicate is evaluated in the same statement as the write (the database, not a prior JS read, arbitrates), so two racing writers can never both apply.

  **`StateStore` implementers must add `updateRunIf(runId, expectedStatuses, patch): Promise<boolean>`** — a new required method on the contract, alongside the existing `updateRun`. It applies `patch` only if the run's current status is one of `expectedStatuses`, returning whether the write applied (never throwing on a non-match). For a SQL-backed store the predicate must be part of the `UPDATE ... WHERE` clause; a read-then-write in application code does not provide the same guarantee and reintroduces the exact race this fixes. `@adonis-agora/durable`'s own `LucidStateStore` and `InMemoryStateStore` (and the `CodecStateStore` payload-encryption decorator) already implement it; a custom `StateStore` adapter needs the same addition to keep conforming to the shared `runStateStoreContract` test kit.

### Patch Changes

- [`878a628`](https://github.com/DavideCarvalho/adonis-durable/commit/878a628b3bd83b9f2e69f57e23e0af4a8d402988) - Build: `pnpm build` can no longer exit 0 having emitted no JavaScript. `tsc` ran with `incremental: true` against a `.tsbuildinfo` that records what it already wrote to `dist/`, so removing `dist/` and leaving the buildinfo behind (a plain `rm -rf dist`, then a build) made the compiler conclude every output was current and emit nothing. The `copy:stubs` half is a plain `cp`, so it still ran: the result was a `dist/` holding `assets/` and `stubs/` and zero `.js` files, from a build that reported success. Turbo then wrote that empty directory into its cache as a successful `build` and replayed it — `>>> FULL TURBO` — on every later run, including from an otherwise clean tree, so one such build poisoned the cache for good.

  The build now removes `dist/` before compiling and compiles through a `tsconfig.build.json` with `incremental: false`, so it keeps no state that can disagree with `dist/`, and a new post-condition fails the build outright if `dist/` ends up without JavaScript or without the package entrypoint. That check runs inside the `build` script rather than in CI, which is what makes it cover `prepack` — the path a manual `pnpm publish` takes, and the one place turbo was never involved. `build` and `typecheck` also stop sharing a single buildinfo file, so the two turbo tasks can no longer race on it or restore each other's incremental state from cache.

  No published version is known to be affected. CI builds from a cold checkout, so the trigger (removing `dist/` from a tree that already had a buildinfo) does not arise there, and `@adonis-agora/durable`'s spec that imports the built `dist/src/index.js` hard-fails under CI when the build is missing — both release workflows run the suite before publishing. The exposure was a developer machine and any cache shared from one. There is nothing to re-install or re-publish because of this.

- [`809cd9e`](https://github.com/DavideCarvalho/adonis-durable/commit/809cd9ef732dbb9fd30c62dca79bae54e8458945) - Fix(bullmq): on the BullMQ transport, steps with a `timeoutMs` no longer false-timeout and get re-dispatched while still running. `#runTask` never passed the heartbeat callback to `runStepHandler`, even though `heartbeat()` and `onHeartbeat` were fully wired — so a healthy, actively-progressing long step emitted no beats, `engine.awaitWithHeartbeat` never rearmed its liveness window, and at `timeoutMs` the engine concluded the worker was dead and re-dispatched the same `stepId` while the original worker was still executing it. The transport now emits step heartbeats the engine's liveness window depends on, matching the `db` and `queue` transports.

- [`6bbcf6a`](https://github.com/DavideCarvalho/adonis-durable/commit/6bbcf6ac9eea3bbd3b070b6784edc9f5139c83e7) - `discoverWorkflows` now hands back a constructor you can actually call. `DiscoveredWorkflow.cls` was typed as `WorkflowClass`, which is deliberately `abstract new (...) => ...` — that shape exists so any `BaseWorkflow` subclass can be _referenced_ (`ctx.child(Cls)`, `engine.start(Cls)`), and an abstract constructor type is by definition not newable. So `new (await discoverWorkflows(dir))[0]!.cls()` failed to compile with `TS2511: Cannot create an instance of an abstract class`, even though the value is a real, instantiable class and `registerWorkflowClass` does exactly that `new Ctor()` internally, through a local cast that quietly asserted the concrete shape the public type withheld.

  `cls` is now a new exported `DiscoveredWorkflowClass` — the concrete `new () => { run(ctx, input) }` shape the module already relied on. Concrete constructor types stay assignable to `WorkflowClass`, so every reference-style use of a discovered class keeps compiling; the change only removes an error. Type-level only: no runtime behaviour changed, and the same `registerWorkflowClass` cast is now expressed in terms of the exported type instead of an inline duplicate.

- [`6be2a47`](https://github.com/DavideCarvalho/adonis-durable/commit/6be2a4791f9591a8db28e4744aa867b6cf998e12) - Fix: directory discovery of `app/workflows` and `app/steps` now finds `.ts` modules in a dev app instead of silently registering nothing. Both scanners derived the extension to import from this library's own compiled file (`import.meta.url`) rather than from the directory being scanned — resolved as `.js` from `node_modules` in a consuming app, so every `.ts` entry in `app/workflows` / `app/steps` was skipped with no warning. The extension is now derived from the scanned directory's own entries, preferring `.ts` when both a built `.js` and its `.ts` source are present (so a module is never registered twice).

- [`1359fea`](https://github.com/DavideCarvalho/adonis-durable/commit/1359fea60ecd1ce0df332006f5a1757c83c04e93) - Fix: `node ace add @adonis-agora/durable` now actually configures the package. The `configure` hook was only reachable through the `./configure` subpath, which AdonisJS never reads — it imports the package main and looks for `configure` there, so the command silently warned and did nothing (`Cannot configure module ... does not export the configure hook`). The package main now re-exports `configure`, so `node ace add` registers the provider, publishes `config/durable.ts` + `config/durable_dashboard.ts`, and publishes the migration stubs as documented.

- [`3e202d3`](https://github.com/DavideCarvalho/adonis-durable/commit/3e202d3e4c033ea1e708ed7c46c6b75794575a05) - Fix: the published migration stub (`node ace configure @adonis-agora/durable` → `migration:run`) now creates `last_heartbeat_at` and `heartbeat_progress` on `durable_step_checkpoints`. Those columns were only ever created by the `autoSchema: true` auto-schema path, never by the migration — so an app provisioned via `migration:run` (the documented path, and the only one when `autoSchema: false`) silently lost step-level heartbeat persistence: `LucidStateStore.recordStepHeartbeat` writes both columns on every beat, the engine swallows the resulting UPDATE error, and no heartbeat data ever showed up in the dashboard or in `durable:runs --stale`.

  Upgrade note for existing installs: apps on `autoSchema: true` (the default) pick up the two columns automatically on next boot — `createDurableTables` carries an in-place auto-migration for them. Apps on `autoSchema: false` need a follow-up migration adding `last_heartbeat_at` (bigInteger, nullable) and `heartbeat_progress` (text, nullable) to `durable_step_checkpoints`.

## 0.20.0

### Minor Changes

- [#43](https://github.com/DavideCarvalho/adonis-durable/pull/43) [`b4ba291`](https://github.com/DavideCarvalho/adonis-durable/commit/b4ba2916c3e8cdb198e86c60b7aac403df4df3d2) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - New `@Scheduled(...)` class decorator — the decorator form of the colocated `static schedule`. It only stamps `static schedule` on the class; normalization (key defaults, `workflow` fill-in, the `static workflow` requirement) stays in `workflowSchedules`, so both authoring forms behave identically:

  ```ts
  @Scheduled({ cron: '0 4 * * *', timezone: 'America/Sao_Paulo' })
  export default class CrawlWorkflow extends BaseWorkflow {
    static workflow = { name: 'crawl' }
    async run(ctx: WorkflowCtx) { … }
  }
  ```

  Repeated applications and an existing `static schedule` literal compose, accumulating in source order (top decorator first, then the literal). With several schedules on one class, prefer explicit `key`s over the positional `${name}:${i}` defaults — the key is part of the deterministic run id, and reordering declarations would silently re-key them.

## 0.19.2

### Patch Changes

- [#41](https://github.com/DavideCarvalho/adonis-durable/pull/41) [`b0c3e63`](https://github.com/DavideCarvalho/adonis-durable/commit/b0c3e63297973ac93b514a624c7ecb73c3093657) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The dashboard's `authorize` hook can now own its denial response. A hook that writes a redirect before returning `false` — e.g. `ctx.response.redirect('/login')`, the natural UX when the dashboard is guarded by the host app's own session (Authkit/session + role check) instead of a bearer token — used to have its 302 overwritten by the provider's uniform `403 {"error":"forbidden"}`. The provider now respects a response the hook already wrote (detected via the `Location` header) and only falls back to the 403 when the hook left the response untouched.

## 0.19.1

### Patch Changes

- [#39](https://github.com/DavideCarvalho/adonis-durable/pull/39) [`af88875`](https://github.com/DavideCarvalho/adonis-durable/commit/af888753ebf58f6acbc01ef67b764bb0fed5bc03) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - A result arriving after its run went terminal no longer resurrects the run.

  `completeRemoteResult` guarded only `cancelled`/`completed`: a late result for a **failed**/**dead** run settled the checkpoint and resumed it — observed in production as a `failed` run flipping to `suspended` and carrying on as if the failure never happened, racing whatever the operator had done about it (and, had the workflow used sagas, running AFTER compensations already unwound). Terminal is terminal: recovery of a failed run belongs to an explicit `requeue`/`durable:retry`, never to a stray result.

  Semantics now: for a failed/dead run, a late **success** still settles the checkpoint (salvage — an explicit retry's replay short-circuits the finished step instead of re-running minutes of real work) but never resumes; a late **failure** is dropped outright; the redelivered-result re-drive path (settled checkpoint → resume) also refuses terminal runs. Cancelled/completed behavior is unchanged.

## 0.19.0

### Minor Changes

- [#37](https://github.com/DavideCarvalho/adonis-durable/pull/37) [`9cff848`](https://github.com/DavideCarvalho/adonis-durable/commit/9cff84804bd3b8b3f63a3b7fd4b841b6346deb47) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Liveness follow-ups — both halves paid for in production:

  **`pickupTimeoutMs` + automatic pickup beat: queue wait is not silence.** The `timeoutMs` window is anchored at dispatch, but the stretch a job spends QUEUED produces no heartbeats by definition — a single-concurrency worker whose batches run ~15min made the next batch wait silently the whole time, and a dispatch-anchored window false-failed a healthy fleet. Now every worker emits an automatic pickup beat the moment it claims a task (via `runStepHandler` — this also stamps `lastHeartbeatAt` for handlers that never beat manually, so "queued" vs "executing" is visible on every remote checkpoint), and the new `pickupTimeoutMs` step option (def-level or per-call; defaults to `timeoutMs` — the historical behavior) governs the pre-first-beat stretch, handing over to the tighter `timeoutMs` once execution starts: `pickupTimeoutMs` = "how long may it stay queued", `timeoutMs` = "max silence while running". The heartbeat persist throttle lets a progress-carrying beat punch through when the last persisted beat had no payload, so the pickup beat never shadows the handler's first real progress.

  **Singleton release no longer orphans gated runs under a no-op run dispatcher.** `wakeNext` used to CLEAR the gated run's retry `wakeAt` before handing it to the run dispatcher — but the dispatcher may legitimately be a no-op (poll-only deployments where `durable:work` owns every pickup), which left the run `suspended` with no wake time, unreachable by every poll path, forever. It now stamps a due-now `wakeAt` instead: a real dispatcher still runs it immediately, and the timer poller is the guaranteed fallback (the run lease makes a double-drive a cheap no-op).

## 0.18.0

### Minor Changes

- [#35](https://github.com/DavideCarvalho/adonis-durable/pull/35) [`7668030`](https://github.com/DavideCarvalho/adonis-durable/commit/7668030d377bd879237c97efd98e4d553a995658) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Step-level liveness, end to end: `log.heartbeat(progress?)` for long step handlers.

  A long remote step (a 15-minute browser batch) was indistinguishable from a hung one: logs and sub-events only ship WITH the result, the heartbeat lane existed in every transport but nothing could emit into it, and the in-memory `timeoutMs` path persisted no checkpoint at all mid-flight — so status surfaces had to infer liveness from domain tables.

  Now the step handler's `StepLogger` carries `heartbeat(progress?)`: it travels immediately over the transport's heartbeat lane (throttled, ≥5s between emissions), rearms the step's `timeoutMs` window on the engine (a beating step never falsely times out — so `timeoutMs` can be tightened to "max tolerated silence" instead of "max total duration"), and the engine persists the latest beat on the step's checkpoint (throttled ≥10s, best-effort) as `StepCheckpoint.lastHeartbeatAt` / `heartbeatProgress` — visible cross-process via `listCheckpoints`, and in `durable:runs` (the PENDING column shows `hb <age>`; `--stale` no longer flags a step whose worker beat within the threshold).

  The in-memory `timeoutMs` path now also persists its `pending` checkpoint at dispatch (per attempt): the step becomes visible outside its process, beats have somewhere to land, and a result consumed by a different engine instance completes the checkpoint instead of being dropped. Replay semantics are unchanged (`timeoutMs` steps route to the in-memory path regardless of an existing pending row; `completed` still short-circuits).

  New optional store capability: `StateStore.recordStepHeartbeat(runId, seq, at, progress?)` (implemented by the Lucid and in-memory stores; the checkpoints table gains nullable `last_heartbeat_at`/`heartbeat_progress`, auto-migrated in place by `ensureSchema`).

## 0.17.1

### Patch Changes

- [#33](https://github.com/DavideCarvalho/adonis-durable/pull/33) [`43ba321`](https://github.com/DavideCarvalho/adonis-durable/commit/43ba3211b17780e05eabf5f446a413d646bce43f) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `runSchedules` now fires and reports only genuinely NEW windows. It used to call the (idempotent) `engine.start` for every due window's bucket id on every tick and count the no-op — so `durable:work` logged "N scheduled" every second for the rest of each window, reading like a run-per-tick flood when nothing was being started. The pre-check costs no extra I/O (`start` did the same `getRun` internally before its no-op return); a same-boundary race between instances can still briefly overcount the report, never the runs.

## 0.17.0

### Minor Changes

- [#31](https://github.com/DavideCarvalho/adonis-durable/pull/31) [`50701b4`](https://github.com/DavideCarvalho/adonis-durable/commit/50701b4ae06f08c4c75786aec69332a411bd190c) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Console/REPL processes no longer become accidental queue workers.

  Every booted app process used to subscribe the transport's consumer loops (step tasks, results, heartbeats, control): the engine's constructor binds results/heartbeats and the provider serves `app/steps` at boot. On a point-to-point broker transport that made ANY `node ace` process compete with the real worker fleet — a one-off command claimed step jobs it died with (observed in production as jobs wedged in `active` stamped with the worker ids of long-gone commands), stole results addressed to the long-lived engine, and a boot-time command with jobs queued never exited (the burst-drain loop kept feeding it, blocking a container's `exec durable:work` handoff forever).

  Now, with the new config default `consumers: 'auto'`, a `console`/`repl` process **defers** consumption: it can still dispatch runs, publish and read the store — a pure producer — while jobs stay queued for a real worker. `durable:work` declares itself a worker via the new `engine.startConsumers()` before its first tick, so the worker command behaves identically. Web and test processes keep today's eager behavior, and `consumers: 'always'` restores it everywhere (for a console script that must round-trip remote steps inline).

  New surface: optional `Transport.deferConsumers()` / `Transport.startConsumers()` (implemented by `QueueTransport`; in-process transports need no gating), `TransportPool.startConsumers()`, `WorkflowEngine.startConsumers()`, and `consumers?: 'auto' | 'always'` on the config.

## 0.16.1

### Patch Changes

- [#23](https://github.com/DavideCarvalho/adonis-durable/pull/23) [`6e4a3f1`](https://github.com/DavideCarvalho/adonis-durable/commit/6e4a3f12417e7ba30b970f7078e6baf972948549) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Corrige problemas de robustez no engine e no bootstrap:

  - **Efeitos pós-settle agora são aguardados pelo `drain()`.** Depois que um run era persistido no
    estado terminal, `settleRun` disparava `notifyParent` (que pode acordar e retomar um run PAI
    suspenso) e o `execute`/`cancel` disparavam o `wakeNext` do singleton — ambos fire-and-forget, fora
    do conjunto `inflight`. O `drain()` só esperava o `inflight`, então essas escritas no store
    escapavam da drenagem: em apps que rodam testes sob uma transação global do Lucid, o `updateRun` do
    pai/singleton disparava após o rollback, virando um unhandled rejection ("Transaction query already
    complete") depois da suíte passar — CI vermelho com testes verdes. Esses efeitos agora entram num
    registry `postSettle` que o `drain()` aguarda junto com o `inflight` (em laço, pois um efeito pode
    retomar outro run), sem que o caminho do `execute()` passe a bloquear neles — o retorno ao chamador
    continua imediato ao persistir o status.

  - **Mais três efeitos fire-and-forget internos passam a ser aguardados pelo `drain()`.** Eram da mesma
    classe do `notifyParent`/`wakeNext` — `queueMicrotask(...)` sem tracking, com escrita no store,
    disparados de dentro de um run que settla/cancela — e pré-existiam desde antes deste PR, expondo
    consumidores de cancelamento de child, entidades duráveis e compensação saga ao mesmo
    "Transaction query already complete" pós-teardown que este PR combate:

    - **`ctx.cancelChild`** (usado pelo `ctx.all` failFast p/ cancelar os irmãos sobreviventes): o
      `cancel()` — que escreve o filho e toda a cascata de cancelamento no store — agora entra no
      `postSettle` (defer de reentrância preservado, promise registrada de forma síncrona).
    - **`ctx.signalEntity`** (entidades duráveis): o `entities.dispatch` persiste via `signalWithStart`
      (createRun/signal do run da entidade), então a op passa a ser aguardada pelo `drain()`.
    - **Resume da compensação no cancel-compensate** (`engine.cancel({ compensate: true })`): o resume em
      background que replaya o run e roda as compensações até o `cancelled` terminal era um
      `queueMicrotask` não-rastreado, e o `resume()` só entra no `inflight` quando de fato é chamado (um
      microtask depois) — então o `drain()` podia ver os dois registries vazios nessa janela pré-`inflight`
      e retornar antes das escritas de compensação. Agora o resume deferido é segurado no `postSettle`
      (não é um `handoffRun`: aqui um run EXISTENTE é retomado, e sua execução já se auto-rastreia no
      `inflight` — só a janela antes da chamada precisava ser coberta).

  - **Os handoffs internos de run (`continue-as-new` e child deferido) também são aguardados pelo
    `drain()`.** Antes, ambos entravam por um `queueMicrotask(() => void this.start(...))` fire-and-forget:
    entre o settle do pai e o novo run entrar no `inflight` havia hops de microtask + I/O de store, e essa
    ponte ficava fora dos dois registries. O `drain()` podia observar `inflight` e `postSettle` vazios
    nessa janela e retornar cedo, deixando a persistência (`createRun`) e o processamento do run
    continuado/filho escaparem — o mesmo hazard "Transaction query already complete" pós-rollback, agora
    para quem usa continue-as-new/child workflows. Agora cada handoff é registrado no `postSettle` de
    forma síncrona no settle do pai (via `handoffRun`), preservando o defer de reentrância; com o
    dispatcher in-process padrão ele mesmo conduz o pickup (`leaseAndResume`, sem o guard de `draining`,
    pois é trabalho já em voo que o `drain()` aguarda), então a promise só resolve quando o run entrou no
    `inflight` e settlou. O run fica brevemente nos DOIS conjuntos, o que é inofensivo porque o laço do
    `drain()` re-snapshota ambos a cada iteração.

  - **`whenBootedApp()` agora falha com mensagem clara em vez de pendurar pra sempre.** O top-level
    `const app = await whenBootedApp()` do `services/main` ficava pendente SILENCIOSAMENTE se o
    `DurableProvider` não estivesse registrado nos providers — DX pior que um erro explícito. Agora um
    timeout (padrão 5s) rejeita com uma mensagem acionável apontando pra adicionar
    `"@adonis-agora/durable/durable_provider"` no `adonisrc.ts`. O caminho normal não é afetado: o
    provider registra antes do await, então o fast path devolve uma promise já resolvida (sem timer
    armado); mesmo quando um timer é armado ele é limpo — e `unref`'d — assim que o app chega.

  - **`services/main` não captura mais o singleton `app` do core de forma eager.** O
    `import app from '@adonisjs/core/services/app'` no topo do módulo é o mesmo dual-package hazard que
    já quebrou produção com o `@adonisjs/lucid`: com duas cópias físicas de `@adonisjs/core` na árvore
    (pnpm/hoist), a cópia importada pode não ser a que o `bin/server` bootou, deixando o `app` como
    `undefined`. Agora o `DurableProvider` alimenta a instância booted que RECEBE no `register()` para
    um módulo `services/booted_app`, e o `services/main` lê dali — imune ao split de cópias. O
    comportamento observável para os consumidores atuais (`import engine`, `import { runGateway }`) é
    idêntico.

## 0.16.0

### Minor Changes

- [#28](https://github.com/DavideCarvalho/adonis-durable/pull/28) [`024b7b5`](https://github.com/DavideCarvalho/adonis-durable/commit/024b7b54929284f2e88b782d108d2051af3d9d44) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `static workflow` now accepts `singleton` (a `SingletonConfig`), and `app/workflows` discovery carries it through to `engine.register`. Before this, per-key run serialization was reachable only via a manual `engine.register(name, version, fn, { singleton })` — which forced anyone who needed a mutexed _scheduled_ workflow to bypass the discovery convention entirely, because a colocated `static schedule` fires a new run per window whether or not the previous one is still active. Declaring `singleton: { key: () => '...' }` next to the schedule now serializes those windows natively: excess runs gate (suspended) and admit in creation order when the slot frees.

- [#24](https://github.com/DavideCarvalho/adonis-durable/pull/24) [`390a7c1`](https://github.com/DavideCarvalho/adonis-durable/commit/390a7c120e32f9f859f8b31936eb0a7b8471a63d) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `defineConfig` now carries `remoteRedispatchMs` / `remoteRedispatchMax` through to the engine. The engine has always implemented this store-driven net for a remote step whose dispatched job was LOST (worker crashed after claiming it, or the transport dropped the job) — but the AdonisJS provider built the engine from an explicit allowlist that omitted both keys, so the net could not be turned on from `config/durable.ts` at all, leaving `engine.redispatchPending(runId)` as the only (manual) recovery.

  Off by default, unchanged semantics: when set, a reconcile pass that finds a remote step still `pending` past the window re-dispatches it, bounded by `remoteRedispatchMax` (default 10). The window must exceed the longest legitimate run of the step, and steps must be idempotent — re-dispatch can double-run a step whose original job is merely slow.

- [#25](https://github.com/DavideCarvalho/adonis-durable/pull/25) [`a0dae13`](https://github.com/DavideCarvalho/adonis-durable/commit/a0dae13be123aebbd29b6cdafcf827b3191e410e) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - The `queue` transport now reclaims stalled jobs. It drives the `@adonisjs/queue` adapter directly (`pushOn`/`popFrom`/`completeJob`) instead of the broker's `Worker` class — but `recoverStalledJobs` was only ever called from that same `Worker` class, so a worker that died after claiming a job left it in the broker's `active` state forever, with no re-delivery and no error (observed in production: jobs orphaned across container restarts, their steps `pending` indefinitely).

  A coarse background sweep (default every 30s) now calls `adapter.recoverStalledJobs` for every queue this instance pops from — per-handler task queues on the worker side, and the results/heartbeats/control queues on the engine side (a dead engine orphans claimed result jobs the same way). New `QueueTransportOptions`: `stalledCheckIntervalMs` (default 30s; `0` disables), `stalledThresholdMs` (default 30min — the claim's `acquiredAt` is never renewed while a worker processes, so the threshold must exceed your longest legitimate step; re-delivery double-runs a merely-slow worker's step, which the durable idempotency contract makes safe but not free), `maxStalledCount` (default 3 — bounds a poison job). Adapters without `recoverStalledJobs` are detected and skipped.

- [#26](https://github.com/DavideCarvalho/adonis-durable/pull/26) [`fc1f9b7`](https://github.com/DavideCarvalho/adonis-durable/commit/fc1f9b7ff33ad0cc4abc4a611401de7545487ec6) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - `durable:runs` now surfaces liveness signals so a `suspended` run's listing stops looking identical whether it's mid-step or stranded. `suspended` is the run's normal resting state while a remote step is in flight — it's also the only symptom a lost dispatch (worker died after claiming the job) ever produces, and nothing auto-redrives it (see `redispatchPending`'s own doc).

  Each row now shows RECOVERY (`recovery_attempts`, blank unless > 0) and PENDING (the age + attempt count of the oldest `pending` REMOTE checkpoint, for `running`/`suspended` runs) alongside the existing columns; UPDATED now renders as a compact duration (`4h32m`) instead of `"4h ago"`.

  A new `--stale[=<duration>]` flag (default threshold 15m, e.g. `--stale=1h`) narrows the listing to runs whose pending remote step exceeds that age — the "these are probably stranded" view — and prints a hint pointing at the two recovery paths that actually exist: `engine.redispatchPending(runId)` and `node ace durable:retry <runId>`.

  The dashboard's `GET /runs` list payload also gains `recoveryAttempts` per run (free — already on the row); the oldest-pending-checkpoint age was deliberately left off that endpoint to avoid an N+1 `listCheckpoints` per row — `GET /runs/:id` already returns the full checkpoint timeline for that.

  New exports from `@adonis-agora/durable/*` command surface: `attachLiveness`, `filterStale`, `parseDurationMs`, `staleHint`, `DEFAULT_STALE_MS`, `RunLiveness`, `StalePendingStep`. `RunLister` now also requires `listCheckpoints` (both `WorkflowEngine` and every `StateStore` already implement it) and `renderRunsTable` now takes `RunLiveness[]` instead of `WorkflowRun[]`.

## 0.15.2

### Patch Changes

- [#21](https://github.com/DavideCarvalho/adonis-durable/pull/21) [`68386e7`](https://github.com/DavideCarvalho/adonis-durable/commit/68386e722742fe95f6d852e442dd62760a8eb8e9) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Make `bullmq` an optional peer dependency instead of a hard dependency.

  0.15 added `bullmq` as a hard `dependency`. Because `bullmq` pins an EXACT `ioredis`
  (e.g. `ioredis@5.11.1`), every app installing durable got a SECOND ioredis copy in its tree —
  including apps that only use `transports.queue()`/`db`/`eventEmitter` and never touch the bullmq
  transport. With two ioredis copies present, `@boringnode/queue`'s `redis()` adapter factory checks
  `connection instanceof Redis` against its own ioredis copy; the live connection `@adonisjs/redis`
  handed it was built by the OTHER copy, so the check is false, the factory falls through to
  `new Redis({ host: 'localhost', port: 6379 })`, and the app hangs at boot in an
  `ECONNREFUSED 127.0.0.1:6379` retry loop instead of reusing the configured Redis.

  `bullmq` is now an optional peer dependency, loaded lazily (via a non-literal specifier) only inside
  `createBullMQDeps`, the code path behind `transports.bullmq()`. Apps that do not select the bullmq
  transport no longer install bullmq, no longer gain the duplicate ioredis, and no longer hit the
  `instanceof` mismatch. Apps that DO use `transports.bullmq()` should add `bullmq` to their own
  dependencies (the optional peer makes this explicit).

## 0.15.1

### Patch Changes

- [#19](https://github.com/DavideCarvalho/adonis-durable/pull/19) [`cc45f89`](https://github.com/DavideCarvalho/adonis-durable/commit/cc45f8988171db16a93700839a8745dffdb0d577) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix `transports.bullmq()`/`createBullMQDeps()` silently minting a Redis client bound to ioredis's own default (`127.0.0.1:6379`) instead of the caller's Redis when `connection` is falsy or an empty object — it now throws a clear, actionable error at boot instead of a silent misconnect that only surfaces as an `ECONNREFUSED 6379` retry loop once the real Redis is unreachable on the default host/port.

## 0.15.0

### Minor Changes

- [#17](https://github.com/DavideCarvalho/adonis-durable/pull/17) [`f0a79a3`](https://github.com/DavideCarvalho/adonis-durable/commit/f0a79a3231099d176d3220edbe60f2bb2b0a803a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Add colocated `static schedule` on workflow classes. A `BaseWorkflow` subclass can now declare its recurring schedule(s) inline — `static schedule = { cron, timezone, paused, … }` (a single object or an array) — instead of only listing them in `config/durable.ts` → `schedules`. Colocated schedules are discovered by `app/workflows` auto-discovery and merged with the config schedules; the `durable:work` worker tick fires both identically. The default `key` is derived deterministically from the workflow name (`${name}:${i}` for an array), keeping the schedule's time-bucket run id stable. On a `key` collision, an explicit `config.schedules` entry wins. Also exports the `WorkflowScheduleConfig` type and the `workflowSchedules(cls)` reader.

## 0.14.0

### Minor Changes

- Convention dispatch is now **unconditional** — there is no `remoteByConvention` config/engine option anymore (it was added in 0.13.0 and is removed here). Nothing is registered by default; a run started for a workflow name this engine has no local registration for is routed to a live worker group of the same name, exactly as the aviary engine has always done. The queue name **is** the routing.

  If no live worker group matches the name, `start`/`resume` still throws `is not registered` (unchanged fail-fast). Runtime behaviour is identical to 0.13.0's default; only the now-pointless opt-out knob is gone. `registerRemote(...)` remains for pinning a specific group/version.

## 0.13.0

### Minor Changes

- Convention dispatch is now **on by default** — a run started for a workflow this engine has no local registration for is routed to a live worker group of the same name, with **no `registerRemote` boilerplate**. This matches the aviary engine (which has always routed by convention) and is what makes a Python/NestJS/thin-worker workflow reachable by name: just `engine.start('pipeline', input)` (or `ctx.child('pipeline', …)`) and a live `pipeline` worker group picks it up.

  Opt out with `remoteByConvention: false` in `config/durable.ts` to restore the fail-fast "workflow is not registered" throw for unknown names. `registerRemote(...)` still exists for pinning a specific group/version, but is no longer required.

## 0.12.0

### Minor Changes

- [#15](https://github.com/DavideCarvalho/adonis-durable/pull/15) [`ae3fbee`](https://github.com/DavideCarvalho/adonis-durable/commit/ae3fbee7e00a32ff9d2463d616aeea8a1a5ac566) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - O provider agora **provisiona o schema do store no boot** por padrão — o durable passa a gerenciar as próprias tabelas, como o resto do ecossistema (agent/authz/telescope), em vez de exigir uma migration.

  Novo `autoSchema?: boolean` no config (default `true`): quando ligado, `DurableProvider` chama `store.ensureSchema()` ao resolver o store (idempotente, `CREATE TABLE IF NOT EXISTS`; o store lucid resolve o db pelo alias `'lucid.db'`, disponível no boot). O store in-memory não tem schema, então é no-op.

  ```ts
  // dev/prod: sem migration, a lib cria as tabelas
  export default defineConfig({ store: 'lucid', stores: { lucid: stores.lucid({ connection: 'main' }) } })

  // opt-out: gerencie via migration com createDurableTables(db, connection)
  export default defineConfig({ autoSchema: false, store: 'lucid', stores: { lucid: stores.lucid(...) } })
  ```

  **Mudança de comportamento:** apps existentes que criavam as tabelas via migration passam a também provisioná-las no boot (idempotente — as tabelas já existentes são um no-op). Para manter o comportamento anterior (só migration, sem DDL no boot), setar `autoSchema: false`.

## 0.11.0

### Minor Changes

- Store-less cluster + cross-ecosystem interop: separate API from engine and run store-less "thin" pods that only talk to the control plane. New role-discriminated config (`standalone` / `control-plane` / `tenant`, `store?: never` on tenant → compile-time isolation), an aviary byte-compatible BullMQ transport (a Python aviary worker can share the same control plane, proven live both directions), the P4 RunGateway (Store/Proxy/Responder) request/reply protocol with layered tenant auth, a store-less WorkerRuntime running steps + workflow turns + parallel `gather` (subpath `@adonis-agora/durable/worker`, no Lucid), a worker-descriptor handshake with capability/protocol negotiation + capability-aware dispatch (park `blocked` instead of hanging), and a dashboard fleet-health panel. Adds `bullmq` as a dependency.

## 0.10.0

### Minor Changes

- Parity sync from nestjs-durable: retry now re-executes failed runs (was a no-op), self-heal event-waiting suspends orphaned by a lost wake (`reconcileMs`), recover a remote step whose dispatched job was lost (`redispatchPending` + `remoteRedispatchMs`), cascade retry + retry-adoption, and `ctx.all` failFast cancels surviving siblings + `webhook().wait({ timeoutMs })`.

## 0.9.1

### Patch Changes

- [#13](https://github.com/DavideCarvalho/adonis-durable/pull/13) [`b43fdc8`](https://github.com/DavideCarvalho/adonis-durable/commit/b43fdc8a5824bfc71920d8ccb55f0a765614bc0a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix the Lucid store & db transport breaking `durable: true` through the app's normal boot, and honor a dedicated connection

  Two boot-time bugs in the Lucid state store and db transport, both only reachable
  through the real provider boot path (no prior test exercised it):

  - **`stores.lucid()` / `transports.db()` resolved the Lucid `Database` from
    `@adonisjs/lucid/services/db`'s default export.** The provider builds these
    thunks while resolving the `WorkflowEngine` singleton during its OWN `boot()`,
    but `services/db` only assigns that default inside `app.booted()` — which runs
    AFTER every provider's `boot()`. So the store/transport captured `undefined`
    and threw `Cannot read properties of undefined (reading 'connection')` on the
    first run, meaning `durable: true` never actually worked through a normal app
    boot. Both now resolve the `Database` from the container (`'lucid.db'`, bound in
    the database provider's `register()`), which is available during boot and at
    runtime alike.

  - **`LucidStateStore.createRun` / `updateRun` and `ensureSchema` ignored the
    configured connection.** `createRun`/`updateRun` ran their transaction on
    `this.db` (the default connection) instead of `this.client()` (the configured
    one), and `ensureSchema` provisioned tables on the default connection too — so
    on a store pinned to a dedicated connection, writes and schema landed where the
    reads never looked (`durable_workflow_runs` missing on the default connection).
    All three now go through the store's own connection. `createDurableTables` /
    `dropDurableTables` take an optional `connectionName` (backward compatible).

## 0.9.0

### Minor Changes

- [#10](https://github.com/DavideCarvalho/adonis-durable/pull/10) [`6b60f1e`](https://github.com/DavideCarvalho/adonis-durable/commit/6b60f1e844891128edc02adca1edc109a831a26a) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix: `@adonis-agora/durable/testing` is now importable without `vitest` installed

  `vitest` has always been an _optional_ peer dependency — the intent is that any
  app can use the test harness (`createTestEngine`, asserts, fault injection,
  deterministic replay) with whatever test runner it likes (Japa, node:test,
  etc.), and only pay for `vitest` when it opts into the conformance suites.

  In practice that promise was broken: `/testing` is a single barrel, and two of
  its modules (`runAdmissionBackendContract`, `runStateStoreContract`) import
  `vitest` unconditionally to generate their `describe`/`it` suites. Because a
  barrel re-exports everything from every file it aggregates, importing
  `anything` from `/testing` — even just `createTestEngine` — pulled in both
  conformance generators and therefore required `vitest` to be resolvable, full
  stop. A real app on Japa hit exactly this: `Cannot find package 'vitest'`,
  forcing it to hand-roll the harness the library already ships.

  **Fix.** The two conformance generators move out of the `/testing` barrel into
  a new dedicated subpath, `@adonis-agora/durable/testing/conformance`. `/testing`
  itself no longer imports `vitest` anywhere in its module graph — verified by a
  regression test that statically walks the import graph rather than merely
  `import()`-ing it (which would pass vacuously inside this repo's own
  vitest-powered test suite regardless of the bug). `assertTransportConformance`
  stays in `/testing`: it's a plain async function with no `describe`/`it`, so it
  never needed `vitest` in the first place.

  **Breaking change** for anyone importing `runAdmissionBackendContract` or
  `runStateStoreContract` from `@adonis-agora/durable/testing` — switch that
  import to `@adonis-agora/durable/testing/conformance`. Every such consumer
  necessarily already has `vitest` installed (nothing from `/testing` was
  importable otherwise before this fix), so the only change needed is the
  import path.

### Patch Changes

- [#11](https://github.com/DavideCarvalho/adonis-durable/pull/11) [`bc0111c`](https://github.com/DavideCarvalho/adonis-durable/commit/bc0111c2dcb49ac397850d32a1e12c5a02c122a7) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix a remote step result being silently destroyed, stalling the run forever

  With `transport: 'queue'`, the results queue is point-to-point: every engine
  instance on the backend polls it, so a step result can be popped by an instance
  that cannot resume the run — a pod mid-rolling-deploy that does not have the
  workflow registered yet, or a stale process left over from an older build.

  That instance did half the job. It wrote the `completed` checkpoint (which needs
  no workflow registry), then `resume()` threw `workflow … is not registered`, and
  the poll loop swallowed the throw into `failJob` — removing the only copy of the
  result. The run was left `suspended` with no `wakeAt`, which no recovery path can
  reach: the timer poller skips it (no timer), the recovery sweep skips it (not
  `running`), and a redelivered result would have been dropped as a duplicate. The
  run was stuck forever, and nothing was logged. Observed in production as a
  workflow whose first remote step completes and whose second step never starts,
  where a manual `engine.resume(runId)` always finished the run.

  Two things were wrong, and both are fixed:

  - `QueueTransport`'s poll loop now REDELIVERS a job whose handler threw
    (`retryJob`, delayed one poll interval) instead of destroying it, so a result
    reaches an instance that can act on it. It also reports the error through a new
    `onError` option (default `console.error`, matching `DbTransport`) — the
    invisible failure is exactly what made this so hard to find.
  - `completeRemoteResult` no longer treats an already-settled checkpoint as proof
    that the resume happened too. Settling the checkpoint and resuming the run are
    two durable effects and only the first is idempotent by its own state, so a
    redelivered result now re-drives the resume. Resuming twice is safe — the run
    lease admits one executor and replay is positional; dropping the last copy of a
    result is not.

  `MockAdapter` gained the matching `retryJob` + delayed-job semantics it was
  missing, so the bundled fake still mirrors what a real broker does.

## 0.8.1

### Patch Changes

- [#8](https://github.com/DavideCarvalho/adonis-durable/pull/8) [`9e3d803`](https://github.com/DavideCarvalho/adonis-durable/commit/9e3d803258986ffe27f9136bce5200f0d6bbdf00) Thanks [@DavideCarvalho](https://github.com/DavideCarvalho)! - Fix DashboardProvider crashing every entrypoint on boot

  `DashboardProvider#boot()` resolved the router while the container was still
  booting, so `router` came back `undefined` and every entrypoint — `node ace`
  included — died before reaching user code. Any app that registered the
  provider could not boot at all.

  The router is now resolved inside `app.booted()`, once the container can
  actually hand it over.

  Shipped in [#7](https://github.com/DavideCarvalho/adonis-durable/issues/7) without a changeset, so the fix sat on master unreleased; this
  changeset carries it to npm.

## 0.8.0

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

## 0.6.1

### Patch Changes

- [`ef0a9da`](https://github.com/DavideCarvalho/adonis-durable/commit/ef0a9dab56eb492bb8daef4c06d56685ff42060d) - DbTransport now honors worker-pool namespaces. Previously the `db` transport
  ignored namespaces entirely: two engines on different namespaces sharing one
  transport table set would cross-claim each other's tasks/results/heartbeats/
  control and could stall runs (a result claimed by the wrong engine wrote a
  `completed` checkpoint before throwing `NamespaceMismatch`). Every transport
  row now carries a `namespace` column and every claim is scoped to it, matching
  the queue/event-emitter transports. `"default"` (and absent) is byte-compatible
  with the pre-namespace scheme; pre-existing transport tables are auto-upgraded
  (the `namespace` column is back-filled to `'default'`).

## 0.5.0

### Minor Changes

- [`9ae80aa`](https://github.com/DavideCarvalho/adonis-durable/commit/9ae80aa167fc27157b8e7c605bdb2805e6730dea) - feat: in-process EventEmitter transport; workflows codegen via Adonis assembler hook

  - New production **in-process** transport `transports.eventEmitter()` backed by a single Node `EventEmitter`: a single-process app runs real durable workflows with NO external infrastructure (no DB, no Redis, no broker). It decouples dispatch → worker → result over the event loop (mirroring a real broker), and funnels every step through `runStepHandler`, so the scoped context restore works identically. Distinct from the test-only `transports.memory()`. Selectable via `transport: 'event-emitter'` in `config/durable.ts`; the default is unchanged.
  - Workflows discovery now prefers a **build-time barrel** generated by an AdonisJS Assembler `init` hook (`@adonis-agora/durable/hooks/workflows`), exactly how core generates the controllers/events/listeners barrels via `IndexGenerator`. The dev server / test runner / bundler generates `.adonisjs/durable/workflows.ts` and the file watcher regenerates it on change; the provider imports it at boot instead of scanning `app/workflows` with `readdir`. Register it in `adonisrc.ts` under `hooks.init` (the `configure` command wires it for you). The runtime `readdir` scan is kept as a **fallback** so apps that don't register the hook keep working unchanged.

## 0.4.0

### Minor Changes

- [`d2591d0`](https://github.com/DavideCarvalho/adonis-durable/commit/d2591d0040bafb2301b41250e91a5d2961d9ad13) - Automatic cross-process context propagation + `app/workflows` auto-discovery and `make:workflow`.

  - The full Agora request context (userRef / tenant / traceId) now rides each remote task automatically and is restored on the worker before the step handler runs — `ctx.call(remoteStep, input)` sees the originating request's context with zero manual serialize/deserialize. Best-effort, no-op when `@adonis-agora/context` is not installed.
  - New class-based authoring convention mirroring `@adonisjs/queue`'s `app/jobs`: a `@Workflow` class per file under `app/workflows/` is auto-registered on the engine at boot (configurable via `workflowsPath`, opt-out with `false`), plus a `node ace make:workflow <name>` scaffold. `engine.register(name, version, fn)` remains the low-level escape hatch.

- [`6c31452`](https://github.com/DavideCarvalho/adonis-durable/commit/6c31452f14789fa98f20ea5f6164f421d76fc2df) - Scoped automatic cross-process context restore (was a no-op on db/queue workers); recursive workflow discovery; single-extension import.

  - Workers now restore the originating request's context by running each step handler INSIDE an active context store seeded from the task snapshot, via the new `Symbol.for('@agora/context:scope')` slot. The previous `@agora/context:set` path only populated an already-active store, so restore was inert on the db/queue workers (no active scope) — automatic propagation now actually works, and each task runs in its own scope (no cross-task bleed on a long-lived worker). Clean no-op when `@adonis-agora/context` is not installed.
  - The dispatch carrier is passed through opaquely (`context: () => accessor.get()`) instead of merging structured `userRef`/`tenantId`/`traceId` into it — the scope slot round-trips the whole snapshot, so the producer-owned carrier stays shape-opaque.
  - `app/workflows` discovery is now recursive, so nested `app/workflows/billing/charge_workflow.ts` is found (matching `make:workflow`'s nested-path scaffolding). Only the environment-appropriate module extension is imported, so a built app (`.js`) and a dev app (`.ts`) never double-register the same workflow.

## 0.3.0

### Minor Changes

- [`6b47d1a`](https://github.com/DavideCarvalho/adonis-durable/commit/6b47d1a7d0bc6f76e5b6ebe704c3ea8cfe025d53) - Require AdonisJS v7 (bump @adonisjs/\* peers; Lucid 22, Queue 0.6)

## 0.2.0

### Minor Changes

- [`2ecedd7`](https://github.com/DavideCarvalho/adonis-durable/commit/2ecedd7984641208ba59088535ed8c165b5992b5) - Redis control-plane driver for cross-pod cancellation + lifecycle-event fan-out (multi-replica).

  Adds `controlPlanes.redis({ connection: 'main', prefix? })` and the `RedisControlPlane` class — a Redis pub/sub `ControlPlane` that broadcasts workflow lifecycle events and cancellation across every engine replica. Without it, a `cancel` issued on one pod never reaches the pod running the run and a dashboard pod can't live-tail runs executing elsewhere. The channel (`${prefix}-control`) and payload match the NestJS BullMQ transport, so an AdonisJS fleet interoperates with a NestJS fleet on the same Redis. `controlPlane` config now accepts a `ControlPlaneFactory` as well as a ready instance; `@adonisjs/redis` stays an optional, lazily-imported peer. Omit `controlPlane` and the engine remains local-only (single instance).
