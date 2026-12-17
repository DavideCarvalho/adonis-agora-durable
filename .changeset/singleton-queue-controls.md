---
"@adonis-agora/durable": minor
---

Singleton queue controls and visibility:

- `singleton.limit` may be `0` (static or answered by a dynamic limit): no new run is admitted until it grows, and holders keep their slots. A pool scaled down to zero machines can now say so. `singletonAdmissionTags` accepts `0`.
- `singleton.maxQueueDepth` accepts a function, `(key, input) => number | Promise<number>`, resolved on each start (`resolveSingletonQueueDepth` is exported).
- `engine.singletonQueue(workflow, key)` reports a key's holders, waiters, the oldest waiter with how long it has waited, and the limit.
- New engine event `singleton.admitted` (key in `name`, wait in `queueMs`) when a waiting run takes a slot, counted by `collectMetrics` (`durable_singleton_admitted_total`, `durable_singleton_wait_ms_sum`) and `attachDurableMetrics` (`singletonWaitMs`), and tagged `singleton:<key>` by the Telescope watcher.
