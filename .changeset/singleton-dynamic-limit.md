---
"@adonis-agora/durable": minor
---

`singleton.limit` accepts a function, `(key, input) => number | Promise<number>`, resolved on every admission attempt (each gated run's retry, each start's `maxQueueDepth` check, each release's wake). A singleton queue can then follow something that changes, like the free slots of a pool of machines or a tenant's plan, with no restart. The function must answer a non-negative integer. Stores are unchanged: `tryAdmitSingleton` receives the resolved number. `resolveSingletonLimit` is exported.
