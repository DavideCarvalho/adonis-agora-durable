---
"@adonis-agora/durable": minor
---

Faster engine, with nothing to change in your app.

- **A dispatched step costs two commits instead of four**, and under load the writes of many runs share a commit. In our benches a busy engine finishes 2.8x more workflows per second on Postgres, 2.5x on MySQL and 1.3x on SQLite. Tables that miss a column added in a later release keep the separate writes.
- **Turns make fewer round trips to the database**, and the engine uses less CPU per workflow.
- **`ctx.sleep` and other timers wake within milliseconds** of their due time, instead of on the next poll. `timerWakeHorizonMs` sets how far ahead this applies (default 5 minutes, `0` turns it off).
- **`wakeups: 'push'` (Postgres, opt-in)** uses `LISTEN/NOTIFY` so a run started in another process is picked up in milliseconds. An idle worker then polls every 30 seconds.
- **`trackStepStart: { afterMs }`** writes the `running` marker only for local steps slower than `afterMs`.

Also fixed: reloading the config of a `node ace durable:work` process left its new transport without consumers, so the worker stopped taking work.

What you may notice: a dispatched step is sent right after its run is parked, and a run waiting on a step shows a `wakeAt` at most one lease away. See the upgrade notes in the troubleshooting page.
