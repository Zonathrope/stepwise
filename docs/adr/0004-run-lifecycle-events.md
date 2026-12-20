# Run lifecycle notifications are ordinary events

When a Run reaches a terminal state, the runtime dispatches an internal Event: `stepwise/run.completed` with `{ runId, functionName, eventId, output }`, `stepwise/run.failed` with `{ runId, functionName, eventId, error }`, or `stepwise/run.cancelled` with `{ runId, functionName, eventId }`. `executeRun` sends the first two. The cancel routes send the third, with their conditional `→ cancelled` transition, which now also sets `completedAt`. Both go through `finishRun`. Notifications (Slack, webhooks, email) are then ordinary Functions triggered by those Events, so they get Steps, retries with backoff, concurrency limits, the dashboard and replay without any new machinery.

We chose this over a callback hook because a hook runs once, in-process, with no retries: a Slack outage loses the notification. `onFailure`, and the new `onSuccess`, stay as best-effort in-process hooks for cheap side effects such as logging and metrics, and their docs point to the lifecycle Events for anything that has to be delivered.

## Rules

- **Emitted once per terminal transition.** The transition is conditional on the Run's current status. Only the execution that wins the transition fires `onSuccess`/`onFailure` and the Event.
- **Deterministic id**: `lifecycle:<runId>:<status>:<completedAt ms>`, built the same way as `invoke-result:<childRunId>`, the Event that reports a child's result to the Run that invoked it. Dispatching the same transition twice is a no-op because of Event idempotency. A Run that fails, is retried and fails again gets a second Event, because its `completedAt` is different.
- **No loops.** A Run whose Event is a `stepwise/*` Event emits nothing. The same applies to a Run started by `step.invoke` anywhere in a chain rooted in one: `hasLifecycleOrigin` follows `invoke:<parentRunId>:…` event ids up to the root. Without the invoke walk, a notifier that invokes a child would be re-triggered by that child's completion forever.
- **Reserved prefix.** `POST /api/events` rejects names starting with `stepwise/`, so callers can't forge "run failed" notifications. It also rejects the other runtime-emitted prefixes, `invoke/` and `cron/`: before this, a caller could post an `invoke/result` that resumed a waiting parent with an arbitrary child output.
- **Replay is limited to `stepwise/*` and user Events.** `POST /api/events/:id/replay` still accepts `stepwise/*`, because it is how you re-send a notification, and the loop rule keys on the Event name, so a replayed Event is still covered. It returns `400` for `invoke/*` and `cron/*`: those Events are bookkeeping for one specific child Run or tick, and replaying them at best does nothing.
- **Only when someone listens.** If no registered Function listens for the Event, or every listener's `if` filter excludes it, nothing is stored. Otherwise every Run would double the events table for nothing.
- **Atomic with the transition.** `Storage.completeRun` writes the terminal transition, the lifecycle Event with the Runs it triggers, the `invoke/result` Event, and the resumption of the Runs waiting for either, in one transaction (synchronously in the in-memory store). A Run is never terminal with its Events missing. The transaction locks the invoking Run even if it isn't waiting yet: a parent that is parking at that moment blocks until the commit and then finds the stored result, so the wake-up can't fall between the two.
- **Never fails the Run.** A listener's `schema` rejecting the data is logged and drops the Event; the Run still finishes. A storage error rolls the whole write back, so the Run isn't terminal yet: `executeRun` re-queues it (`retrying`, 5s) and the replay finishes it. Handler code outside Steps runs again in that case, as after a crash. An output that can never be stored (a BigInt, a cycle, a NUL character in Postgres) would repeat that forever, so it fails the Run with `RunOutputError` instead.
- **Waking workers.** `executeRun` returns `{ status, dispatched }`. The worker sends `NOTIFY stepper_runs` when `dispatched` is non-empty, so a notifier registered only on another worker starts immediately instead of on the next 5s poll.

## Built-in webhook notifier

`webhookNotifier` (`@integration-stepper/core/notifiers`) returns ordinary Functions, one per selected status, that POST the Event from a retried Step. It adds no runtime machinery, so it doesn't reopen the rejected `notify` option below. It does network I/O, which core otherwise avoids, so it is a separate subpath export that the main entry doesn't load, like `./testing`. We didn't put it in the server package because code that only defines Functions would then depend on Hono and Postgres. It needs only `node:crypto` and the global `fetch`.

Requests carry the Event id, and an HMAC-SHA256 of the exact body when a secret is set. Step errors are stored and shown in the dashboard, so they hold only a status code, a timeout or a network error code, never `fetch`'s own message, which can include the URL. A filtered-out Event still creates a Run that completes without a Step.

## Consequences

- The transition and its Events used to be separate writes, so a worker crash between them lost the Event, or left an invoking Run waiting forever. `Storage.completeRun` closes that gap, but it doesn't repair Runs that lost an Event before it existed. A sweep that emits for terminal Runs with no lifecycle or `invoke-result` Event could do that; the ids of both are deterministic, so it would be safe to repeat.
- `NOTIFY stepper_runs` and `onSuccess`/`onFailure` still happen after the commit. A crash there delays the notifier Runs until the next poll, and loses the hook call.
- `completeRun` locks the finished Run and then its parent, while a worker's heartbeat and reaper update many Runs in no fixed order. Postgres may have to break a deadlock between them; `completeRun` is retried when it is the victim.
- Listeners are resolved from the emitting worker's registry, the same limitation as `dispatchEvent` from the HTTP server. Workers with different registries only create notifier Runs for the notifiers they know about.

## Considered options

- **A `notify: [...]` option on `defineFunction` with built-in Slack/webhook transports**: more convenient, but it puts transport code and credentials in core, and it would still need durable retries, which is exactly what Functions already provide.
- **Save the Event without creating Runs, like `invoke/result`**: no listener would ever run.
- **Emit for every Run, including lifecycle-triggered ones, and let users filter**: one forgotten filter is an infinite loop.
