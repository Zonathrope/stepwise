# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Install all dependencies
pnpm install

# Build all packages (respects dependency order via Turborepo)
pnpm build

# Run all packages in dev/watch mode
pnpm dev

# Type-check all packages
pnpm typecheck

# Run a single package's command
pnpm --filter @integration-stepper/core build
pnpm --filter @integration-stepper/server dev
pnpm --filter @integration-stepper/dashboard dev
```

### Database (server package)

```bash
# Run migrations manually
psql $DATABASE_URL -f packages/server/src/db/migrations/0000_initial.sql

# Generate new migrations after schema changes
cd packages/server && pnpm drizzle-kit generate

# Push schema directly to DB (dev only)
cd packages/server && pnpm drizzle-kit push
```

### Running the stack locally

```bash
# 1. Start the agent server (requires DATABASE_URL env var)
DATABASE_URL=postgres://... pnpm --filter @integration-stepper/server dev

# 2. Start the dashboard
NEXT_PUBLIC_SERVER_URL=http://localhost:4000 pnpm --filter @integration-stepper/dashboard dev
```

## Architecture

This is a **pnpm monorepo** managed by **Turborepo** with four packages:

```
packages/
  core/       # Effect-ts runtime (no HTTP, no DB) — the domain model
  server/     # Hono HTTP agent server + Drizzle/Postgres storage
  client/     # Thin HTTP SDK used by downstream apps to send events
  dashboard/  # Next.js 15 App Router dashboard
```

### packages/core

The domain model and execution engine. No I/O happens here — storage is injected via Effect `Layer`. The one exception is the opt-in `./notifiers` subpath, which must not be re-exported from `index.ts`.

Key files:
- `schema.ts` — `RunRecord` (with `functionName`, `retryAfter`), `StepRecord`, `EventPayload`, `RunStatus` (includes `"retrying"`), `StepStatus`
- `errors.ts` — `StepError`, `StorageError`, `FunctionNotFoundError`, `StepperPark` (sentinel)
- `storage.ts` — `Storage` service interface + `InMemoryStorageLive`; `listRuns` accepts `eligibleForPickup` flag
- `function.ts` — `defineFunction()` factory; `StepperFunction<TData, TError, R>` type (triggered by exactly one of `event` or `cron`; optional `if` event filter, `onFailure` / `onSuccess`); `provideFunctionLayer(fn, layer)` bakes `R` into handler + hooks
- `filter.ts` — serialisable dotted-path filters shared by `waitForEvent`'s `match` (`eventMatchesWait`) and a function's `if` (`eventMatchesTrigger`)
- `cron.ts` — 5-field UTC cron parser (`parseCron`, `nextCronTick`, `cronTicksBetween`)
- `registry.ts` — `Registry` maps event names → matching functions; `listCron()` returns cron-triggered functions
- `step-context.ts` — `StepContext`; `step.run(name, fn, opts?)` and `step.sleep(name, duration)`; `step.waitForEvent(name, {event, match?, timeout?, onTimeout?})`; `step.parallel({ name: fn, ... }, opts?)`; `step.invoke(name, { function, data, timeout? })`
- `lifecycle.ts` — run lifecycle events (`stepwise/run.completed` / `.failed` / `.cancelled`), `finishRun` (terminal transition + its events, used by the executor and the cancel routes), `hasLifecycleOrigin`, reserved `stepwise/` prefix
- `executor.ts` — `dispatchEvent()` creates pending runs and returns `Array<{runId, functionName}>`; `executeRun()` drives a single run and returns `{ status, dispatched }`; `dispatchCronTicks(from, to)` creates runs for cron ticks in `(from, to]`
- `testing.ts` (subpath `@integration-stepper/core/testing`) — `createTestRunner(fn, layer)` for unit tests
- `notifiers.ts` (subpath `@integration-stepper/core/notifiers`) — `webhookNotifier({ name, url, on, functions?, secret?, retry?, timeout? })` returns one ordinary function per status (`<name>:<status>`) that POSTs the lifecycle event in a retried step, optionally HMAC-signed. Step outputs and errors must never contain the URL or secret

**Memoised replay model**: on each pickup, the handler re-executes from the top. Completed steps return their stored output immediately. When a new step completes for the first time, `step.run` throws `StepperPark` to abort the handler — the run goes back to `"pending"` for the next pickup to continue from where it left off. **Handlers must be deterministic** (same step sequence on every execution).

**`StepperPark`** is a sentinel error (`_tag: "StepperPark"`) caught by `executeRun`. It is not a real failure — it signals either "step just completed, park the run" or "sleep, set retryAfter". `executeRun.catchAll` distinguishes it from real errors by tag. Because it travels in the error channel, handlers must not wrap steps in `Effect.either` / `Effect.catchAll` (that swallows the park and the handler runs on as if the step had finished); handle step failures with `Effect.catchTag("StepError", ...)`.

**`step.waitForEvent`**: parks the run as `"waiting"` with a persisted `waitingFor` filter (`match` = dotted `event.data` paths -> required values; serialisable, not a predicate). `dispatchEvent` resumes matching waiting runs via `storage.resumeWaitingRun` (atomic; the event becomes the step output). `timeout` is stored in `retryAfter`; a waiting run is pickup-eligible only once it elapses, then the step resolves `null` (or fails with `StepError` if `onTimeout: "throw"`). Migration `0002_wait_for_event.sql`. Tests: `pnpm --filter @integration-stepper/core test`.

**Run output / onFailure**: the handler's success value is stored as `RunRecord.output` when the run completes (null if it returns nothing; should be JSON-serialisable). On a terminal failure `executeRun` moves the run `running → failed` with `finishRun`, and only if that transition wins (not cancelled meanwhile) calls `fn.onFailure({ runId, functionName, event, error })`; errors from `onFailure` are logged and swallowed. The completed branch is conditional the same way (`running → completed`) and then calls `fn.onSuccess({ runId, functionName, event, output })` (best-effort, not retried). Migration `0003_run_output.sql`.

**Run lifecycle events** (`lifecycle.ts`, ADR 0004): together with the terminal transition, `executeRun` stores `stepwise/run.completed` `{ runId, functionName, eventId, output }` or `stepwise/run.failed` `{ runId, functionName, eventId, error }` as an ordinary event (the cancel routes dispatch `stepwise/run.cancelled` `{ runId, functionName, eventId }` and now set `completedAt` on cancel) (id `lifecycle:<runId>:<status>:<completedAt ms>`, idempotent), so notifications are normal functions with retries. Skipped if no registered function listens (or their `if` filters exclude it), and for runs whose event is `stepwise/*` or whose `step.invoke` chain is rooted in one (no loops). A listener's schema rejection is logged and drops the event, never fails the run. `finishRun` plans the events and `Storage.completeRun` writes transition + events + their runs + resumption of matching waiting runs in one transaction; if that write fails it is rolled back and `executeRun` re-queues the run (`retrying`, 5s), except that an output that can never be stored (not JSON, or `StorageError.unstorable`) fails the run with `RunOutputError`. All of `executeRun`'s status writes are conditional (`transitionRun`), so a suspended worker that resumes late can't reopen a run another worker finished. `executeRun` returns the created runs in `dispatched`; the worker NOTIFYs `stepper_runs` for them. `POST /api/events` rejects `stepwise/*`, `invoke/*` and `cron/*` names (400), so lifecycle events and `invoke/result` can't be forged.

**Trigger filters**: `defineFunction({ event, if: { "data.functionName": "charge" }, handler })`: `dispatchEvent` creates no run (and runs no `schema`) for a function whose filter doesn't match; the event is still stored. Same equality semantics as `waitForEvent`'s `match`, but paths are rooted at the event (`data.…`, like a concurrency `key`), not at `event.data`; other roots are rejected by `defineFunction`, as is `if` with `cron`. `step.invoke` ignores it.

**Cron triggers**: `defineFunction({ name, cron: "0 * * * *", handler })` (UTC). Every worker calls `dispatchCronTicks` every 5s (and over the last 60s on startup). Each tick gets a deterministic event id (`cron:<fn>:<ISO tick>`) and run id, so concurrent workers can't double-fire: `saveEventWithRuns` inserts nothing for an event id that already exists (event idempotency), and a racing insert that still fails is re-checked and skipped. Cron runs receive `event.data = { cron, scheduledAt }`. Ticks missed while no worker is running (beyond the 60s lookback) are not backfilled.

**`step.parallel`**: runs a group of `step.run`-style bodies concurrently (keys assigned in declaration order before anything runs). Each is memoised/retried independently; the run parks once after the group (or once with the latest retry time), not once per step.

**`step.invoke`**: starts a child run of another registered function (event id `invoke:<parentRunId>:<stepKey>`, name `invoke/<fn>`; idempotent if the step re-executes; `schema` is validated first), then parks the parent via the waitForEvent machinery on an `invoke/result` event matching `{ childRunId }`. When the child reaches a terminal state, `finishRun` (executor on completed/failed, the cancel routes on cancelled) stores `invoke-result:<childRunId>` and resumes the parent in the same transaction as the transition; the parent row is locked so a parent that is parking concurrently isn't missed. `WaitingFor.resultEventId` lets `executeRun` resume immediately if that event already exists when the parent parks (child finished first). Resolves with the child's `output`; a failed/cancelled/timed-out child fails the step with `StepError`.

**Concurrency**: `defineFunction({ concurrency: 2 })` caps executing runs of the function across all workers; `concurrency: { limit: 1, key: "data.userId" }` applies the cap per value of an event field (`core/src/concurrency.ts`). `dispatchEvent` stamps each run with `concurrency: { key, limit }` (columns `concurrency_key`/`concurrency_limit`, migration `0005_concurrency_keys.sql`). Worker pickup: candidate query skips keys already at their limit (no starvation behind a busy key), takes `pg_advisory_xact_lock` per key in sorted order, recounts `running` runs per key, then `selectClaimable` picks. Only `running` runs occupy a slot; sleeping/waiting/retrying runs do not.

**Version guard** (`journal.ts`): `RunRecord.stepJournal` lists step keys in first-request order. `makeStepContext(runId, storage, { registry, journal })` checks every step request against it (`run`/`sleep`/`waitForEvent` right after the read-only `getStep`; `invoke` before creating the child; `parallel` checks the group's keys in declaration order before running them concurrently); a different key at a recorded position, or the handler returning before the recorded length (`checkComplete`), fails with `HandlerVersionMismatchError` (or logs and adopts the new shape under `onVersionMismatch: "warn"`). `executeRun` also compares the run's `handlerVersion` (set at dispatch from `fn.version`) to the current `fn.version` before running the handler. New journal entries are persisted with the outcome's `updateRun`. Migration `0006_handler_version_guard.sql`. Run errors are formatted by `describeRunError` (step name, attempt and cause, not just the error tag).

**Step retry**: `step.run(name, fn, { maxAttempts: 3 })` — on fn() failure, the step is marked `"failed"` (or left `"running"` if attempts remain), and either `StepperPark` re-queues the run or `StepError` terminally fails it.

### packages/server

Hono app wired to Postgres via Drizzle, plus the async worker.

- `db/schema.ts` — Drizzle table definitions; `runs` has `retry_after` column and `"retrying"` status
- `db/postgres-storage.ts` — `Storage` implementation; `listRuns` with `eligibleForPickup` uses `FOR UPDATE SKIP LOCKED`-friendly filter
- `db/migrations/0000_initial.sql` — apply once with `psql $DATABASE_URL -f ...`
- `app.ts` — `createApp<R>(opts)` returns `{ app, shutdown }`; auth middleware reads `STEPPER_DASHBOARD_TOKEN`; starts `Worker` internally unless `worker: false`
- `worker.ts` — `Worker` class: LISTEN/NOTIFY on `"stepper_runs"` + 5s poll fallback; only claims runs of functions in its registry; enforces function concurrency limits across workers at pickup (see **Concurrency** below); worker leases: a claim sets `claimed_by` (worker id) and `heartbeat_at`, the worker refreshes `heartbeat_at` on its running runs every `heartbeatIntervalMs` (10s), and every worker (at startup and on the same cadence) re-queues `running` runs whose heartbeat is older than `staleAfterMs` (60s) or missing. `shutdown()` waits for an in-flight pickup and for every run it claimed. Migration `0007_worker_heartbeats.sql`. Integration tests `worker-heartbeat.test.ts` (rolling restart + killed worker process) and `lifecycle.test.ts` (HTTP → worker → lifecycle notifier → `client.waitForRun`) run only with `DATABASE_URL` (CI sets it against a Postgres service; `turbo.json` lists it in the `test` task's `env`, otherwise turbo's strict mode strips it and they are skipped). Server test files run one at a time (`--test-concurrency=1`) because they share that database and a worker's stale-run sweep covers every function's runs
- `worker-factory.ts` — `createWorker(config)` for running the worker in a separate process
- `sse.ts` — `SseBroadcaster` fan-out
- `bin.ts` — standalone entry; wires SIGTERM/SIGINT to `shutdown()`

HTTP API:
- `POST /api/events` — idempotent (duplicate `id` returns `200`); returns `{ id, runs: [{runId, functionName}] }`; fires `NOTIFY stepper_runs`; `400` for runtime-reserved names (`stepwise/*`, `invoke/*`, `cron/*`)
- `GET /api/runs` — filterable by `functionName`, `status`, `limit`, `offset`
- `GET /api/runs/:id` — run detail with step list; includes `retryAfter` and `output`
- `GET /api/runs/:id/lifecycle-events` — the run's `stepwise/run.*` events newest first, each with the notifier `runs` it created; `[]` if none, `404` for an unknown run
- `POST /api/runs/:id/cancel` — cancels `pending`/`retrying`/`waiting` runs; `409` if already running/completed/failed
- `POST /api/runs/bulk-cancel` / `bulk-retry` — `{ filter: { status?, functionName? } }`; bulk-cancel accepts `pending`/`retrying`/`waiting`
- `GET /api/events` — list events newest first (`name`, `limit`, `offset`; `internal=false` leaves out `stepwise/*`, `invoke/*` and `cron/*`), each with `runCount`
- `GET /api/events/:id` — event detail with its runs
- `POST /api/events/:id/replay` — re-dispatch the event's name + data under a new id; returns `{ id, replayOf, runs }`; `400` for `invoke/*` and `cron/*` events (`stepwise/*` can be replayed, to re-send a notification)
- `GET /api/integrations` — lists registered functions (`event` or `cron`, the other is null)
- `GET /api/stream` — SSE for live updates: `event.dispatched`, and `run.updated` relayed from Postgres `NOTIFY stepper_run_updates` (sent by workers on claim/finish and by cancel/retry; see `run-updates.ts`)
- `GET /health`

All `/api/*` routes require `Authorization: Bearer <token>` when `STEPPER_DASHBOARD_TOKEN` env var is set.

### packages/client

`createClient<const Fns>(functions, { serverUrl })` — typed factory; infers valid event names and `data` shapes from the functions array at compile time via `InferEventMap<Fns>`. Zero runtime deps — types only depend on `@integration-stepper/core` as a devDependency. `client.getRun(id)` fetches `GET /api/runs/:id`; `client.waitForRun(id, { timeoutMs, pollIntervalMs, signal })` listens on `GET /api/stream` (fetch-based SSE reader in `sse.ts`, so it works in Node and sends the bearer token) for `run.updated` with that id (or `null`, bulk), re-fetches the run, and resolves `{ status, output, error }` once it is completed/failed/cancelled; polls as a fallback; rejects with `WaitForRunTimeoutError` / `RunNotFoundError`. `client.sendAndWait(name, data, sameOpts)` sends an event and resolves `Record<functionName, RunResult>` for all its runs (`{}` if none), over one stream and one poll timer (`waitForRuns`, shared with `waitForRun`); rejects with `SendAndWaitTimeoutError` (`eventId`, `pending`, finished `results`). `client.subscribe(onMessage, { onOpen, onClose })` exposes the stream and returns an unsubscribe function; it does not reconnect. Tests: `pnpm --filter @integration-stepper/client test`.

### packages/dashboard

Next.js 15 App Router, all pages are React Server Components (fetch from server at request time, `cache: "no-store"`).

Routes:
- `/` — overview: status counts + recent runs + integrations list
- `/runs` — filterable run list (status filter via query params)
- `/runs/[id]` — run detail with step timeline, duration, output/error per step, what a waiting run is waiting for, and its lifecycle events with the notifier runs they created
- `/events`, `/events/[id]` — events browser (`?internal=hide` hides runtime-emitted events); event detail with its runs and a "Replay event" action (not for `invoke/*` and `cron/*`)
- `/api/stream` (route handler) — same-origin proxy for the server SSE stream that adds the bearer token; `LiveRefresh` uses it to `router.refresh()` the runs, run detail and events pages
- `/integrations` — list of registered integrations

`src/lib/api.ts` — typed fetch wrappers for all server endpoints.  
`src/lib/use-sse.ts` — `useSse(onMessage)` hook for client components that want live updates.

### Effect-ts patterns used

- All service dependencies (`Storage`, `Registry`) are resolved via `Effect.provide(Layer)` at the HTTP handler boundary in `packages/server`.
- The core executor is pure Effect code; it never calls `Effect.runPromise` — that happens in route handlers.
- Storage errors surface as typed `StorageError` values, not thrown exceptions.
- `Option.none()` / `Option.some()` are used for nullable DB columns (`completedAt`, `error`, `output`).
