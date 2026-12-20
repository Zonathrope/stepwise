import { createHash, randomUUID } from "node:crypto"
import { Effect, Option } from "effect"
import type { EventPayload, RunRecord, WaitingFor } from "./schema.js"
import type { CronEventData } from "./function.js"
import { cronTicksBetween, parseCron } from "./cron.js"
import { Storage } from "./storage.js"
import { Registry } from "./registry.js"
import { makeStepContext } from "./step-context.js"
import { eventMatchesTrigger, eventMatchesWait } from "./filter.js"
import { runConcurrencyFor } from "./concurrency.js"
import {
  HandlerVersionMismatchError,
  RunNotFoundError,
  RunOutputError,
  StepError,
  StepperPark,
  type StorageError,
  ValidationError,
  type ValidationIssue,
} from "./errors.js"
import { StepJournal } from "./journal.js"
import { finishRun, type RunLifecycleResult } from "./lifecycle.js"

/** How long to wait before replaying a run whose terminal write failed. */
const FINISH_RETRY_DELAY_MS = 5_000

/** What one `executeRun` pass did. */
export interface ExecuteRunResult {
  /** The run's status after this pass, as written by it (`running` if a race left it untouched). */
  readonly status: RunRecord["status"]
  /** Runs created by lifecycle events this pass emitted; the caller should wake workers for them. */
  readonly dispatched: ReadonlyArray<{ runId: string; functionName: string }>
}

const isStepperPark = (e: unknown): e is StepperPark =>
  e instanceof StepperPark ||
  (typeof e === "object" && e !== null && "_tag" in e && (e as { _tag: unknown })._tag === "StepperPark")

/** Human-readable error for the run record (a bare `String(error)` loses tagged errors' details). */
export const describeRunError = (error: unknown): string => {
  if (error instanceof StepError) {
    const cause = error.cause instanceof Error ? error.cause.message : String(error.cause)
    return `StepError: step "${error.stepName}" failed (attempt ${error.attempt}): ${cause}`
  }
  if (error instanceof Error) {
    const tag = (error as { _tag?: unknown })._tag
    const name = typeof tag === "string" ? tag : error.name
    return error.message ? `${name}: ${error.message}` : name
  }
  return String(error)
}

/** Why `output` can't be represented as JSON (a BigInt, a cycle), or null if it can. */
const serialisationError = (output: unknown): unknown => {
  try {
    JSON.stringify(output)
    return null
  } catch (cause) {
    return cause ?? new Error("not JSON-serialisable")
  }
}

/**
 * Every status write is conditional on the run still being in an expected status. A worker that
 * was suspended past the stale limit may resume after another one re-queued and finished its
 * run; it must not move that run out of its terminal (or parked) status.
 */
export const executeRun = (runId: string) =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const registry = yield* Registry

    const maybeRun = yield* storage.getRun(runId)
    const run = yield* Effect.fromNullable(Option.getOrNull(maybeRun)).pipe(
      Effect.mapError(() => new RunNotFoundError({ runId })),
    )

    const fn = yield* registry.get(run.functionName)
    const maybeEvent = yield* storage.getEvent(run.eventId)
    const event = yield* Effect.fromNullable(Option.getOrNull(maybeEvent)).pipe(
      Effect.mapError(() => new RunNotFoundError({ runId: run.eventId })),
    )

    const started = yield* storage.transitionRun(runId, ["pending", "retrying", "waiting", "running"], {
      status: "running",
    })
    if (!started) return { status: "running", dispatched: [] } satisfies ExecuteRunResult

    const policy = fn.onVersionMismatch ?? "fail"
    const runVersion = Option.getOrNull(run.handlerVersion)
    const fnVersion = fn.version ?? null
    // A declared-version mismatch under "fail" fails the run without running the handler,
    // through the same terminal-failure path as any other error (onFailure, invoker notify)
    let preFailure: HandlerVersionMismatchError | null = null
    if (runVersion !== fnVersion) {
      const mismatch = new HandlerVersionMismatchError({
        functionName: fn.name,
        runId,
        reason: "version",
        detail: `run was created by version ${JSON.stringify(runVersion)}, current handler is ${JSON.stringify(fnVersion)}`,
      })
      if (policy === "fail") preFailure = mismatch
      else yield* Effect.logWarning(mismatch.message)
    }

    const journal = new StepJournal(run.stepJournal, fn.name, runId, policy)
    const stepContext = makeStepContext(runId, storage, { registry, journal })

    type Outcome =
      | { _tag: "completed"; output: unknown }
      | { _tag: "parked"; park: StepperPark }
      | { _tag: "failed"; error: unknown }

    // Run the handler, distinguishing StepperPark (park signal) from real errors
    const outcome: Outcome = preFailure ? { _tag: "failed", error: preFailure } : yield* fn.handler(event, stepContext).pipe(
      // Returning early, before steps the run already recorded, is a divergence too
      Effect.zipLeft(journal.checkComplete()),
      Effect.map((output): Outcome => ({ _tag: "completed", output })),
      Effect.catchAll((error): Effect.Effect<Outcome> => {
        if (isStepperPark(error)) {
          return Effect.succeed({ _tag: "parked", park: error })
        }
        return Effect.succeed({ _tag: "failed", error })
      }),
    )

    // Persist newly recorded step keys along with whatever the outcome writes
    const journalPatch = journal.updated ? { stepJournal: journal.updated } : {}

    // If the terminal write fails it is rolled back and the run is still "running", owned by a
    // live worker nobody would take it from. Re-queue it: the replay finishes it again. Not for
    // an output that can't be stored, which would loop forever: the caller fails the run instead.
    const finish = (result: RunLifecycleResult) =>
      finishRun(run, ["running"], result, { waitingFor: Option.none(), ...journalPatch }).pipe(
        Effect.tapError((error) =>
          result.status === "completed" && error.unstorable
            ? Effect.void
            : Effect.ignore(
                storage.transitionRun(runId, ["running"], {
                  status: "retrying",
                  retryAfter: Option.some(new Date(Date.now() + FINISH_RETRY_DELAY_MS)),
                }),
              ),
        ),
      )

    const fail = (error: unknown) =>
      Effect.gen(function* () {
        // Postgres text can't hold NUL characters; an error message must never block the failure
        const message = describeRunError(error).replaceAll("\u0000", "")
        const { transitioned, dispatched } = yield* finish({ status: "failed", error: message })
        if (!transitioned) return { status: "running", dispatched: [] } satisfies ExecuteRunResult
        if (fn.onFailure) {
          yield* Effect.suspend(() => fn.onFailure!({ runId, functionName: fn.name, event, error })).pipe(
            Effect.catchAllCause((cause) =>
              Effect.logError(`onFailure handler for "${fn.name}" failed (run ${runId})`, cause),
            ),
          )
        }
        return { status: "failed", dispatched } satisfies ExecuteRunResult
      })

    if (outcome._tag === "failed") return yield* fail(outcome.error)

    if (outcome._tag === "completed") {
      const output = outcome.output ?? null
      const notJson = serialisationError(output)
      if (notJson !== null) return yield* fail(new RunOutputError({ functionName: fn.name, cause: notJson }))
      // Conditional: only the execution that moves the run out of "running" (not one that lost
      // a race, e.g. with crash recovery) calls the hook and emits the events, so each happens once.
      const finished = yield* finish({ status: "completed", output }).pipe(
        Effect.catchIf(
          (error: StorageError) => error.unstorable === true,
          (error) => Effect.succeed(new RunOutputError({ functionName: fn.name, cause: error.cause })),
        ),
      )
      if (finished instanceof RunOutputError) return yield* fail(finished)
      if (!finished.transitioned) return { status: "running", dispatched: [] } satisfies ExecuteRunResult
      if (fn.onSuccess) {
        yield* Effect.suspend(() => fn.onSuccess!({ runId, functionName: fn.name, event, output })).pipe(
          Effect.catchAllCause((cause) =>
            Effect.logError(`onSuccess handler for "${fn.name}" failed (run ${runId})`, cause),
          ),
        )
      }
      return { status: "completed", dispatched: finished.dispatched } satisfies ExecuteRunResult
    }

    const park = outcome.park
    const waitingFor = park.reason === "wait" ? park.waitingFor! : null
    // After a completed step the run goes straight back to pending for the next pickup
    const parkedStatus = waitingFor ? "waiting" : park.reason === "step-completed" ? "pending" : "retrying"
    const parked = yield* storage.transitionRun(runId, ["running"], {
      status: parkedStatus,
      retryAfter: Option.fromNullable(
        waitingFor ? waitingFor.timeoutAt : park.reason === "step-completed" ? null : park.retryAfter,
      ),
      waitingFor: Option.fromNullable(waitingFor),
      ...journalPatch,
    })
    if (!parked) return { status: "running", dispatched: [] } satisfies ExecuteRunResult
    // The awaited event may have landed before the run was parked (e.g. an invoked run
    // that finished first). Whoever writes second sees the other, so no wake-up is lost.
    if (waitingFor?.resultEventId !== undefined) {
      const ready = yield* storage.getEvent(waitingFor.resultEventId)
      if (Option.isSome(ready)) yield* storage.resumeWaitingRun(runId, waitingFor.stepName, ready.value)
    }
    return { status: parkedStatus, dispatched: [] } satisfies ExecuteRunResult
  })

/**
 * Resume every `waiting` run whose filter matches `event`. The event becomes the output of the
 * run's waitForEvent step. Returns the ids of the runs that were resumed.
 */
export const resumeWaitingRuns = (event: EventPayload) =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const waiting = yield* storage.listWaitingRuns(event.name)
    const resumed: string[] = []
    for (const run of waiting) {
      if (Option.isNone(run.waitingFor) || !eventMatchesWait(event, run.waitingFor.value)) continue
      const ok = yield* storage.resumeWaitingRun(run.id, run.waitingFor.value.stepName, event)
      if (ok) resumed.push(run.id)
    }
    return resumed
  })

const toIssues = (err: unknown): ValidationIssue[] => {
  const raw = (err as any)?.issues ?? (err as any)?.errors
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((i: any) => ({
      ...(Array.isArray(i?.path)
        ? { path: i.path.map((p: any) => (typeof p === "object" && p !== null && "key" in p ? p.key : p)) }
        : {}),
      message: String(i?.message ?? i),
    }))
  }
  return [{ message: err instanceof Error ? err.message : String(err) }]
}

/**
 * The pending runs `event` triggers: one per registered function listening for it whose `if`
 * filter matches. Fails if one of those functions' `schema` rejects the data. Stores nothing.
 */
export const planEventRuns = (event: EventPayload): Effect.Effect<RunRecord[], ValidationError, Registry> =>
  Effect.gen(function* () {
    const registry = yield* Registry
    const fns = registry.getByEvent(event.name).filter((fn) => eventMatchesTrigger(event, fn.if))

    // Validate before persisting anything: no event or runs on invalid data
    for (const fn of fns) {
      if (!fn.schema) continue
      try {
        fn.schema.parse(event.data)
      } catch (err) {
        const issues = toIssues(err)
        return yield* Effect.fail(
          new ValidationError({
            eventName: event.name,
            functionName: fn.name,
            message: `Event "${event.name}" failed validation for function "${fn.name}": ${issues.map((i) => i.message).join("; ")}`,
            issues,
          }),
        )
      }
    }

    return fns.map((fn) => ({
      id: randomUUID(),
      functionName: fn.name,
      eventId: event.id,
      status: "pending" as const,
      startedAt: new Date(),
      completedAt: Option.none<Date>(),
      error: Option.none<string>(),
      retryAfter: Option.none<Date>(),
      waitingFor: Option.none<WaitingFor>(),
      handlerVersion: Option.fromNullable(fn.version),
      stepJournal: [],
      concurrency: Option.fromNullable(runConcurrencyFor(fn.name, fn.concurrency, event)),
      output: Option.none<unknown>(),
    }))
  })

export const dispatchEvent = (event: EventPayload) =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const runs = yield* planEventRuns(event)

    // Event and all runs are persisted atomically
    const inserted = yield* storage.saveEventWithRuns(event, runs)

    // Duplicate event id: return the original runs and don't wake waiting runs a second time
    if (!inserted) {
      const existing = yield* storage.listRuns({ eventId: event.id })
      return existing.map((r) => ({ runId: r.id, functionName: r.functionName }))
    }

    // Wake any runs parked in step.waitForEvent that this event satisfies
    yield* resumeWaitingRuns(event)

    return runs.map((r) => ({ runId: r.id, functionName: r.functionName }))
  })

/** Deterministic id of the event representing one cron tick of one function. */
export const cronEventId = (functionName: string, tick: Date) => `cron:${functionName}:${tick.toISOString()}`

/** Format the first 16 bytes of a sha256 digest as a UUID, so derived ids look like generated ones. */
const deterministicUuid = (seed: string) => {
  const h = createHash("sha256").update(seed).digest("hex")
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`
}

/**
 * Create runs for every cron tick in `(from, to]` of every cron-triggered function.
 *
 * Safe to call concurrently from several workers over overlapping windows: each tick maps to a
 * deterministic event id and run id, so only the first writer persists it. Later writers see the
 * stored event (saveEventWithRuns returns false for an existing event id, or a racing insert
 * fails and the event is then found) and skip the tick.
 * Returns only the runs this call created.
 */
export const dispatchCronTicks = (from: Date, to: Date) =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const registry = yield* Registry
    const created: Array<{ runId: string; functionName: string; scheduledAt: Date }> = []

    for (const fn of registry.listCron()) {
      const cron = fn.cron!
      for (const tick of cronTicksBetween(parseCron(cron), from, to)) {
        const eventId = cronEventId(fn.name, tick)
        if (Option.isSome(yield* storage.getEvent(eventId))) continue

        const data: CronEventData = { cron, scheduledAt: tick.toISOString() }
        const event: EventPayload = { id: eventId, name: `cron/${fn.name}`, data, timestamp: tick }
        const run: RunRecord = {
          id: deterministicUuid(eventId),
          functionName: fn.name,
          eventId,
          status: "pending",
          startedAt: new Date(),
          completedAt: Option.none(),
          error: Option.none(),
          retryAfter: Option.none(),
          waitingFor: Option.none(),
          output: Option.none(),
          concurrency: Option.fromNullable(runConcurrencyFor(fn.name, fn.concurrency, event)),
          handlerVersion: Option.fromNullable(fn.version),
          stepJournal: [],
        }

        // false: the event already existed (another worker fired this tick), nothing was inserted
        const inserted = yield* storage.saveEventWithRuns(event, [run]).pipe(
          Effect.catchTag("StorageError", (err) =>
            // Another worker won the race for this tick: its event is now visible
            storage.getEvent(eventId).pipe(
              Effect.flatMap((existing) => (Option.isSome(existing) ? Effect.succeed(false) : Effect.fail(err))),
            ),
          ),
        )
        if (inserted) created.push({ runId: run.id, functionName: fn.name, scheduledAt: tick })
      }
    }
    return created
  })
