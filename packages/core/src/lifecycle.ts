import { Effect, Option } from "effect"
import type { EventPayload, RunRecord, RunStatus } from "./schema.js"
import { Storage, type CompleteRunResult, type TerminalEvent } from "./storage.js"
import { Registry } from "./registry.js"
import { planEventRuns } from "./executor.js"
import type { StorageError } from "./errors.js"
import { INVOKE_RESULT_EVENT, invokeResultEventId, invokingRunId, type InvokeResultData } from "./step-context.js"

/**
 * Run lifecycle events: when a run reaches a terminal state `finishRun` stores one of
 * these as an ordinary event, so notifications (Slack, webhooks, email, ...) are just
 * functions triggered by them, with normal steps and retries. See docs/adr/0004.
 */
export const RUN_COMPLETED_EVENT = "stepwise/run.completed"
export const RUN_FAILED_EVENT = "stepwise/run.failed"
export const RUN_CANCELLED_EVENT = "stepwise/run.cancelled"

/** Lifecycle event names start with this prefix. */
export const RESERVED_EVENT_PREFIX = "stepwise/"

/** True for lifecycle events (`stepwise/*`), the ones that must not re-emit lifecycle events. */
export const isReservedEventName = (name: string) => name.startsWith(RESERVED_EVENT_PREFIX)

/**
 * Prefixes of every event name the runtime emits itself: lifecycle events, `invoke/<fn>` and
 * `invoke/result` (step.invoke), `cron/<fn>` (cron ticks). `POST /api/events` rejects them: a
 * forged `invoke/result` would resume a waiting parent with an arbitrary "child output".
 */
export const INTERNAL_EVENT_PREFIXES = [RESERVED_EVENT_PREFIX, "invoke/", "cron/"] as const

export const isInternalEventName = (name: string) => INTERNAL_EVENT_PREFIXES.some((p) => name.startsWith(p))

/** `event.data` of `stepwise/run.completed`. */
export interface RunCompletedEventData {
  readonly runId: string
  readonly functionName: string
  /** Id of the event that triggered the finished run. */
  readonly eventId: string
  readonly output: unknown
}

/** `event.data` of `stepwise/run.failed`. */
export interface RunFailedEventData {
  readonly runId: string
  readonly functionName: string
  /** Id of the event that triggered the finished run. */
  readonly eventId: string
  /** The run's error, as stored on the run record. */
  readonly error: string
}

/** `event.data` of `stepwise/run.cancelled`. */
export interface RunCancelledEventData {
  readonly runId: string
  readonly functionName: string
  /** Id of the event that triggered the cancelled run. */
  readonly eventId: string
}

export type RunLifecycleResult =
  | { readonly status: "completed"; readonly output: unknown }
  | { readonly status: "failed"; readonly error: string }
  | { readonly status: "cancelled" }

const EVENT_FOR_STATUS = {
  completed: RUN_COMPLETED_EVENT,
  failed: RUN_FAILED_EVENT,
  cancelled: RUN_CANCELLED_EVENT,
} as const satisfies Record<RunLifecycleResult["status"], string>

/**
 * Deterministic id of the lifecycle event for one terminal transition of a run. A run can
 * fail, be retried and fail again, so the transition's `completedAt` is part of the id:
 * repeating the emission for the same transition is a no-op, a later transition is new.
 */
export const lifecycleEventId = (runId: string, status: RunLifecycleResult["status"], completedAt: Date) =>
  `lifecycle:${runId}:${status}:${completedAt.getTime()}`

const MAX_INVOKE_DEPTH = 32

/**
 * True if `event` is a lifecycle event, or started a run inside an invoke chain rooted in one
 * (a lifecycle handler that `step.invoke`s a child). Runs with such an origin don't emit
 * lifecycle events, so lifecycle handlers can never trigger themselves.
 */
export const hasLifecycleOrigin = (event: EventPayload) =>
  Effect.gen(function* () {
    const storage = yield* Storage
    let current: EventPayload = event
    for (let depth = 0; depth < MAX_INVOKE_DEPTH; depth++) {
      if (isReservedEventName(current.name)) return true
      const parentRunId = invokingRunId(current.id)
      if (parentRunId === null) return false
      const parent = yield* storage.getRun(parentRunId)
      if (Option.isNone(parent)) return false
      const parentEvent = yield* storage.getEvent(parent.value.eventId)
      if (Option.isNone(parentEvent)) return false
      current = parentEvent.value
    }
    // Pathologically deep chain: err on the side of not emitting
    return true
  })

type FinishedRun = Pick<RunRecord, "id" | "functionName" | "eventId">

/**
 * The lifecycle event for a run reaching a terminal state, with the runs it triggers. Null if no
 * registered function would run for it (none listens, or every `if` filter excludes it), or if
 * the run itself has a lifecycle origin. A listener's schema rejecting the data is logged and
 * drops the event; only a storage error fails.
 */
const planLifecycleEvent = (
  run: FinishedRun,
  result: RunLifecycleResult,
  completedAt: Date,
): Effect.Effect<TerminalEvent | null, StorageError, Storage | Registry> =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const registry = yield* Registry
    const name = EVENT_FOR_STATUS[result.status]
    if (registry.getByEvent(name).length === 0) return null

    const base = { runId: run.id, functionName: run.functionName, eventId: run.eventId }
    const data: RunCompletedEventData | RunFailedEventData | RunCancelledEventData =
      result.status === "completed"
        ? { ...base, output: result.output ?? null }
        : result.status === "failed"
          ? { ...base, error: result.error }
          : base
    const event: EventPayload = {
      id: lifecycleEventId(run.id, result.status, completedAt),
      name,
      data,
      timestamp: completedAt,
    }

    // Origin first: a listener's schema must not be consulted (and logged) for excluded runs
    const trigger = yield* storage.getEvent(run.eventId)
    if (Option.isNone(trigger) || (yield* hasLifecycleOrigin(trigger.value))) return null

    const runs = yield* planEventRuns(event).pipe(
      Effect.catchAllCause((cause) =>
        Effect.logError(`Failed to emit lifecycle event for run ${run.id}`, cause).pipe(Effect.as([] as RunRecord[])),
      ),
    )
    return runs.length > 0 ? { event, runs } : null
  })

/** The `invoke/result` event reporting a run's result to the run that invoked it, if any did. */
const planInvokeResult = (run: FinishedRun, result: RunLifecycleResult, completedAt: Date): TerminalEvent | null => {
  const parentRunId = invokingRunId(run.eventId)
  if (parentRunId === null) return null
  const data: InvokeResultData = {
    childRunId: run.id,
    functionName: run.functionName,
    status: result.status,
    output: result.status === "completed" ? (result.output ?? null) : null,
    error: result.status === "failed" ? result.error : result.status === "cancelled" ? "cancelled" : null,
  }
  return {
    event: { id: invokeResultEventId(run.id), name: INVOKE_RESULT_EVENT, data, timestamp: completedAt },
    runs: [],
    parentRunId,
  }
}

/**
 * Move a run from one of the `from` statuses to a terminal one and, in the same atomic write,
 * store its lifecycle event (with the runs it triggers) and its `step.invoke` result (resuming
 * the invoking run). Does nothing if the run is no longer in `from`, so each transition is
 * announced exactly once. The caller should wake workers for the `dispatched` runs.
 */
export const finishRun = (
  run: FinishedRun,
  from: ReadonlyArray<RunStatus>,
  result: RunLifecycleResult,
  extra: Partial<Pick<RunRecord, "waitingFor" | "stepJournal">> = {},
  completedAt: Date = new Date(),
): Effect.Effect<CompleteRunResult, StorageError, Storage | Registry> =>
  Effect.gen(function* () {
    const storage = yield* Storage
    const lifecycleEvent = yield* planLifecycleEvent(run, result, completedAt)
    const invokeResult = planInvokeResult(run, result, completedAt)
    return yield* storage.completeRun(
      run.id,
      from,
      {
        ...extra,
        status: result.status,
        completedAt: Option.some(completedAt),
        ...(result.status === "completed" ? { output: Option.fromNullable(result.output) } : {}),
        ...(result.status === "failed" ? { error: Option.some(result.error) } : {}),
      },
      [invokeResult, lifecycleEvent].filter((e) => e !== null),
    )
  })
