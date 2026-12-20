import { Effect, type Layer } from "effect"
import type { StepContext } from "./step-context.js"
import type { EventPayload } from "./schema.js"
import type { StepperPark } from "./errors.js"
import { validateConcurrency, type ConcurrencyOption } from "./concurrency.js"
import { parseCron } from "./cron.js"
import { validateTriggerFilter, type EventFilter } from "./filter.js"

/**
 * A handler's success value becomes the run's `output` once the run completes, so it should be
 * JSON-serialisable. Returning nothing stores a null output.
 */
export interface FunctionHandler<TData, TError, TRequirements> {
  (
    event: EventPayload & { data: TData },
    step: StepContext,
  ): Effect.Effect<unknown, TError | StepperPark, TRequirements>
}

/** Context passed to `onFailure` when a run fails terminally. */
export interface FailureContext<TData> {
  readonly runId: string
  readonly functionName: string
  readonly event: EventPayload & { data: TData }
  /** The error that failed the run (e.g. a `StepError` once a step exhausts its attempts). */
  readonly error: unknown
}

/** Context passed to `onSuccess` when a run completes. */
export interface SuccessContext<TData> {
  readonly runId: string
  readonly functionName: string
  readonly event: EventPayload & { data: TData }
  /** The handler's return value (null if it returned nothing), as stored on the run. */
  readonly output: unknown
}

/** `event.data` for runs created by a cron trigger. */
export interface CronEventData {
  readonly cron: string
  /** ISO timestamp of the tick this run was scheduled for. */
  readonly scheduledAt: string
}

/** Any object with a `.parse(data)` that throws on invalid input (Zod, ArkType, Valibot wrappers, ...). */
export interface EventSchema<TData = unknown> {
  parse(data: unknown): TData
}

interface StepperFunctionBase<TData, TError, TRequirements> {
  readonly name: string
  readonly handler: FunctionHandler<TData, TError, TRequirements>
  /**
   * Max runs of this function executing at once, across all workers. Use
   * `{ limit, key: "data.userId" }` to apply the limit per value of an event field instead.
   */
  readonly concurrency?: ConcurrencyOption
  /** Optional validator for `event.data`; checked in `dispatchEvent` before any run is created. */
  readonly schema?: EventSchema<TData>
  /**
   * Optional handler version, stored on each run. Bump it when you change a handler in a way
   * that in-flight runs must not resume under (e.g. logic between steps). Changes to the step
   * sequence are detected without it.
   */
  readonly version?: string
  /**
   * What to do when a run resumes under a different handler version or step sequence:
   * `"fail"` (default) fails the run with `HandlerVersionMismatchError`; `"warn"` logs and
   * continues, adopting the new step sequence.
   */
  readonly onVersionMismatch?: "fail" | "warn"
  /**
   * Called once when a run of this function fails terminally (not on retried step attempts,
   * not on cancellation). Errors it raises are logged and otherwise ignored.
   */
  readonly onFailure?: ((ctx: FailureContext<TData>) => Effect.Effect<unknown, unknown, TRequirements>) | undefined
  /**
   * Called once when a run of this function completes. Like `onFailure` it is a best-effort,
   * in-process hook: it is not retried and errors it raises are logged and otherwise ignored.
   * For notifications that must be retried, listen for `stepwise/run.completed` instead.
   */
  readonly onSuccess?: ((ctx: SuccessContext<TData>) => Effect.Effect<unknown, unknown, TRequirements>) | undefined
}

/**
 * A function is triggered either by an event name or by a 5-field UTC cron schedule
 * (e.g. `"0 * * * *"`), never both.
 *
 * `if` narrows an event trigger: no run is created unless every dotted path into the event equals
 * its value, e.g. `{ event: "stepwise/run.failed", if: { "data.functionName": "charge" } }`.
 * Paths start with `data.`, like a concurrency `key` (and unlike `step.waitForEvent`'s `match`,
 * which is relative to `event.data`). It applies to events only, not to `step.invoke`.
 */
export type StepperFunction<TData = unknown, TError = never, TRequirements = never> =
  StepperFunctionBase<TData, TError, TRequirements> &
    (
      | { readonly event: string; readonly if?: EventFilter | undefined; readonly cron?: undefined }
      | { readonly cron: string; readonly event?: undefined; readonly if?: undefined }
    )

export const defineFunction = <TData = unknown, TError = never, TRequirements = never>(
  def: StepperFunction<TData, TError, TRequirements>,
): StepperFunction<TData, TError, TRequirements> => {
  const hasEvent = typeof def.event === "string"
  const hasCron = typeof def.cron === "string"
  const filter: EventFilter | undefined = def.if
  if (hasEvent === hasCron) {
    throw new Error(`Function "${def.name}" must define exactly one of "event" or "cron"`)
  }
  // Fail fast on a malformed schedule instead of at the first scheduler tick
  if (hasCron) parseCron(def.cron!)
  if (hasCron && filter !== undefined) {
    throw new Error(`Function "${def.name}": "if" filters events and cannot be combined with "cron"`)
  }
  validateTriggerFilter(def.name, filter)
  validateConcurrency(def.name, def.concurrency)
  return def
}

/**
 * Bake a function's requirements into its handler, onFailure and onSuccess, so it can be registered as a
 * `StepperFunction<_, _, never>` and executed without leaking `R`.
 */
export const provideFunctionLayer = <TData, TError, R>(
  fn: StepperFunction<TData, TError, R>,
  layer: Layer.Layer<R>,
): StepperFunction<TData, TError, never> => {
  const { onFailure, onSuccess } = fn
  return {
    ...fn,
    handler: (event, step) => fn.handler(event, step).pipe(Effect.provide(layer)),
    onFailure: onFailure && ((ctx) => onFailure(ctx).pipe(Effect.provide(layer))),
    onSuccess: onSuccess && ((ctx) => onSuccess(ctx).pipe(Effect.provide(layer))),
  }
}
