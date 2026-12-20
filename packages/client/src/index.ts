import type { StepperFunction } from "@integration-stepper/core"
import { readSseJson } from "./sse.js"

export type { StepperFunction }

export type InferEventMap<Fns extends readonly StepperFunction<any, any, any>[]> = {
  [K in Fns[number] as K["event"] & string]: K extends StepperFunction<infer D, any, any> ? D : never
}

export interface SendEventResult {
  id: string
  runs: Array<{ runId: string; functionName: string }>
}

export type RunStatus = "pending" | "running" | "retrying" | "waiting" | "completed" | "failed" | "cancelled"

/** Statuses a run does not leave on its own (a failed run only moves again if retried). */
export const TERMINAL_RUN_STATUSES: ReadonlyArray<RunStatus> = ["completed", "failed", "cancelled"]

export const isTerminalRunStatus = (status: RunStatus) => TERMINAL_RUN_STATUSES.includes(status)

export interface StepDetail {
  id: string
  runId: string
  name: string
  status: "pending" | "running" | "completed" | "failed" | "skipped"
  attempt: number
  maxAttempts: number
  startedAt: string | null
  completedAt: string | null
  output: unknown
  error: string | null
}

/** A run as returned by `GET /api/runs/:id`. */
export interface RunDetail<TOutput = unknown> {
  id: string
  functionName: string
  eventId: string
  status: RunStatus
  startedAt: string
  completedAt: string | null
  retryAfter: string | null
  error: string | null
  handlerVersion: string | null
  output: TOutput | null
  waitingFor: { event: string; match: Record<string, unknown> | null; timeoutAt: string | null; onTimeout: "null" | "throw" } | null
  steps: StepDetail[]
}

/** How a run ended. */
export interface RunResult<TOutput = unknown> {
  status: "completed" | "failed" | "cancelled"
  output: TOutput | null
  error: string | null
}

export interface WaitForRunOptions {
  /** Give up after this long, rejecting with `WaitForRunTimeoutError`. Default 5 minutes. */
  timeoutMs?: number
  /**
   * Re-check the run this often even without a live update, in case the stream is down or
   * the server can't relay updates (no DATABASE_URL). Default 5s.
   */
  pollIntervalMs?: number
  signal?: AbortSignal
}

export class WaitForRunTimeoutError extends Error {
  override readonly name = "WaitForRunTimeoutError"
  constructor(
    readonly runId: string,
    readonly timeoutMs: number,
    /** The last status seen, or null if the run was never fetched successfully. */
    readonly lastStatus: RunStatus | null,
  ) {
    super(`Run ${runId} did not finish within ${timeoutMs}ms (last status: ${lastStatus ?? "unknown"})`)
  }
}

export class RunNotFoundError extends Error {
  override readonly name = "RunNotFoundError"
  constructor(readonly runId: string) {
    super(`Run ${runId} not found`)
  }
}

export interface PendingRun {
  runId: string
  functionName: string
  /** The last status seen, or null if the run was never fetched successfully. */
  lastStatus: RunStatus | null
}

export class SendAndWaitTimeoutError extends Error {
  override readonly name = "SendAndWaitTimeoutError"
  constructor(
    /** The event that was sent. Its runs keep going; `waitForRun` can pick them up again. */
    readonly eventId: string,
    readonly timeoutMs: number,
    /** The runs that had not finished in time. */
    readonly pending: ReadonlyArray<PendingRun>,
    /** Results of the runs that did finish, by function name. */
    readonly results: Readonly<Record<string, RunResult>>,
  ) {
    super(
      `Event ${eventId}: ${pending.length} run(s) did not finish within ${timeoutMs}ms: ` +
        pending.map((r) => `${r.functionName} (${r.runId}, last status: ${r.lastStatus ?? "unknown"})`).join(", "),
    )
  }
}

/** A message on the server's live stream (`GET /api/stream`). */
export type StreamMessage =
  | { type: "connected" }
  | { type: "event.dispatched"; eventId: string; eventName: string; runIds: string[] }
  /** `runId` is null for a bulk change (bulk cancel/retry) that may affect any run. */
  | { type: "run.updated"; runId: string | null }

export interface SubscribeOptions {
  /** Called once the server has accepted the subscription. */
  onOpen?: () => void
  /**
   * Called if the stream ends other than by unsubscribing: it could not be opened, the
   * connection failed (`error` set), or the server closed it (`error` undefined).
   * The client does not reconnect; call `subscribe` again to resume.
   */
  onClose?: (error?: unknown) => void
}

export interface StepperClient<EventMap extends Record<string, unknown>> {
  send<E extends keyof EventMap>(event: E, data: EventMap[E]): Promise<SendEventResult>
  /** Fetch a run with its steps. Rejects with `RunNotFoundError` for an unknown id. */
  getRun<TOutput = unknown>(runId: string, opts?: { signal?: AbortSignal }): Promise<RunDetail<TOutput>>
  /**
   * Resolve once the run reaches a terminal status (completed, failed or cancelled). Listens on
   * the server's live stream and re-fetches the run when it changes, with polling as a fallback.
   * A failed run resolves (with `status: "failed"`) rather than rejecting.
   */
  waitForRun<TOutput = unknown>(runId: string, opts?: WaitForRunOptions): Promise<RunResult<TOutput>>
  /**
   * Send an event and wait for every run it triggered, over one shared live stream. Resolves
   * with the results by function name (`{}` if the event triggered no runs). Failed runs
   * resolve with `status: "failed"`, as in `waitForRun`. `timeoutMs` counts from when the
   * server accepted the event and rejects with `SendAndWaitTimeoutError`. Timing out or
   * aborting stops the waiting, not the runs.
   */
  sendAndWait<E extends keyof EventMap>(
    event: E,
    data: EventMap[E],
    opts?: WaitForRunOptions,
  ): Promise<Record<string, RunResult>>
  /** Receive the server's live updates. Returns a function that unsubscribes. */
  subscribe(onMessage: (msg: StreamMessage) => void, opts?: SubscribeOptions): () => void
}

function parseSendEventResult(value: unknown): SendEventResult {
  if (typeof value !== "object" || value === null) throw new Error("Invalid server response")
  if (!("id" in value)) throw new Error("Invalid server response")
  if (typeof value.id !== "string") throw new Error("Invalid server response")
  if (!("runs" in value)) throw new Error("Invalid server response")
  if (!Array.isArray(value.runs)) throw new Error("Invalid server response")
  return { id: value.id, runs: value.runs }
}

const DEFAULT_TIMEOUT_MS = 5 * 60_000
const DEFAULT_POLL_INTERVAL_MS = 5_000

export function createClient<
  const Fns extends readonly StepperFunction<any, any, any>[],
>(
  _functions: Fns,
  opts: { serverUrl: string; token?: string },
): StepperClient<InferEventMap<Fns>> {
  const baseUrl = opts.serverUrl.replace(/\/$/, "")
  const authHeaders: Record<string, string> = opts.token ? { Authorization: `Bearer ${opts.token}` } : {}

  const getRun = async <TOutput>(runId: string, o: { signal?: AbortSignal } = {}): Promise<RunDetail<TOutput>> => {
    const res = await fetch(`${baseUrl}/api/runs/${encodeURIComponent(runId)}`, {
      headers: authHeaders,
      ...(o.signal ? { signal: o.signal } : {}),
    })
    if (res.status === 404) throw new RunNotFoundError(runId)
    if (!res.ok) throw new Error(`Failed to get run ${runId}: ${res.status} ${await res.text()}`)
    return (await res.json()) as RunDetail<TOutput>
  }

  const send = async (event: PropertyKey, data: unknown, signal?: AbortSignal): Promise<SendEventResult> => {
    const res = await fetch(`${baseUrl}/api/events`, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...authHeaders },
      body: JSON.stringify({ name: event, data }),
      ...(signal ? { signal } : {}),
    })
    if (!res.ok) {
      throw new Error(`Failed to send event "${String(event)}": ${res.status} ${await res.text()}`)
    }
    return parseSendEventResult(await res.json())
  }

  const subscribe = (onMessage: (msg: StreamMessage) => void, o: SubscribeOptions = {}): (() => void) => {
    const stop = new AbortController()
    // A throwing callback is an uncaught error, as with EventTarget, not a stream failure
    const call = (fn: () => void) => {
      if (stop.signal.aborted) return
      try {
        fn()
      } catch (err) {
        queueMicrotask(() => {
          throw err
        })
      }
    }
    const listen = async () => {
      const res = await fetch(`${baseUrl}/api/stream`, {
        headers: { ...authHeaders, Accept: "text/event-stream" },
        signal: stop.signal,
      })
      if (!res.ok || !res.body) throw new Error(`Failed to open stream: ${res.status} ${await res.text()}`)
      call(() => o.onOpen?.())
      for await (const msg of readSseJson(res.body)) {
        if (stop.signal.aborted) return
        call(() => onMessage(msg as StreamMessage))
      }
    }
    listen().then(
      () => call(() => o.onClose?.()),
      (err: unknown) => call(() => o.onClose?.(err)),
    )
    return () => stop.abort()
  }

  /**
   * Wait until every run in `runIds` is terminal, over one stream and one poll timer.
   * `timeoutError` builds the rejection from what is known when time runs out.
   */
  const waitForRuns = (
    runIds: ReadonlyArray<string>,
    o: WaitForRunOptions,
    timeoutError: (
      timeoutMs: number,
      lastStatus: ReadonlyMap<string, RunStatus>,
      results: ReadonlyMap<string, RunResult>,
    ) => Error,
  ): Promise<ReadonlyMap<string, RunResult>> => {
    const timeoutMs = o.timeoutMs ?? DEFAULT_TIMEOUT_MS
    const pollIntervalMs = o.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS
    const results = new Map<string, RunResult>()
    const lastStatus = new Map<string, RunStatus>()

    return new Promise((resolve, reject) => {
      if (runIds.length === 0) return resolve(results)
      if (o.signal?.aborted) return reject(o.signal.reason)

      // Aborted when we settle, so in-flight fetches stop along with the stream and timers
      const done = new AbortController()
      const settle = (fn: () => void) => {
        if (done.signal.aborted) return
        done.abort()
        clearTimeout(timeout)
        clearInterval(poller)
        unsubscribe()
        o.signal?.removeEventListener("abort", onAbort)
        fn()
      }

      // One fetch at a time per run; an update that arrives mid-fetch triggers exactly one more
      const checking = new Set<string>()
      const recheck = new Set<string>()
      const check = async (runId: string): Promise<void> => {
        if (done.signal.aborted || results.has(runId)) return
        if (checking.has(runId)) {
          recheck.add(runId)
          return
        }
        checking.add(runId)
        try {
          do {
            recheck.delete(runId)
            const run = await getRun(runId, { signal: done.signal })
            lastStatus.set(runId, run.status)
            if (isTerminalRunStatus(run.status)) {
              results.set(runId, { status: run.status as RunResult["status"], output: run.output, error: run.error })
              if (runIds.every((id) => results.has(id))) settle(() => resolve(results))
              return
            }
          } while (recheck.has(runId) && !done.signal.aborted)
        } catch (err) {
          if (err instanceof RunNotFoundError) settle(() => reject(err))
          // Otherwise transient (network, 5xx): the next update or poll tries again
        } finally {
          checking.delete(runId)
        }
      }
      const checkAll = () => {
        for (const runId of runIds) void check(runId)
      }

      const onAbort = () => settle(() => reject(o.signal?.reason))
      o.signal?.addEventListener("abort", onAbort, { once: true })
      const timeout = setTimeout(() => settle(() => reject(timeoutError(timeoutMs, lastStatus, results))), timeoutMs)
      const poller = setInterval(checkAll, pollIntervalMs)
      const unsubscribe = subscribe(
        (msg) => {
          if (msg.type !== "run.updated") return
          if (msg.runId === null) checkAll()
          else if (runIds.includes(msg.runId)) void check(msg.runId)
        },
        // Check once subscribed, so a run that finished before then can't be missed. Without
        // a stream, check now and let polling carry on.
        { onOpen: checkAll, onClose: checkAll },
      )
    })
  }

  return {
    send: (event, data) => send(event, data),
    getRun,
    async waitForRun<TOutput>(runId: string, o: WaitForRunOptions = {}) {
      const results = await waitForRuns(
        [runId],
        o,
        (timeoutMs, lastStatus) => new WaitForRunTimeoutError(runId, timeoutMs, lastStatus.get(runId) ?? null),
      )
      return results.get(runId) as RunResult<TOutput>
    },
    async sendAndWait(event, data, o = {}) {
      const { id, runs } = await send(event, data, o.signal)
      const byFunction = (results: ReadonlyMap<string, RunResult>) =>
        Object.fromEntries(
          runs.flatMap((r) => {
            const result = results.get(r.runId)
            return result ? [[r.functionName, result] as const] : []
          }),
        )
      const results = await waitForRuns(
        runs.map((r) => r.runId),
        o,
        (timeoutMs, lastStatus, finished) =>
          new SendAndWaitTimeoutError(
            id,
            timeoutMs,
            runs
              .filter((r) => !finished.has(r.runId))
              .map((r) => ({ ...r, lastStatus: lastStatus.get(r.runId) ?? null })),
            byFunction(finished),
          ),
      )
      return byFunction(results)
    },
    subscribe,
  }
}
