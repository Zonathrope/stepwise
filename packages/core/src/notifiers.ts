import { createHmac } from "node:crypto"
import { Duration, Effect } from "effect"
import type { HandlerVersionMismatchError, StepError, StorageError } from "./errors.js"
import { defineFunction, type StepperFunction } from "./function.js"
import {
  RUN_CANCELLED_EVENT,
  RUN_COMPLETED_EVENT,
  RUN_FAILED_EVENT,
  type RunCancelledEventData,
  type RunCompletedEventData,
  type RunFailedEventData,
  type RunLifecycleResult,
} from "./lifecycle.js"
import type { StepOptions } from "./step-context.js"

/**
 * Ready-made notifier functions for run lifecycle events (docs/adr/0004). This is a separate
 * entry point, `@integration-stepper/core/notifiers`, because these functions do network I/O:
 * the main `@integration-stepper/core` entry does none and must not re-export this file.
 */

export type RunLifecycleStatus = RunLifecycleResult["status"]
export type RunLifecycleEventData = RunCompletedEventData | RunFailedEventData | RunCancelledEventData
export type WebhookNotifierFunction = StepperFunction<
  RunLifecycleEventData,
  StepError | StorageError | HandlerVersionMismatchError
>

const EVENTS: Record<RunLifecycleStatus, string> = {
  completed: RUN_COMPLETED_EVENT,
  failed: RUN_FAILED_EVENT,
  cancelled: RUN_CANCELLED_EVENT,
}

/** Id of the lifecycle event; the same on every delivery attempt, so receivers can deduplicate. */
export const WEBHOOK_EVENT_ID_HEADER = "X-Stepwise-Event-Id"
/** `sha256=<hex HMAC-SHA256 of the raw request body>`; only sent when `secret` is set. */
export const WEBHOOK_SIGNATURE_HEADER = "X-Stepwise-Signature"

/** About 4 minutes of retries. `step.run`'s own default (3 immediate attempts) would not outlast an outage. */
export const DEFAULT_WEBHOOK_RETRY: StepOptions = {
  maxAttempts: 8,
  backoff: { type: "exponential", initialDelay: "2 seconds", maxDelay: "10 minutes" },
}

const MAX_TIMEOUT_MS = 2 ** 31 - 1 // longest delay a Node timer supports

export interface WebhookNotifierOptions {
  /** Prefix of the generated function names: `<name>:<status>`, e.g. `notify-ops:failed`. */
  readonly name: string
  /** http(s) endpoint. `user:password@` in it is sent as a Basic `Authorization` header. */
  readonly url: string
  /** Which terminal statuses to notify about. One function is created per status. */
  readonly on: ReadonlyArray<RunLifecycleStatus>
  /** Only notify about runs of these functions. Omit for all functions. */
  readonly functions?: ReadonlyArray<string> | undefined
  /** Signs the request body (see `webhookNotifier`). Requests are unsigned if omitted. */
  readonly secret?: string | undefined
  /** Attempts and backoff, as in `step.run`. Defaults to `DEFAULT_WEBHOOK_RETRY`. */
  readonly retry?: StepOptions | undefined
  /** How long to wait for the response, per attempt. Defaults to 10 seconds. */
  readonly timeout?: Duration.DurationInput | undefined
}

/**
 * Functions that POST run lifecycle events to a URL, one per status in `on`. Register them like
 * any other: `functions: [charge, ...webhookNotifier({ ... })]`.
 *
 * The body is `{ id, name, timestamp, data }` as JSON. Any response other than 2xx (redirects
 * are not followed) is a failed attempt. Delivery is at least once: deduplicate on
 * `X-Stepwise-Event-Id`. Replaying the event in the dashboard sends it under a new id.
 *
 * With `secret`, `X-Stepwise-Signature` is `sha256=` plus the hex HMAC-SHA256 of the body. To
 * verify it, use the raw bytes received, before any JSON parsing:
 *
 * ```ts
 * const expected = Buffer.from("sha256=" + createHmac("sha256", secret).update(rawBody).digest("hex"))
 * const received = Buffer.from(req.headers["x-stepwise-signature"] ?? "")
 * const valid = received.length === expected.length && timingSafeEqual(received, expected)
 * ```
 *
 * Throws on invalid options. Neither those errors nor step outputs and errors contain the URL
 * or the secret.
 */
export const webhookNotifier = (options: WebhookNotifierOptions): Array<WebhookNotifierFunction> => {
  const { name, secret } = options
  const invalid = (reason: string) => new Error(`webhookNotifier "${name}": ${reason}`)

  if (!name) throw invalid("`name` is required")
  // A Set, because registering one function name twice would deliver everything twice
  const statuses = [...new Set(options.on)]
  if (statuses.length === 0) throw invalid("`on` must list at least one status")
  for (const status of statuses) {
    if (!Object.hasOwn(EVENTS, status)) throw invalid(`unknown status "${status}" in \`on\``)
  }
  // Likely mistakes (an unset env var, say) that would otherwise drop or not sign notifications
  if (options.functions?.length === 0) throw invalid("`functions` is empty; omit it to match all functions")
  if (secret === "") throw invalid("`secret` is empty; omit it to send unsigned requests")
  const timeoutMs = Duration.toMillis(options.timeout ?? "10 seconds")
  if (!(timeoutMs >= 1 && timeoutMs <= MAX_TIMEOUT_MS)) throw invalid("`timeout` must be between 1ms and 24 days")

  const target = parseTarget(options.url)
  if (!target) throw invalid("`url` must be a valid http(s) URL")

  const only = options.functions && new Set(options.functions)
  const retry = { ...DEFAULT_WEBHOOK_RETRY, ...options.retry }

  const deliver = async (event: { id: string; name: string; timestamp: Date; data: unknown }) => {
    const body = Buffer.from(
      JSON.stringify({ id: event.id, name: event.name, timestamp: event.timestamp, data: event.data }),
    )
    const headers: Record<string, string> = { "Content-Type": "application/json", [WEBHOOK_EVENT_ID_HEADER]: event.id }
    if (target.authorization) headers["Authorization"] = target.authorization
    if (secret !== undefined) {
      headers[WEBHOOK_SIGNATURE_HEADER] = `sha256=${createHmac("sha256", secret).update(body).digest("hex")}`
    }

    let response: Response
    try {
      response = await fetch(target.url, {
        method: "POST",
        headers,
        body,
        // Following a 301/302 would turn the POST into a GET without a body and report success
        redirect: "manual",
        signal: AbortSignal.timeout(timeoutMs),
      })
    } catch (error) {
      // Step errors are stored, so don't pass on fetch's error: its message can contain the URL
      throw new Error(`webhook request ${describeFetchError(error, timeoutMs)}`)
    }
    // Only the status matters; release the connection without reading the body
    await response.body?.cancel().catch(() => {})
    if (!response.ok) throw new Error(`webhook responded with status ${response.status}`)
    return { status: response.status }
  }

  return statuses.map(
    (status): WebhookNotifierFunction =>
      defineFunction({
        name: `${name}:${status}`,
        event: EVENTS[status],
        handler: (event, step) =>
          only && !only.has(event.data.functionName)
            ? Effect.succeed({ skipped: `function "${event.data.functionName}" is not in \`functions\`` })
            : step.run("deliver", () => deliver(event), retry),
      }),
  )
}

/** fetch rejects URLs with credentials, so move them to a header. Null if the URL is unusable. */
const parseTarget = (input: string): { url: string; authorization: string | null } | null => {
  try {
    const url = new URL(input)
    if (url.protocol !== "https:" && url.protocol !== "http:") return null
    const credentials = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`
    url.username = ""
    url.password = ""
    return {
      url: url.href,
      authorization: credentials === ":" ? null : `Basic ${Buffer.from(credentials).toString("base64")}`,
    }
  } catch {
    return null
  }
}

const describeFetchError = (error: unknown, timeoutMs: number): string => {
  if (error instanceof Error && error.name === "TimeoutError") return `timed out after ${timeoutMs}ms`
  // Node's fetch puts the network error, with a code such as ECONNREFUSED, in `cause`
  const code = (error as { cause?: { code?: unknown } } | undefined)?.cause?.code
  return typeof code === "string" ? `failed (${code})` : "failed"
}
