import { createHmac } from "node:crypto"
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it, vi } from "vitest"
import { Effect, Layer, Option } from "effect"
import {
  dispatchEvent,
  executeRun,
  InMemoryStorageLive,
  RegistryLive,
  RUN_CANCELLED_EVENT,
  RUN_COMPLETED_EVENT,
  RUN_FAILED_EVENT,
  Storage,
} from "../src/index.js"
import { webhookNotifier, type RunLifecycleStatus, type WebhookNotifierOptions } from "../src/notifiers.js"
import { createTestRunner } from "../src/testing.js"

interface Received {
  method: string | undefined
  path: string | undefined
  headers: IncomingMessage["headers"]
  body: Buffer
}

let server: Server | undefined

/** Local receiver on an ephemeral port; `respond` gets the 1-based request number. */
const listen = async (respond: (res: ServerResponse, n: number) => void = (res) => res.writeHead(204).end()) => {
  const requests: Received[] = []
  const started = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const chunk of req) chunks.push(chunk as Buffer)
    requests.push({ method: req.method, path: req.url, headers: req.headers, body: Buffer.concat(chunks) })
    respond(res, requests.length)
  })
  server = started
  await new Promise<void>((r) => started.listen(0, "127.0.0.1", r))
  const { port } = started.address() as AddressInfo
  return { requests, port, url: `http://127.0.0.1:${port}/hook` }
}

const close = async () => {
  const closing = server
  server = undefined
  if (!closing) return
  closing.closeAllConnections()
  await new Promise((r) => closing.close(r))
}

afterEach(async () => {
  vi.restoreAllMocks()
  await close()
})

const failedData = { runId: "r1", functionName: "charge", eventId: "e1", error: "card declined é" }

/** Deliver one `stepwise/run.failed` event through the notifier; retries run without delay. */
const deliver = (options: Omit<WebhookNotifierOptions, "name" | "on">, data = failedData) => {
  const [fn] = webhookNotifier({ name: "ops", on: ["failed"], ...options })
  return createTestRunner(fn!, Layer.empty).send({ name: RUN_FAILED_EVENT, data })
}

describe("webhookNotifier functions", () => {
  it("creates one function per distinct status, with deterministic names", () => {
    const fns = webhookNotifier({
      name: "ops",
      url: "http://localhost/hook",
      on: ["completed", "failed", "cancelled", "failed"],
    })
    expect(fns.map((f) => [f.name, f.event])).toEqual([
      ["ops:completed", RUN_COMPLETED_EVENT],
      ["ops:failed", RUN_FAILED_EVENT],
      ["ops:cancelled", RUN_CANCELLED_EVENT],
    ])
  })

  it("rejects invalid options without echoing the URL or secret", () => {
    const valid: WebhookNotifierOptions = { name: "ops", url: "http://localhost/", on: ["failed"] }
    const cases: Array<[Partial<WebhookNotifierOptions>, RegExp]> = [
      [{ name: "" }, /name/],
      [{ on: [] }, /on/],
      [{ on: ["toString" as RunLifecycleStatus] }, /unknown status/],
      [{ functions: [] }, /functions/],
      [{ secret: "" }, /secret/],
      [{ timeout: 0 }, /timeout/],
      [{ timeout: "30 days" }, /timeout/],
      [{ url: undefined as unknown as string }, /url/],
      [{ url: "hunter2 not a url" }, /url/],
      [{ url: "ftp://user:hunter2@localhost/" }, /url/],
      [{ url: "http://user:hunter2%@localhost/" }, /url/],
    ]
    for (const [override, message] of cases) {
      let error: unknown
      try {
        webhookNotifier({ ...valid, ...override })
      } catch (e) {
        error = e
      }
      expect(error).toBeInstanceOf(Error)
      expect((error as Error).message).toMatch(message)
      expect((error as Error).message).not.toContain("hunter2")
      expect((error as Error).cause).toBeUndefined()
    }
  })
})

describe("webhookNotifier delivery", () => {
  it("POSTs the event as JSON with its id in a header", async () => {
    const { requests, url } = await listen()
    const { run, steps } = await deliver({ url })

    expect(run.status).toBe("completed")
    expect(Option.getOrNull(steps[0]!.output)).toEqual({ status: 204 })
    expect(requests).toHaveLength(1)
    const [req] = requests
    expect([req!.method, req!.path, req!.headers["content-type"]]).toEqual(["POST", "/hook", "application/json"])
    expect(req!.headers["x-stepwise-event-id"]).toBe(run.eventId)
    expect(req!.headers["x-stepwise-signature"]).toBeUndefined()
    expect(JSON.parse(req!.body.toString())).toEqual({
      id: run.eventId,
      name: RUN_FAILED_EVENT,
      timestamp: expect.stringMatching(/^\d{4}-\d\d-\d\dT/),
      data: failedData,
    })
  })

  it("signs the exact body bytes", async () => {
    const { requests, url } = await listen()
    await deliver({ url, secret: "s3cret" })
    const { body, headers } = requests[0]!
    expect(headers["x-stepwise-signature"]).toBe(
      `sha256=${createHmac("sha256", "s3cret").update(body).digest("hex")}`,
    )
  })

  it("retries after a 500 with the same event id and body", async () => {
    const { requests, url } = await listen((res, n) => res.writeHead(n === 1 ? 500 : 200).end("ok"))
    const { run, steps } = await deliver({ url })
    expect(run.status).toBe("completed")
    expect(steps.map((s) => s.attempt)).toEqual([2])
    expect(requests).toHaveLength(2)
    expect(requests[1]!.headers["x-stepwise-event-id"]).toBe(requests[0]!.headers["x-stepwise-event-id"])
    expect(requests[1]!.body.equals(requests[0]!.body)).toBe(true)
  })

  it("backs off between attempts by default", async () => {
    const { url } = await listen((res) => res.writeHead(503).end())
    const fns = webhookNotifier({ name: "ops", on: ["failed"], url })
    const before = Date.now()
    const run = await Effect.runPromise(
      Effect.gen(function* () {
        const event = { id: "e", name: RUN_FAILED_EVENT, data: failedData, timestamp: new Date() }
        const [created] = yield* dispatchEvent(event)
        yield* executeRun(created!.runId)
        return Option.getOrThrow(yield* (yield* Storage).getRun(created!.runId))
      }).pipe(Effect.provide(Layer.merge(InMemoryStorageLive, RegistryLive(fns)))),
    )
    expect(run.status).toBe("retrying")
    expect(Option.getOrThrow(run.retryAfter).getTime()).toBeGreaterThanOrEqual(before + 2000)
  })

  it("fails the run once attempts are exhausted", async () => {
    const { requests, url } = await listen((res) => res.writeHead(400).end())
    const { run } = await deliver({ url, retry: { maxAttempts: 2 } })
    expect(requests).toHaveLength(2)
    expect(run.status).toBe("failed")
    expect(Option.getOrNull(run.error)).toContain("webhook responded with status 400")
  })

  it("treats a redirect as a failure instead of following it", async () => {
    const { requests, url } = await listen((res) => res.writeHead(302, { Location: "/elsewhere" }).end())
    const { run } = await deliver({ url, retry: { maxAttempts: 1 } })
    expect(run.status).toBe("failed")
    expect(requests.map((r) => r.path)).toEqual(["/hook"])
  })

  it("only delivers runs of the listed functions", async () => {
    const { requests, url } = await listen()
    const skipped = await deliver({ url, functions: ["charge"] }, { ...failedData, functionName: "other" })
    expect(skipped.run.status).toBe("completed")
    expect(skipped.steps).toEqual([])
    expect(requests).toHaveLength(0)

    await deliver({ url, functions: ["charge", "sync-crm"] })
    expect(requests).toHaveLength(1)
  })

  it("times out when the receiver does not answer", async () => {
    const { requests, url } = await listen(() => {})
    const { run } = await deliver({ url, timeout: "100 millis", retry: { maxAttempts: 1 } })
    expect(requests).toHaveLength(1)
    expect(run.status).toBe("failed")
    expect(Option.getOrNull(run.error)).toContain("timed out after 100ms")
  })

  it("keeps the secret and URL out of outputs, errors and logs", async () => {
    const written: string[] = []
    for (const method of ["log", "info", "warn", "error", "debug"] as const) {
      vi.spyOn(console, method).mockImplementation((...args) => void written.push(args.map(String).join(" ")))
    }
    // The receiver echoes everything it was sent
    const { requests, port } = await listen((res, n) => {
      const { headers } = requests[n - 1]!
      // No keep-alive: fetch could reuse the dead connection below and report that instead of a refusal
      res.writeHead(n === 1 ? 200 : 500, { connection: "close" }).end(JSON.stringify(headers))
    })
    const options = {
      url: `http://bob:p%40ssw0rd@127.0.0.1:${port}/hook/pathtoken?key=querytoken`,
      secret: "s3cret",
      retry: { maxAttempts: 1 },
    }
    const ok = await deliver(options)
    const rejected = await deliver(options)
    await close()
    const unreachable = await deliver(options)

    expect([ok, rejected, unreachable].map((r) => r.run.status)).toEqual(["completed", "failed", "failed"])
    expect(Option.getOrNull(unreachable.run.error)).toContain("ECONNREFUSED")
    // Credentials do reach the receiver, as Basic auth
    expect(requests[0]!.headers.authorization).toBe(`Basic ${Buffer.from("bob:p@ssw0rd").toString("base64")}`)
    expect(requests[0]!.path).toBe("/hook/pathtoken?key=querytoken")

    const visible = JSON.stringify([ok, rejected, unreachable]) + written.join("\n")
    const basic = Buffer.from("bob:p@ssw0rd").toString("base64")
    for (const secret of ["s3cret", "ssw0rd", "pathtoken", "querytoken", basic, `127.0.0.1:${port}`]) {
      expect(visible).not.toContain(secret)
    }
  })
})
