import { describe, expect, expectTypeOf, it } from "vitest"
import type { StepperFunction } from "@integration-stepper/core"
import { createClient, RunNotFoundError, SendAndWaitTimeoutError, type StreamMessage } from "../src/index.js"
import { start, until, type FakeRun } from "./fake-server.js"

type OrderPlaced = StepperFunction<{ orderId: string }, never, never> & { event: "order.placed" }
const functions = [] as unknown as readonly [OrderPlaced]

const run = (functionName: string, status: FakeRun["status"] = "pending"): FakeRun => ({
  functionName,
  status,
  output: null,
  error: null,
})

/** A server whose event triggers "charge" (run-1) and "receipt" (run-2). */
const startWithTwoRuns = async (opts?: Parameters<typeof start>[0]) => {
  const s = await start(opts)
  s.state.functionName = "charge"
  const receipt = run("receipt")
  s.runs.set("run-2", receipt)
  return { s, charge: s.state, receipt, client: createClient(functions, { serverUrl: s.url }) }
}

describe("client.sendAndWait", () => {
  it("resolves with every run's result by function name, over one stream", async () => {
    const { s, charge, receipt, client } = await startWithTwoRuns()
    let settled = false
    const result = client
      .sendAndWait("order.placed", { orderId: "o1" }, { pollIntervalMs: 60_000 })
      .finally(() => (settled = true))
    await until(() => s.state.runFetches === 2)
    expect(s.state.sent).toEqual([{ name: "order.placed", data: { orderId: "o1" } }])

    charge.status = "completed"
    charge.output = { chargeId: "ch_1" }
    s.push({ type: "run.updated", runId: "run-1" })
    await until(() => s.state.runFetches === 3)
    await new Promise((r) => setTimeout(r, 20))
    expect(settled).toBe(false) // still waiting for "receipt"

    receipt.status = "failed"
    receipt.error = "smtp down"
    s.push({ type: "run.updated", runId: "run-2" })

    // A failed run resolves with its status, like waitForRun
    await expect(result).resolves.toEqual({
      charge: { status: "completed", output: { chargeId: "ch_1" }, error: null },
      receipt: { status: "failed", output: null, error: "smtp down" },
    })
    expect(s.state.streamsOpened).toBe(1)
    // Each update re-fetched only the run it named
    expect(s.state.runFetches).toBe(4)
    await until(() => s.streams.size === 0)
    expect(s.streams.size).toBe(0)
  })

  it("resolves to {} without opening a stream when the event triggers no runs", async () => {
    const s = await start()
    s.runs.clear()
    const client = createClient(functions, { serverUrl: s.url })
    await expect(client.sendAndWait("order.placed", { orderId: "o1" })).resolves.toEqual({})
    expect(s.state.streamsOpened).toBe(0)
  })

  it("sees runs that finished before the subscription was up", async () => {
    const { charge, receipt, client } = await startWithTwoRuns()
    charge.status = "completed"
    receipt.status = "cancelled"
    // No update is ever pushed and polling is off: only the check on subscribe can see this
    await expect(
      client.sendAndWait("order.placed", { orderId: "o1" }, { pollIntervalMs: 60_000, timeoutMs: 2_000 }),
    ).resolves.toMatchObject({ charge: { status: "completed" }, receipt: { status: "cancelled" } })
  })

  it("re-checks every pending run on a bulk update", async () => {
    const { s, charge, receipt, client } = await startWithTwoRuns()
    const result = client.sendAndWait("order.placed", { orderId: "o1" }, { pollIntervalMs: 60_000 })
    await until(() => s.state.runFetches === 2)
    charge.status = receipt.status = "cancelled"
    s.push({ type: "run.updated", runId: null })
    await expect(result).resolves.toMatchObject({ charge: { status: "cancelled" }, receipt: { status: "cancelled" } })
  })

  it("falls back to polling when the stream is unavailable", async () => {
    const { s, charge, receipt, client } = await startWithTwoRuns({ stream: false })
    const result = client.sendAndWait("order.placed", { orderId: "o1" }, { pollIntervalMs: 20 })
    await until(() => s.state.runFetches >= 4)
    charge.status = receipt.status = "completed"
    await expect(result).resolves.toMatchObject({ charge: { status: "completed" }, receipt: { status: "completed" } })
  })

  it("times out naming the pending runs and keeping the finished results", async () => {
    const { charge, receipt, client } = await startWithTwoRuns()
    charge.status = "completed"
    receipt.status = "retrying"
    const err = await client
      .sendAndWait("order.placed", { orderId: "o1" }, { timeoutMs: 100, pollIntervalMs: 10 })
      .catch((e) => e)
    expect(err).toBeInstanceOf(SendAndWaitTimeoutError)
    expect(err.eventId).toBe("evt-1")
    expect(err.pending).toEqual([{ runId: "run-2", functionName: "receipt", lastStatus: "retrying" }])
    expect(err.results).toEqual({ charge: { status: "completed", output: null, error: null } })
    expect(err.message).toContain("receipt (run-2, last status: retrying)")
    expect(err.message).not.toContain("charge")
  })

  it("rejects with RunNotFoundError if a run disappears", async () => {
    const { s, client } = await startWithTwoRuns()
    const result = client.sendAndWait("order.placed", { orderId: "o1" }, { pollIntervalMs: 60_000 })
    const rejected = expect(result).rejects.toBeInstanceOf(RunNotFoundError)
    await until(() => s.state.runFetches === 2)
    s.runs.delete("run-2")
    s.push({ type: "run.updated", runId: "run-2" })
    await rejected
  })

  it("rejects with the abort reason while waiting, and does not send if already aborted", async () => {
    const { s, client } = await startWithTwoRuns()
    const ac = new AbortController()
    const result = client.sendAndWait("order.placed", { orderId: "o1" }, { signal: ac.signal })
    const rejected = expect(result).rejects.toThrow("stop")
    await until(() => s.streams.size === 1)
    ac.abort(new Error("stop"))
    await rejected
    await until(() => s.streams.size === 0)
    expect(s.streams.size).toBe(0)

    await expect(client.sendAndWait("order.placed", { orderId: "o2" }, { signal: ac.signal })).rejects.toThrow("stop")
    expect(s.state.sent).toHaveLength(1)
  })

  it("infers event names and data from the functions", () => {
    const client = createClient(functions, { serverUrl: "http://unused" })
    expectTypeOf(client.sendAndWait<"order.placed">).parameter(1).toEqualTypeOf<{ orderId: string }>()
    expectTypeOf(client.sendAndWait<"order.placed">).parameter(0).toEqualTypeOf<"order.placed">()
  })
})

describe("client.subscribe", () => {
  it("delivers stream messages until unsubscribed", async () => {
    const s = await start({ token: "secret" })
    const client = createClient([], { serverUrl: s.url, token: "secret" })
    const messages: StreamMessage[] = []
    let closed = 0
    const unsubscribe = client.subscribe((m) => messages.push(m), { onClose: () => closed++ })
    await until(() => messages.length === 1)
    s.push({ type: "run.updated", runId: "run-9" })
    await until(() => messages.length === 2)
    expect(messages).toEqual([{ type: "connected" }, { type: "run.updated", runId: "run-9" }])

    unsubscribe()
    await until(() => s.streams.size === 0)
    expect(s.streams.size).toBe(0)
    expect(closed).toBe(0) // unsubscribing is not a close
  })

  it("reports a stream that can't be opened, and one the server ends", async () => {
    const refused = await start({ stream: false })
    const error = await new Promise<unknown>((r) =>
      createClient([], { serverUrl: refused.url }).subscribe(() => {}, { onClose: r }),
    )
    expect(String(error)).toContain("404")

    const s = await start()
    const ended = new Promise<unknown>((r) =>
      createClient([], { serverUrl: s.url }).subscribe(() => {}, {
        onOpen: () => s.streams.forEach((res) => res.end()),
        onClose: r,
      }),
    )
    await expect(ended).resolves.toBeUndefined()
  })
})
