import { describe, expect, it } from "vitest"
import { Effect, Layer, ManagedRuntime } from "effect"
import {
  InMemoryStorageLive,
  RUN_FAILED_EVENT,
  RegistryLive,
  Storage,
  defineFunction,
  dispatchEvent,
  executeRun,
  provideFunctionLayer,
  type StepperFunction,
} from "../src/index.js"

const setup = (fns: StepperFunction<any, any, never>[]) => {
  const rt = ManagedRuntime.make(Layer.merge(InMemoryStorageLive, RegistryLive(fns)))
  const run = <A, E>(eff: Effect.Effect<A, E, any>): Promise<A> => rt.runPromise(eff)
  const send = (name: string, data: unknown) =>
    run(dispatchEvent({ id: crypto.randomUUID(), name, data, timestamp: new Date() }))
  const events = (name: string) => run(Effect.flatMap(Storage, (s) => s.listEvents({ name })))
  return { run, send, events }
}
const noop = () => Effect.void
const names = (runs: ReadonlyArray<{ functionName: string }>) => runs.map((r) => r.functionName).sort()

describe("trigger filters (if)", () => {
  it("creates runs only for functions whose filter matches", async () => {
    const t = setup([
      defineFunction({ name: "all", event: "order", handler: noop }),
      defineFunction({ name: "eu", event: "order", if: { "data.region": "eu" }, handler: noop }),
      defineFunction({ name: "eu-vip", event: "order", if: { "data.region": "eu", "data.customer.vip": true }, handler: noop }),
    ])
    expect(names(await t.send("order", { region: "us" }))).toEqual(["all"])
    expect(names(await t.send("order", { region: "eu", customer: { vip: false } }))).toEqual(["all", "eu"])
    expect(names(await t.send("order", { region: "eu", customer: { vip: true } }))).toEqual(["all", "eu", "eu-vip"])
    expect(names(await t.send("order", null))).toEqual(["all"])
  })

  it("still stores an event that every filter excludes", async () => {
    const t = setup([defineFunction({ name: "eu", event: "order", if: { "data.region": "eu" }, handler: noop })])
    expect(await t.send("order", { region: "us" })).toEqual([])
    expect(await t.events("order")).toHaveLength(1)
  })

  it("compares object values regardless of key order", async () => {
    const t = setup([defineFunction({ name: "f", event: "e", if: { "data.o": { a: 1, b: 2 } }, handler: noop })])
    expect(await t.send("e", { o: { b: 2, a: 1 } })).toHaveLength(1)
    expect(await t.send("e", { o: { a: 1 } })).toHaveLength(0)
  })

  it("does not validate the data against the schema of a function it excludes", async () => {
    const schema = { parse: () => { throw new Error("rejected") } }
    const t = setup([defineFunction({ name: "v2", event: "e", if: { "data.v": 2 }, schema, handler: noop })])
    expect(await t.send("e", { v: 1 })).toEqual([])
    await expect(t.send("e", { v: 2 })).rejects.toThrow("rejected")
  })

  it("narrows lifecycle listeners, storing no event when every filter excludes the run", async () => {
    const boom = (name: string) =>
      defineFunction({ name, event: name, handler: () => Effect.fail(new Error("x")) as Effect.Effect<never, never> })
    const t = setup([
      boom("charge"),
      boom("other"),
      defineFunction({ name: "alert", event: RUN_FAILED_EVENT, if: { "data.functionName": "charge" }, handler: noop }),
    ])
    const [other] = await t.send("other", {})
    expect((await t.run(executeRun(other!.runId))).dispatched).toEqual([])
    expect(await t.events(RUN_FAILED_EVENT)).toHaveLength(0)

    const [charge] = await t.send("charge", {})
    expect(names((await t.run(executeRun(charge!.runId))).dispatched)).toEqual(["alert"])
    expect(await t.events(RUN_FAILED_EVENT)).toHaveLength(1)
  })

  it("is preserved by provideFunctionLayer", () => {
    const fn = defineFunction({ name: "f", event: "e", if: { "data.x": 1 }, handler: noop })
    expect(provideFunctionLayer(fn, Layer.empty).if).toEqual({ "data.x": 1 })
  })

  it("rejects filters that could not work", () => {
    const define = (extra: object) => () => defineFunction({ name: "f", handler: noop, ...extra } as any)
    expect(define({ cron: "0 * * * *", if: { "data.x": 1 } })).toThrow(/cannot be combined with "cron"/)
    // waitForEvent-style path, relative to event.data
    expect(define({ event: "e", if: { functionName: "charge" } })).toThrow(/starting with "data"/)
    expect(define({ event: "e", if: { "data..x": 1 } })).toThrow(/dotted path/)
    expect(define({ event: "e", if: { "data.x": undefined } })).toThrow(/JSON-serialisable/)
    expect(define({ event: "e", if: () => true })).toThrow(/must be an object/)
  })
})
