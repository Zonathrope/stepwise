import { describe, expect, it } from "vitest"
import { Duration, Effect, Layer, ManagedRuntime, Option } from "effect"
import {
  InMemoryStorageLive,
  RUN_COMPLETED_EVENT,
  RegistryLive,
  Storage,
  StorageError,
  defineFunction,
  dispatchEvent,
  executeRun,
  invokeResultEventId,
  type TerminalEvent,
} from "../src/index.js"

const work = defineFunction({ name: "work", event: "work", handler: () => Effect.succeed("ok") })
const listener = defineFunction({ name: "listener", event: RUN_COMPLETED_EVENT, handler: () => Effect.void })
const child = defineFunction({ name: "child", event: "never", handler: () => Effect.succeed("child-out") })
const parent = defineFunction({
  name: "parent",
  event: "go",
  handler: (_e, step) => step.invoke("call", { function: child, data: {} }),
})

const setup = () => {
  const rt = ManagedRuntime.make(Layer.merge(InMemoryStorageLive, RegistryLive([work, listener, child, parent])))
  const run = <A, E>(eff: Effect.Effect<A, E, any>): Promise<A> => rt.runPromise(eff)
  const storage = <A>(f: (s: Storage) => Effect.Effect<A, StorageError>) => run(Effect.flatMap(Storage, f))
  const send = async (name: string) =>
    (await run(dispatchEvent({ id: crypto.randomUUID(), name, data: {}, timestamp: new Date() })))[0]!.runId
  const get = (id: string) => storage((s) => s.getRun(id)).then(Option.getOrThrow)
  return { run, storage, send, get }
}

describe("Storage.completeRun (in memory)", () => {
  it("rolls back the transition when storing an event fails", async () => {
    const t = setup()
    const parentId = await t.send("go")
    await t.run(executeRun(parentId))
    const [c] = await t.storage((s) => s.listRuns({ functionName: "child" }))
    const event = (id: string, name: string, data: unknown) => ({ id, name, data, timestamp: new Date() })
    const events: TerminalEvent[] = [
      { event: event(invokeResultEventId(c!.id), "invoke/result", { childRunId: c!.id }), runs: [], parentRunId: parentId },
      // Inserting this run fails: its id is taken
      { event: event("lc-1", RUN_COMPLETED_EVENT, {}), runs: [c!] },
    ]
    await expect(t.storage((s) => s.completeRun(c!.id, ["pending"], { status: "completed" }, events))).rejects.toThrow()

    expect((await t.get(c!.id)).status).toBe("pending")
    expect((await t.get(parentId)).status).toBe("waiting")
    for (const e of events) expect(Option.isNone(await t.storage((s) => s.getEvent(e.event.id)))).toBe(true)
  })

  it("writes nothing when the run is not in an expected status", async () => {
    const t = setup()
    const runId = await t.send("work")
    const event = { id: "lc-1", name: RUN_COMPLETED_EVENT, data: {}, timestamp: new Date() }
    const result = await t.storage((s) => s.completeRun(runId, ["running"], { status: "completed" }, [{ event, runs: [] }]))
    expect(result).toEqual({ transitioned: false, dispatched: [] })
    expect((await t.get(runId)).status).toBe("pending")
    expect(Option.isNone(await t.storage((s) => s.getEvent("lc-1")))).toBe(true)
  })
})

describe("executeRun when the terminal write fails", () => {
  it("re-queues the run, which then finishes and emits its event once", async () => {
    const t = setup()
    const runId = await t.send("work")
    const storage = await t.run(Storage)
    const failing = { ...storage, completeRun: () => Effect.fail(new StorageError({ cause: "db down" })) }
    await expect(t.run(executeRun(runId).pipe(Effect.provideService(Storage, failing)))).rejects.toThrow()

    const requeued = await t.get(runId)
    expect(requeued.status).toBe("retrying")
    expect(Option.getOrThrow(requeued.retryAfter).getTime()).toBeGreaterThan(Date.now())
    expect(await t.storage((s) => s.listEvents({ name: RUN_COMPLETED_EVENT }))).toHaveLength(0)

    const result = await t.run(executeRun(runId))
    expect(result.status).toBe("completed")
    expect(result.dispatched).toHaveLength(1)
    expect(await t.storage((s) => s.listEvents({ name: RUN_COMPLETED_EVENT }))).toHaveLength(1)
  })
})

describe("executeRun when the output can't be stored", () => {
  const cyclic: Record<string, unknown> = {}
  cyclic["self"] = cyclic
  const unstorable = new StorageError({ cause: new Error("unsupported Unicode escape sequence"), unstorable: true })

  for (const [name, output, completeError] of [
    ["a BigInt", 1n, null],
    ["a cycle", cyclic, null],
    ["data the storage rejects", "bad", unstorable],
  ] as const) {
    it(`fails the run instead of retrying it forever: ${name}`, async () => {
      const failures: unknown[] = []
      const fn = defineFunction({
        name: "bad",
        event: "bad",
        handler: () => Effect.succeed(output as unknown),
        onFailure: ({ error }) => Effect.sync(() => void failures.push(error)),
      })
      const rt = ManagedRuntime.make(Layer.merge(InMemoryStorageLive, RegistryLive([fn])))
      const [created] = await rt.runPromise(dispatchEvent({ id: "e", name: "bad", data: {}, timestamp: new Date() }))
      const real = await rt.runPromise(Storage)
      const storage: Storage = {
        ...real,
        completeRun: (id, from, patch, events) =>
          completeError && patch.status === "completed" ? Effect.fail(completeError) : real.completeRun(id, from, patch, events),
      }
      const result = await rt.runPromise(executeRun(created!.runId).pipe(Effect.provideService(Storage, storage)))

      expect(result.status).toBe("failed")
      const run = Option.getOrThrow(await rt.runPromise(real.getRun(created!.runId)))
      expect(run.status).toBe("failed")
      expect(Option.getOrThrow(run.error)).toMatch(/^RunOutputError: the output of "bad" can't be stored: /)
      expect(failures).toHaveLength(1)
    })
  }
})

describe("executeRun in a worker that lost its run", () => {
  const parks = {
    "a completed step": (step: any) => step.run("s", async () => "x"),
    "a failed step attempt": (step: any) => step.run("s", async () => { throw new Error("boom") }, { maxAttempts: 2 }),
    "a sleep": (step: any) => step.sleep("s", Duration.seconds(1)),
    "a wait": (step: any) => step.waitForEvent("s", { event: "other" }),
  }
  for (const [name, park] of Object.entries(parks)) {
    it(`does not reopen a run finished elsewhere when parking on ${name}`, async () => {
      const fn = defineFunction({
        name: "slow",
        event: "slow",
        handler: (event, step) =>
          Effect.gen(function* () {
            // Another worker re-queued and finished the run while this one was suspended
            const storage = yield* Storage
            const [run] = yield* storage.listRuns({ eventId: event.id })
            yield* storage.transitionRun(run!.id, ["running"], { status: "completed", output: Option.some("theirs") })
            yield* park(step)
          }) as Effect.Effect<void, any, any>,
      }) as any
      const rt = ManagedRuntime.make(Layer.merge(InMemoryStorageLive, RegistryLive([fn])))
      const [created] = await rt.runPromise(dispatchEvent({ id: "e", name: "slow", data: {}, timestamp: new Date() }))
      const result = await rt.runPromise(executeRun(created!.runId) as Effect.Effect<any, any, any>)
      expect(result).toEqual({ status: "running", dispatched: [] })
      const run = Option.getOrThrow(await rt.runPromise(Effect.flatMap(Storage, (s) => s.getRun(created!.runId))))
      expect(run.status).toBe("completed")
      expect(Option.getOrNull(run.output)).toBe("theirs")
    })
  }

  it("does not start a run that is already finished", async () => {
    const t = setup()
    const runId = await t.send("work")
    await t.storage((s) => s.transitionRun(runId, ["pending"], { status: "cancelled" }))
    expect(await t.run(executeRun(runId))).toEqual({ status: "running", dispatched: [] })
    expect((await t.get(runId)).status).toBe("cancelled")
  })
})
