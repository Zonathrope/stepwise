import { test } from "node:test"
import assert from "node:assert/strict"
import { Hono } from "hono"
import { Effect, Layer } from "effect"
import {
  defineFunction,
  InMemoryStorageLive,
  RUN_COMPLETED_EVENT,
  RegistryLive,
  Storage,
} from "@integration-stepper/core"
import { eventsRouter } from "./routes/events.js"
import { SseBroadcaster } from "./sse.js"
import type { Db } from "./db/client.js"
import type { ServerEnv } from "./types.js"

const makeApp = (storageLayer: Layer.Layer<Storage> = InMemoryStorageLive) => {
  const fn = defineFunction({ name: "on-done", event: RUN_COMPLETED_EVENT, handler: () => Effect.void })
  const other = defineFunction({ name: "greet", event: "user.created", handler: () => Effect.void })
  const app = new Hono<ServerEnv>()
  app.use("*", async (c, next) => {
    c.set("storageLayer", storageLayer)
    c.set("registryLayer", RegistryLive([fn, other]))
    c.set("sse", new SseBroadcaster())
    c.set("db", { execute: async () => [] } as unknown as Db)
    await next()
  })
  app.route("/api/events", eventsRouter)
  return app
}

const post = (app: Hono<ServerEnv>, body: unknown) =>
  app.request("/api/events", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  })

test("POST /api/events rejects reserved stepwise/* event names", async () => {
  const res = await post(makeApp(), { name: RUN_COMPLETED_EVENT, data: { runId: "forged" } })
  assert.equal(res.status, 400)
  const body = (await res.json()) as { error: string }
  assert.match(body.error, /reserved/)
})

test("POST /api/events rejects forged invoke/result and cron/* events", async () => {
  for (const name of ["invoke/result", "invoke/greet", "cron/nightly"]) {
    const res = await post(makeApp(), { name, data: { childRunId: "x", status: "completed", output: "forged" } })
    assert.equal(res.status, 400, name)
  }
})

test("POST /api/events still accepts ordinary event names", async () => {
  const res = await post(makeApp(), { name: "user.created", data: { id: "u1" } })
  assert.equal(res.status, 201)
  const body = (await res.json()) as { runs: Array<{ functionName: string }> }
  assert.deepEqual(body.runs.map((r) => r.functionName), ["greet"])
})

/** App whose storage already holds an event called `name`, plus a replay request for it. */
const replayStored = async (name: string) => {
  const storage = Effect.runSync(Storage.pipe(Effect.provide(InMemoryStorageLive)))
  const data = { runId: "r1" }
  Effect.runSync(storage.saveEvent({ id: "original", name, data, timestamp: new Date() }))
  const app = makeApp(Layer.succeed(Storage, storage))
  const res = await app.request("/api/events/original/replay", { method: "POST" })
  return { res, data, events: Effect.runSync(storage.listEvents({})) }
}

test("POST /api/events/:id/replay rejects invoke/* and cron/* events", async () => {
  for (const name of ["invoke/result", "invoke/greet", "cron/nightly"]) {
    const { res, events } = await replayStored(name)
    assert.equal(res.status, 400, name)
    assert.match(((await res.json()) as { error: string }).error, /can't be replayed/)
    assert.equal(events.length, 1, `${name}: nothing is dispatched`)
  }
})

test("POST /api/events/:id/replay re-sends stepwise/* and user events under a new id", async () => {
  for (const [name, fn] of [[RUN_COMPLETED_EVENT, "on-done"], ["user.created", "greet"]] as const) {
    const { res, data, events } = await replayStored(name)
    assert.equal(res.status, 201, name)
    const body = (await res.json()) as { id: string; replayOf: string; runs: Array<{ functionName: string }> }
    assert.equal(body.replayOf, "original")
    assert.deepEqual(body.runs.map((r) => r.functionName), [fn])
    const copy = events.find((e) => e.id === body.id)
    assert.deepEqual({ name: copy?.name, data: copy?.data }, { name, data })
  }
})

test("POST /api/events/:id/replay returns 404 for an unknown event", async () => {
  const res = await makeApp().request("/api/events/missing/replay", { method: "POST" })
  assert.equal(res.status, 404)
})
