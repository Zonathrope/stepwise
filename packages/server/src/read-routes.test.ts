// Read-only event/run routes. Every case runs against the in-memory store, and against a real
// Postgres too when DATABASE_URL is set (migrations applied).
import { after, test } from "node:test"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Hono } from "hono"
import { Effect, Layer } from "effect"
import { sql } from "drizzle-orm"
import {
  defineFunction,
  dispatchEvent,
  InMemoryStorageLive,
  lifecycleEventId,
  RegistryLive,
  RUN_COMPLETED_EVENT,
  RUN_FAILED_EVENT,
  Storage,
  type EventPayload,
} from "@integration-stepper/core"
import { eventsRouter } from "./routes/events.js"
import { runsRouter } from "./routes/runs.js"
import { makeDb } from "./db/client.js"
import { PostgresStorageLive } from "./db/postgres-storage.js"
import type { ServerEnv } from "./types.js"

// Unique names, so the Postgres cases can share a database with other tests and leftovers
const tag = `rr-${randomUUID().slice(0, 8)}`
const functions = [
  defineFunction({ name: `${tag}-work`, event: `${tag}.work`, handler: () => Effect.void }),
  defineFunction({ name: `${tag}-slack`, event: RUN_FAILED_EVENT, handler: () => Effect.void }),
  defineFunction({ name: `${tag}-email`, event: RUN_FAILED_EVENT, handler: () => Effect.void }),
  defineFunction({ name: `${tag}-done`, event: RUN_COMPLETED_EVENT, handler: () => Effect.void }),
]

const url = process.env["DATABASE_URL"]
const db = url ? makeDb(url) : null
after(async () => {
  if (!db) return
  await db.execute(sql`DELETE FROM runs WHERE starts_with(integration_name, ${tag})`)
  await db.execute(sql`DELETE FROM events WHERE data->>'tag' = ${tag}`)
  await db.$client.end()
})

const stores: Array<[string, (() => Layer.Layer<Storage>) | null]> = [
  // One store shared by every request
  ["in-memory", () => Layer.succeed(Storage, Effect.runSync(Effect.provide(Storage, InMemoryStorageLive)))],
  ["postgres", db && (() => PostgresStorageLive(db))],
]

for (const [label, makeStore] of stores) {
  const skip = makeStore ? false : "DATABASE_URL not set"
  const setup = () => {
    const storageLayer = makeStore!()
    const app = new Hono<ServerEnv>()
    app.use("*", async (c, next) => {
      c.set("storageLayer", storageLayer)
      await next()
    })
    app.route("/api/events", eventsRouter)
    app.route("/api/runs", runsRouter)
    const dispatch = (event: Omit<EventPayload, "data">) =>
      Effect.runPromise(
        dispatchEvent({ ...event, data: { tag } }).pipe(
          Effect.provide(Layer.merge(storageLayer, RegistryLive(functions))),
        ),
      )
    const get = async (path: string) => {
      const res = await app.request(path)
      return { status: res.status, body: (await res.json()) as any }
    }
    return { dispatch, get }
  }

  test(`GET /api/runs/:id/lifecycle-events lists each transition with its runs (${label})`, { skip }, async () => {
    const { dispatch, get } = setup()
    const [work] = await dispatch({ id: randomUUID(), name: `${tag}.work`, timestamp: new Date() })
    const [other] = await dispatch({ id: randomUUID(), name: `${tag}.work`, timestamp: new Date() })
    const runId = work!.runId

    assert.deepEqual(await get(`/api/runs/${runId}/lifecycle-events`), { status: 200, body: [] })

    // Failed, retried, then completed; plus another run's event that must not show up
    const failedAt = new Date("2099-01-01T00:00:00Z")
    const completedAt = new Date("2099-01-01T00:01:00Z")
    const failedId = lifecycleEventId(runId, "failed", failedAt)
    const completedId = lifecycleEventId(runId, "completed", completedAt)
    await dispatch({ id: failedId, name: RUN_FAILED_EVENT, timestamp: failedAt })
    await dispatch({ id: completedId, name: RUN_COMPLETED_EVENT, timestamp: completedAt })
    await dispatch({ id: lifecycleEventId(other!.runId, "failed", failedAt), name: RUN_FAILED_EVENT, timestamp: failedAt })

    const { status, body } = await get(`/api/runs/${runId}/lifecycle-events`)
    assert.equal(status, 200)
    assert.deepEqual(body.map((e: any) => [e.id, e.name]), [
      [completedId, RUN_COMPLETED_EVENT],
      [failedId, RUN_FAILED_EVENT],
    ])
    assert.deepEqual(body[0].runs.map((r: any) => r.functionName), [`${tag}-done`])
    assert.deepEqual(body[1].runs.map((r: any) => r.functionName).sort(), [`${tag}-email`, `${tag}-slack`])
    assert.equal(body[0].runs[0].status, "pending")
    assert.equal(body[0].runs[0].eventId, completedId)

    assert.equal((await get(`/api/runs/${randomUUID()}/lifecycle-events`)).status, 404)
  })

  test(`GET /api/events?internal=false fills pages with non-internal events only (${label})`, { skip }, async () => {
    const { dispatch, get } = setup()
    // Far in the future, so these are the newest events whatever else the database holds.
    // All share one timestamp: paging must still be stable.
    const timestamp = new Date("2100-01-01T00:00:00Z")
    const mine = [1, 2, 3, 4].map((n) => `${tag}-${label}-${n}`)
    for (const id of mine) {
      await dispatch({ id, name: `${tag}.work`, timestamp })
      for (const name of ["stepwise/run.cancelled", "invoke/child", "cron/nightly"]) {
        await dispatch({ id: `${id}-${name}`, name, timestamp })
      }
    }
    // Only a prefix is internal, not a name that contains one
    await dispatch({ id: `${tag}-${label}-5`, name: `${tag}/cron/x`, timestamp })
    mine.push(`${tag}-${label}-5`)

    const page = async (query: string) => (await get(`/api/events?${query}`)).body as Array<{ id: string; name: string }>
    const pages = [
      await page("internal=false&limit=2"),
      await page("internal=false&limit=2&offset=2"),
      (await page("internal=false&limit=2&offset=4")).slice(0, 1),
    ]
    assert.deepEqual(pages.map((p) => p.length), [2, 2, 1])
    assert.deepEqual(pages.flat().map((e) => e.id).sort(), mine)

    // Default: everything; and the filter combines with name
    const all = await page("limit=17")
    assert.equal(all.filter((e) => /^(stepwise|invoke|cron)\//.test(e.name)).length, 12)
    assert.equal((await page(`internal=false&name=${encodeURIComponent(`${tag}.work`)}&limit=4`)).length, 4)
    assert.deepEqual(await page("internal=false&name=cron%2Fnightly"), [])
  })
}
