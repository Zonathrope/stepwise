// Integration tests against a real Postgres: skipped unless DATABASE_URL is set. They use a schema
// of their own, because the workers other test files start would re-queue these tests' runs.
import { after, before, test } from "node:test"
import * as assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readdir, readFile } from "node:fs/promises"
import { Effect, Layer, Option } from "effect"
import { eq, sql } from "drizzle-orm"
import {
  defineFunction,
  dispatchEvent,
  executeRun,
  finishRun,
  INVOKE_RESULT_EVENT,
  invokeResultEventId,
  lifecycleEventId,
  Registry,
  RegistryLive,
  RUN_CANCELLED_EVENT,
  RUN_COMPLETED_EVENT,
  Storage,
  type RunRecord,
  type TerminalEvent,
} from "@integration-stepper/core"
import { makeDb } from "./client.js"
import { PostgresStorageLive } from "./postgres-storage.js"
import * as schema from "./schema.js"

const url = process.env["DATABASE_URL"]
const opts = { skip: url ? false : "DATABASE_URL not set", timeout: 30_000 } as const

const testSchema = `complete_run_${randomUUID().slice(0, 8)}`
const withSearchPath = (connectionString: string) => {
  const u = new URL(connectionString)
  u.searchParams.set("search_path", testSchema)
  return u.toString()
}
const db = url ? makeDb(withSearchPath(url)) : undefined!
before(async () => {
  if (!url) return
  await db.execute(sql.raw(`CREATE SCHEMA ${testSchema}`))
  const dir = new URL("./migrations/", import.meta.url)
  for (const file of (await readdir(dir)).filter((f) => f.endsWith(".sql")).sort()) {
    await db.$client.unsafe(await readFile(new URL(file, dir), "utf8"))
  }
})
after(async () => {
  if (!url) return
  await db.execute(sql.raw(`DROP SCHEMA ${testSchema} CASCADE`))
  await db.$client.end()
})

const p = "cr"
const child = defineFunction({ name: `${p}-child`, event: `${p}.never`, handler: () => Effect.succeed({ from: "child" }) })
const parent = defineFunction({
  name: `${p}-parent`,
  event: `${p}.go`,
  handler: (_e, step) => step.invoke("call", { function: child, data: {} }),
})
const badOutput = defineFunction({ name: `${p}-bad-output`, event: `${p}.bad`, handler: () => Effect.succeed("a\u0000b") })
const badError = defineFunction({ name: `${p}-bad-error`, event: `${p}.bad`, handler: () => Effect.fail(new Error("a\u0000b")) as Effect.Effect<never> })
const onCompleted = defineFunction({
  name: `${p}-on-completed`,
  event: RUN_COMPLETED_EVENT,
  if: { "data.functionName": child.name },
  handler: () => Effect.void,
})
const onCancelled = defineFunction({
  name: `${p}-on-cancelled`,
  event: RUN_CANCELLED_EVENT,
  if: { "data.functionName": child.name },
  handler: () => Effect.void,
})

const run = <A, E>(eff: Effect.Effect<A, E, Storage | Registry>) =>
  Effect.runPromise(
    eff.pipe(Effect.provide(Layer.merge(PostgresStorageLive(db), RegistryLive([child, parent, badOutput, badError, onCompleted, onCancelled])))),
  )
const storage = <A, E>(f: (s: Storage) => Effect.Effect<A, E>) => run(Effect.flatMap(Storage, f))
const get = (id: string) => storage((s) => s.getRun(id)).then(Option.getOrThrow)
const hasEvent = (id: string) => storage((s) => s.getEvent(id)).then(Option.isSome)
const runsOf = (functionName: string, eventId: string) => storage((s) => s.listRuns({ functionName, eventId }))

/** A parent parked on a child that has not run yet. */
const startInvoke = async (): Promise<{ parentId: string; childRun: RunRecord }> => {
  const [created] = await run(dispatchEvent({ id: randomUUID(), name: `${p}.go`, data: {}, timestamp: new Date() }))
  const parentId = created!.runId
  await run(executeRun(parentId))
  const [childRun] = await runsOf(child.name, `invoke:${parentId}:call#0`)
  return { parentId, childRun: childRun! }
}

test("finishing a child stores both events, the listener run and the parent's resume together", opts, async () => {
  const { parentId, childRun } = await startInvoke()
  assert.equal((await get(parentId)).status, "waiting")

  const result = await run(executeRun(childRun.id))
  assert.equal(result.status, "completed")
  assert.deepEqual(result.dispatched.map((r) => r.functionName), [onCompleted.name])

  const done = await get(childRun.id)
  assert.equal(await hasEvent(lifecycleEventId(childRun.id, "completed", Option.getOrThrow(done.completedAt))), true)
  assert.equal(await hasEvent(invokeResultEventId(childRun.id)), true)
  assert.equal((await get(parentId)).status, "pending")
  await run(executeRun(parentId))
  assert.deepEqual(Option.getOrNull((await get(parentId)).output), { from: "child" })
})

test("a failing event insert rolls back the terminal transition and everything with it", opts, async () => {
  const { parentId, childRun } = await startInvoke()
  const event = (id: string, name: string) => ({ id, name, data: { childRunId: childRun.id }, timestamp: new Date() })
  const events: TerminalEvent[] = [
    { event: event(invokeResultEventId(childRun.id), INVOKE_RESULT_EVENT), runs: [], parentRunId: parentId },
    // The event itself inserts fine; its run violates the primary key
    { event: event(`${p}-lc`, RUN_COMPLETED_EVENT), runs: [{ ...childRun, eventId: `${p}-lc` }] },
  ]
  await assert.rejects(
    storage((s) => s.completeRun(childRun.id, ["pending"], { status: "completed", completedAt: Option.some(new Date()) }, events)),
  )

  const after = await get(childRun.id)
  assert.equal(after.status, "pending")
  assert.equal(Option.isNone(after.completedAt), true)
  assert.equal((await get(parentId)).status, "waiting")
  for (const e of events) assert.equal(await hasEvent(e.event.id), false)
})

test("only one of two concurrent transitions wins, and only it emits", opts, async () => {
  const { childRun } = await startInvoke()
  const results = await Promise.all(
    [1, 2].map((ms) => run(finishRun(childRun, ["pending"], { status: "cancelled" }, {}, new Date(Date.now() + ms)))),
  )
  assert.equal(results.filter((r) => r.transitioned).length, 1)
  assert.deepEqual(results.flatMap((r) => r.dispatched).map((r) => r.functionName), [onCancelled.name])
  const stored = await db.select().from(schema.events).where(sql`${schema.events.id} LIKE ${`lifecycle:${childRun.id}:%`}`)
  assert.equal(stored.length, 1)
})

/** Resolves once some backend of this database is blocked on a lock while running `pattern`. */
const waitForBlocked = async (pattern: string) => {
  const deadline = Date.now() + 10_000
  while (Date.now() < deadline) {
    const rows = await db.execute(
      sql`SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE ${pattern}`,
    )
    if (rows.length > 0) return
    await new Promise((r) => setTimeout(r, 10))
  }
  throw new Error(`nothing blocked on ${pattern}`)
}

test("a child finishing while its parent is parking does not lose the wake-up", opts, async () => {
  const { parentId, childRun } = await startInvoke()
  const parked = (await db.select().from(schema.runs).where(eq(schema.runs.id, parentId)))[0]!
  // Rewind the parent to "executing, about to park"
  await db.update(schema.runs).set({ status: "running", waitingFor: null }).where(eq(schema.runs.id, parentId))

  let finishing!: Promise<unknown>
  await db.transaction(async (tx) => {
    // The parent parks, but its write is not committed yet
    await tx.update(schema.runs).set({ status: "waiting", waitingFor: parked.waitingFor }).where(eq(schema.runs.id, parentId))
    finishing = run(finishRun(childRun, ["pending"], { status: "completed", output: "x" }))
    // Without the lock on the parent, the child would commit here having seen no waiting parent
    await waitForBlocked("%for update%")
    assert.equal((await get(childRun.id)).status, "pending")
  })
  await finishing
  assert.equal((await get(parentId)).status, "pending")
})

test("parents and children racing in parallel all finish", opts, async () => {
  const started = await Promise.all(Array.from({ length: 20 }, startInvoke))
  await Promise.all(
    started.map(async ({ parentId, childRun }) => {
      // Rewind so that the parent parks at the same time as the child finishes
      await storage((s) => s.updateRun(parentId, { status: "pending", waitingFor: Option.none() }))
      await Promise.all([run(executeRun(parentId)), run(executeRun(childRun.id))])
      assert.equal((await get(parentId)).status, "pending", "parent was not resumed")
      await run(executeRun(parentId))
      assert.equal((await get(parentId)).status, "completed")
    }),
  )
})

test("an output or error Postgres can't represent fails the run instead of looping", opts, async () => {
  const created = await run(dispatchEvent({ id: randomUUID(), name: `${p}.bad`, data: {}, timestamp: new Date() }))
  assert.equal(created.length, 2)
  for (const { runId, functionName } of created) {
    assert.equal((await run(executeRun(runId))).status, "failed", functionName)
    const failed = await get(runId)
    assert.equal(failed.status, "failed", functionName)
    assert.match(
      Option.getOrThrow(failed.error),
      functionName === badOutput.name ? /^RunOutputError: the output of "cr-bad-output" can't be stored: / : /^Error: ab$/,
    )
  }
})
