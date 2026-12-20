import type { EventPayload, WaitingFor } from "./schema.js"

/**
 * Serialisable event filter: dotted paths mapped to the exact (JSON) values they must equal.
 * All entries must match. What the paths are relative to depends on where the filter is used:
 * `step.waitForEvent`'s `match` is rooted at `event.data`, a function's `if` at the event.
 */
export type EventFilter = Readonly<Record<string, unknown>>

const getPath = (value: unknown, path: string): unknown => {
  let current: unknown = value
  for (const key of path.split(".")) {
    if (typeof current !== "object" || current === null) return undefined
    current = (current as Record<string, unknown>)[key]
  }
  return current
}

/** JSON with sorted object keys: Postgres jsonb does not preserve key order, so it can't matter. */
const canonicalJson = (value: unknown): string | undefined =>
  JSON.stringify(value, (_key, v: unknown) =>
    typeof v === "object" && v !== null && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
      : v,
  )

const matchesFilter = (root: unknown, filter: EventFilter | undefined): boolean =>
  Object.entries(filter ?? {}).every(
    ([path, expected]) => canonicalJson(getPath(root, path)) === canonicalJson(expected),
  )

/** True if `event` satisfies a run's `waitingFor` filter (`match` paths are relative to `event.data`). */
export const eventMatchesWait = (event: EventPayload, waitingFor: WaitingFor): boolean =>
  event.name === waitingFor.event && matchesFilter(event.data, waitingFor.match)

/** True if `event` satisfies a function's `if` filter (paths are relative to the event: `data.x`). */
export const eventMatchesTrigger = (event: EventPayload, filter: EventFilter | undefined): boolean =>
  matchesFilter(event, filter)

/** Throws if a function's `if` filter could never work; used by `defineFunction` to fail fast. */
export const validateTriggerFilter = (functionName: string, filter: EventFilter | undefined): void => {
  if (filter === undefined) return
  if (typeof filter !== "object" || filter === null || Array.isArray(filter)) {
    throw new Error(`Function "${functionName}": "if" must be an object mapping dotted paths to expected values`)
  }
  for (const [path, expected] of Object.entries(filter)) {
    const segments = path.split(".")
    if (segments[0] !== "data" || segments.includes("")) {
      throw new Error(
        `Function "${functionName}": "if" path "${path}" must be a dotted path into the event starting with "data", like "data.userId"`,
      )
    }
    // undefined (e.g. a missing env var) would silently match every event lacking the field
    if (JSON.stringify(expected) === undefined) {
      throw new Error(`Function "${functionName}": "if" value for "${path}" must be JSON-serialisable`)
    }
  }
}
