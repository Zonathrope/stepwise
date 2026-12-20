import { afterEach } from "vitest"
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http"
import type { AddressInfo } from "node:net"
import type { RunStatus } from "../src/index.js"

export interface FakeRun {
  functionName: string
  status: RunStatus
  output: unknown
  error: string | null
}

/**
 * A fake stepwise server: mutable runs, an SSE stream, and a request log. `state` is itself
 * "run-1"; `POST /api/events` triggers all of `runs`.
 */
const fakeServer = async (opts: { stream?: boolean; token?: string } = {}) => {
  const state = {
    functionName: "f",
    status: "pending" as RunStatus,
    output: null as unknown,
    error: null as string | null,
    runFetches: 0,
    streamsOpened: 0,
    sent: [] as unknown[],
    auth: [] as Array<string | undefined>,
  }
  const runs = new Map<string, FakeRun>([["run-1", state]])
  const streams = new Set<ServerResponse>()
  const handler = (req: IncomingMessage, res: ServerResponse) => {
    state.auth.push(req.headers.authorization)
    if (opts.token && req.headers.authorization !== `Bearer ${opts.token}`) {
      res.writeHead(401).end()
      return
    }
    if (req.url === "/api/stream") {
      if (opts.stream === false) {
        res.writeHead(404).end()
        return
      }
      res.writeHead(200, { "Content-Type": "text/event-stream" })
      res.write(`data: ${JSON.stringify({ type: "connected" })}\n\n`)
      state.streamsOpened++
      streams.add(res)
      req.on("close", () => streams.delete(res))
      return
    }
    if (req.url === "/api/events" && req.method === "POST") {
      let body = ""
      req.on("data", (chunk) => (body += chunk))
      req.on("end", () => {
        state.sent.push(JSON.parse(body))
        res.writeHead(201, { "Content-Type": "application/json" }).end(
          JSON.stringify({
            id: "evt-1",
            runs: [...runs].map(([runId, r]) => ({ runId, functionName: r.functionName })),
          }),
        )
      })
      return
    }
    const m = req.url?.match(/^\/api\/runs\/([^/]+)$/)
    if (m) {
      state.runFetches++
      const run = runs.get(m[1]!)
      if (!run) {
        res.writeHead(404, { "Content-Type": "application/json" }).end(JSON.stringify({ error: "Run not found" }))
        return
      }
      res.writeHead(200, { "Content-Type": "application/json" }).end(
        JSON.stringify({ id: m[1], functionName: run.functionName, eventId: "e", status: run.status, output: run.output, error: run.error, steps: [] }),
      )
      return
    }
    res.writeHead(404).end()
  }
  const server: Server = createServer(handler)
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r))
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`
  const push = (msg: unknown) => {
    for (const s of streams) s.write(`data: ${JSON.stringify(msg)}\n\n`)
  }
  const close = () =>
    new Promise<void>((r) => {
      for (const s of streams) s.destroy()
      server.closeAllConnections()
      server.close(() => r())
    })
  return { url, state, runs, push, close, streams }
}

const servers: Array<{ close: () => Promise<void> }> = []
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => s.close()))
})
export const start = async (opts?: Parameters<typeof fakeServer>[0]) => {
  const s = await fakeServer(opts)
  servers.push(s)
  return s
}
export const until = async (cond: () => boolean) => {
  for (let i = 0; i < 200 && !cond(); i++) await new Promise((r) => setTimeout(r, 5))
}
