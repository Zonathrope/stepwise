import { getRun, getRunLifecycleEvents } from "@/lib/api"
import { notFound } from "next/navigation"
import { revalidatePath } from "next/cache"
import { relativeTime, duration, absoluteTime } from "@/lib/utils"
import { statusBadge, statusDotColor, statusTextColor, stepTextColor } from "@/lib/status-styles"
import { Check, X, Pause, Loader, Minus, Circle, Clock } from "lucide-react"
import { LiveRefresh } from "@/components/live-refresh"

const SERVER_URL = process.env["SERVER_URL"] ?? process.env["NEXT_PUBLIC_SERVER_URL"] ?? "http://localhost:4000"

async function cancelRun(runId: string) {
  "use server"
  const token = process.env["STEPPER_DASHBOARD_TOKEN"]
  const headers: Record<string, string> = {}
  if (token) headers["Authorization"] = `Bearer ${token}`
  const res = await fetch(`${SERVER_URL}/api/runs/${runId}/cancel`, { method: "POST", headers })
  if (!res.ok) {
    const body = await res.json()
    throw new Error(body.error ?? "Failed to cancel run")
  }
  revalidatePath(`/runs/${runId}`)
}

async function retryRun(runId: string) {
  "use server"
  const token = process.env["STEPPER_DASHBOARD_TOKEN"]
  const headers: Record<string, string> = {}
  if (token) headers["Authorization"] = `Bearer ${token}`
  const res = await fetch(`${SERVER_URL}/api/runs/${runId}/retry`, { method: "POST", headers })
  if (!res.ok) {
    const body = await res.json()
    throw new Error(body.error ?? "Failed to retry run")
  }
  revalidatePath(`/runs/${runId}`)
}

export default async function RunDetailPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params
  const [run, lifecycleEvents] = await Promise.all([
    getRun(id).catch(() => null),
    getRunLifecycleEvents(id).catch(() => null),
  ])
  if (!run) notFound()

  const canCancel = run.status === "pending" || run.status === "retrying" || run.status === "waiting"
  const canRetry = run.status === "failed"
  const totalDuration = run.completedAt ? duration(run.startedAt, run.completedAt) : null

  return (
    <div className="max-w-3xl space-y-8">

      {/* Header */}
      <div>
        <a href="/runs" className="inline-flex items-center gap-1 text-xs text-zinc-500 hover:text-zinc-300 transition-colors mb-4">
          ← Runs
        </a>
        <div className="flex items-start justify-between gap-4">
          <div>
            <h1 className="text-xl font-semibold">{run.functionName}</h1>
            <div className="flex flex-wrap items-center gap-3 mt-2">
              <StatusBadge status={run.status} />
              <span className="text-zinc-500 text-sm" title={absoluteTime(run.startedAt)}>
                Started {relativeTime(run.startedAt)}
              </span>
              {totalDuration && (
                <span className="text-zinc-500 text-sm">· {totalDuration}</span>
              )}
              <LiveRefresh runIds={[run.id, ...(lifecycleEvents ?? []).flatMap((e) => e.runs.map((r) => r.id))]} />
            </div>
          </div>
          {canCancel && (
            <form action={cancelRun.bind(null, run.id)}>
              <button
                type="submit"
                className="flex-shrink-0 text-xs px-3 py-1.5 rounded-md border border-zinc-700 text-zinc-400 hover:border-red-800 hover:text-red-400 hover:bg-red-950/30 transition-colors"
              >
                Cancel
              </button>
            </form>
          )}
          {canRetry && (
            <form action={retryRun.bind(null, run.id)}>
              <button
                type="submit"
                className="flex-shrink-0 text-xs px-3 py-1.5 rounded-md border border-zinc-700 text-zinc-400 hover:border-indigo-700 hover:text-indigo-300 hover:bg-indigo-950/30 transition-colors"
              >
                Retry
              </button>
            </form>
          )}
        </div>

        {run.status === "retrying" && run.retryAfter && (
          <div className="mt-3 flex items-center gap-2 text-sm text-amber-400 bg-amber-950/30 border border-amber-900/50 rounded-lg px-3 py-2">
            <Clock size={14} />
            <span>Sleeping until {absoluteTime(run.retryAfter)}</span>
          </div>
        )}
        {run.error && (
          <div className="mt-3 bg-red-950/30 border border-red-900/50 rounded-lg p-3 text-sm text-red-300 font-mono">
            {run.error}
          </div>
        )}
      </div>

      {/* Run output */}
      {run.output !== null && run.output !== undefined && (
        <section className="border border-zinc-800 rounded-lg overflow-hidden">
          <div className="px-4 py-3 bg-zinc-900/50 border-b border-zinc-800">
            <h2 className="text-xs font-medium text-zinc-500 uppercase tracking-wide">Output</h2>
          </div>
          <pre className="p-4 text-xs text-zinc-300 overflow-x-auto font-mono leading-relaxed">
            {JSON.stringify(run.output, null, 2)}
          </pre>
        </section>
      )}

      {/* What a waiting run is parked on */}
      {run.status === "waiting" && run.waitingFor && (
        <section className="border border-sky-900/50 rounded-lg overflow-hidden">
          <div className="px-4 py-3 bg-sky-950/30 border-b border-sky-900/50">
            <h2 className="text-xs font-medium text-sky-300 uppercase tracking-wide">Waiting for event</h2>
          </div>
          <dl className="divide-y divide-zinc-800/60">
            <div className="flex items-center gap-6 px-4 py-2.5">
              <dt className="text-xs text-zinc-500 w-24 flex-shrink-0">Event</dt>
              <dd><code className="text-xs text-indigo-300 bg-indigo-950/50 px-1.5 py-0.5 rounded">{run.waitingFor.event}</code></dd>
            </div>
            <div className="flex items-start gap-6 px-4 py-2.5">
              <dt className="text-xs text-zinc-500 w-24 flex-shrink-0">Match</dt>
              <dd className="text-xs text-zinc-300 font-mono min-w-0">
                {run.waitingFor.match && Object.keys(run.waitingFor.match).length > 0 ? (
                  <pre className="overflow-x-auto">{JSON.stringify(run.waitingFor.match, null, 2)}</pre>
                ) : (
                  <span className="text-zinc-500">any event with this name</span>
                )}
              </dd>
            </div>
            <div className="flex items-center gap-6 px-4 py-2.5">
              <dt className="text-xs text-zinc-500 w-24 flex-shrink-0">Timeout</dt>
              <dd className="text-xs text-zinc-300">
                {run.waitingFor.timeoutAt ? (
                  <span>
                    {absoluteTime(run.waitingFor.timeoutAt)} ({relativeTime(run.waitingFor.timeoutAt)}), then{" "}
                    {run.waitingFor.onTimeout === "throw" ? "fails the step" : "resumes with null"}
                  </span>
                ) : (
                  <span className="text-zinc-500">none (waits indefinitely)</span>
                )}
              </dd>
            </div>
          </dl>
        </section>
      )}

      {/* Step timeline */}
      <section>
        <h2 className="text-xs font-medium text-zinc-500 uppercase tracking-wide mb-4">
          Steps · {run.steps.length}
        </h2>
        {run.steps.length === 0 ? (
          <p className="text-zinc-500 text-sm">No steps recorded yet.</p>
        ) : (
          <div className="relative">
            {/* Vertical connector line */}
            <div className="absolute left-[11px] top-4 bottom-4 w-px bg-zinc-800" />

            <div className="space-y-3">
              {run.steps.map((step, idx) => {
                const stepDuration = step.completedAt && step.startedAt
                  ? duration(step.startedAt, step.completedAt) : null
                const isSleep = step.name.includes("sleep") || step.name.includes("wait")

                return (
                  <div key={step.id} className="relative flex gap-4">
                    {/* Timeline dot */}
                    <div className={`relative z-10 flex-shrink-0 w-6 h-6 rounded-full border-2 flex items-center justify-center mt-2.5 ${stepDotStyle(step.status, isSleep)}`}>
                      <StepIcon status={step.status} isSleep={isSleep} />
                    </div>

                    {/* Step card */}
                    <div className="flex-1 bg-zinc-900 border border-zinc-800 rounded-lg p-4 min-w-0">
                      <div className="flex items-center gap-3">
                        <span className="font-medium text-sm text-zinc-100 flex-1 truncate">
                          {cleanStepName(step.name)}
                        </span>
                        {step.attempt > 1 && (
                          <span className="text-xs text-amber-400 bg-amber-950/40 border border-amber-800/50 px-2 py-0.5 rounded-full">
                            attempt {step.attempt}/{step.maxAttempts}
                          </span>
                        )}
                        {stepDuration && (
                          <span className="text-xs text-zinc-500 tabular-nums">{stepDuration}</span>
                        )}
                        <span className={`text-xs font-medium ${stepTextColor(step.status)}`}>
                          {step.status}
                        </span>
                      </div>

                      {step.error && (
                        <div className="mt-2 text-xs text-red-300 font-mono bg-red-950/30 border border-red-900/40 rounded p-2">
                          {step.error}
                        </div>
                      )}

                      {step.output !== null && step.output !== undefined && (
                        <details className="mt-2">
                          <summary className="text-xs text-zinc-500 hover:text-zinc-300 cursor-pointer select-none">
                            Output
                          </summary>
                          <pre className="mt-2 text-xs text-zinc-300 bg-zinc-800 rounded p-3 overflow-x-auto font-mono leading-relaxed">
                            {JSON.stringify(step.output, null, 2)}
                          </pre>
                        </details>
                      )}
                    </div>
                  </div>
                )
              })}
            </div>
          </div>
        )}
      </section>

      {/* Lifecycle events and the notifier runs they created */}
      {lifecycleEvents === null ? (
        <p className="text-sm text-red-400">Could not load this run&apos;s notifications.</p>
      ) : lifecycleEvents.length > 0 && (
        <section className="border border-zinc-800 rounded-lg overflow-hidden">
          <div className="px-4 py-3 bg-zinc-900/50 border-b border-zinc-800">
            <h2 className="text-xs font-medium text-zinc-500 uppercase tracking-wide">Notifications</h2>
          </div>
          <ul className="divide-y divide-zinc-800/60">
            {lifecycleEvents.map((event) => (
              <li key={event.id} className="px-4 py-3 space-y-2">
                <div className="flex items-center justify-between gap-4">
                  <a
                    href={`/events/${encodeURIComponent(event.id)}`}
                    className="text-xs text-indigo-300 bg-indigo-950/50 px-1.5 py-0.5 rounded font-mono hover:text-indigo-200 truncate"
                  >
                    {event.name}
                  </a>
                  <span className="text-xs text-zinc-500 tabular-nums flex-shrink-0" title={absoluteTime(event.timestamp)}>
                    {relativeTime(event.timestamp)}
                  </span>
                </div>
                <ul className="space-y-1.5">
                  {event.runs.map((r) => (
                    <li key={r.id}>
                      <div className="flex items-center gap-3 min-w-0">
                        <span className={`w-1.5 h-1.5 rounded-full flex-shrink-0 ${statusDotColor(r.status)}`} />
                        <a href={`/runs/${r.id}`} className="font-medium text-sm text-zinc-100 hover:text-indigo-300 truncate">
                          {r.functionName}
                        </a>
                        <span className={`text-xs ${statusTextColor(r.status)}`}>{r.status}</span>
                      </div>
                      {r.error && <p className="ml-[18px] mt-1 text-xs text-red-300 font-mono break-words">{r.error}</p>}
                    </li>
                  ))}
                </ul>
              </li>
            ))}
          </ul>
        </section>
      )}

      {/* Metadata */}
      <section className="border border-zinc-800 rounded-lg overflow-hidden">
        <div className="px-4 py-3 bg-zinc-900/50 border-b border-zinc-800">
          <h2 className="text-xs font-medium text-zinc-500 uppercase tracking-wide">Metadata</h2>
        </div>
        <dl className="divide-y divide-zinc-800/60">
          {([
            ["Run ID",   run.id],
            ["Event ID", run.eventId],
            ...(run.handlerVersion ? [["Version", run.handlerVersion]] : []),
            ["Started",  absoluteTime(run.startedAt)],
            ...(run.completedAt ? [["Completed", absoluteTime(run.completedAt)]] : []),
          ] as [string, string][]).map(([label, value]) => (
            <div key={label} className="flex items-center gap-6 px-4 py-2.5">
              <dt className="text-xs text-zinc-500 w-24 flex-shrink-0">{label}</dt>
              <dd className="text-xs text-zinc-300 font-mono break-all">{value}</dd>
            </div>
          ))}
        </dl>
      </section>
    </div>
  )
}

function StatusBadge({ status }: { status: string }) {
  return (
    <span className={`text-xs font-medium px-2.5 py-1 rounded-full border ${statusBadge(status)}`}>
      {status}
    </span>
  )
}

function stepDotStyle(status: string, isSleep: boolean) {
  if (isSleep && status === "completed") return "border-sky-600 bg-sky-950"
  switch (status) {
    case "completed": return "border-emerald-600 bg-emerald-950"
    case "running":   return "border-blue-600 bg-blue-950"
    case "failed":    return "border-red-600 bg-red-950"
    case "skipped":   return "border-zinc-700 bg-zinc-900"
    default:          return "border-zinc-700 bg-zinc-900"
  }
}

function StepIcon({ status, isSleep }: { status: string; isSleep: boolean }) {
  const size = 12
  if (isSleep && status === "completed") return <Pause size={size} className="text-sky-400" />
  switch (status) {
    case "completed": return <Check size={size} className="text-emerald-400" strokeWidth={2.5} />
    case "running":   return <Loader size={size} className="text-blue-400 animate-spin" />
    case "failed":    return <X size={size} className="text-red-400" strokeWidth={2.5} />
    case "skipped":   return <Minus size={size} className="text-zinc-500" />
    default:          return <Circle size={size} className="text-zinc-500" />
  }
}

function cleanStepName(name: string) {
  // Strip call index suffix "#0" from display
  return name.replace(/#\d+$/, "")
}
