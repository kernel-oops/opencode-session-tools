#!/usr/bin/env bun
// One-off (re)build of the recall-lite index from an OpenCode v2 database, opened read-only. Writes only the
// index file. Resumable and idempotent: each session is one index transaction, and sessions whose indexed
// `updated` is not older than the database's are skipped. Run with Bun under `ionice -c3 nice`.
//
//   bun scripts/recall-backfill.ts --db PATH/opencode.db [--index PATH] [--rebuild] [--sleep-ms N]
import { Database, constants } from "bun:sqlite"
import { applySession, defaultIndexPath, openIndex, resetSchema } from "../plugins/opencode-recall-lite/lib.ts"

export interface BackfillOptions {
  db: string
  index: string
  rebuild?: boolean
  sleepMs?: number
  log?: (line: string) => void
}

/** A stored message in the shape `ctx.session.context` returns: row data plus id and type, parts as content. */
export function hydrate(row: { id: string; type: string; data: string }, parts: unknown[] | undefined): any {
  const data = JSON.parse(row.data)
  const message = { ...data, id: row.id, type: row.type }
  if (parts) message.content = Array.isArray(data.content) ? [...parts, ...data.content] : parts
  return message
}

export async function backfill(options: BackfillOptions) {
  const log = options.log ?? ((line: string) => console.log(line))
  // Read-only and per-statement (autocommit) reads, so no long read transaction holds back the live WAL checkpoint.
  const source = new Database(`file:${options.db}?mode=ro`, constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI)
  const index = await openIndex(options.index)
  if (options.rebuild) resetSchema(index, true)
  const started = performance.now()
  const sessions = source
    .query("SELECT id, title, parent_id, project_id, directory, agent, time_created, time_updated FROM session_v2 ORDER BY time_updated")
    .all() as any[]
  const indexed = index.query("SELECT updated FROM sessions WHERE id = ?")
  const messages = source.query("SELECT id, type, data FROM session_message WHERE session_id = ? ORDER BY seq")
  const parts = source.query("SELECT message_id, type, data FROM session_part WHERE session_id = ? ORDER BY message_id, ordinal")
  let done = 0
  let skipped = 0
  let rows = 0
  for (const session of sessions) {
    const current = indexed.get(session.id) as { updated: number } | null
    if (current && current.updated >= session.time_updated) {
      skipped++
      continue
    }
    const byMessage = new Map<string, unknown[]>()
    for (const part of parts.all(session.id) as any[]) {
      const list = byMessage.get(part.message_id) ?? []
      list.push({ ...JSON.parse(part.data), type: part.type })
      byMessage.set(part.message_id, list)
    }
    const hydrated = (messages.all(session.id) as any[]).map((row) =>
      hydrate(row, row.type === "assistant" ? byMessage.get(row.id) : undefined),
    )
    rows += applySession(
      index,
      {
        id: session.id,
        title: session.title ?? undefined,
        parentID: session.parent_id ?? undefined,
        projectID: session.project_id ?? undefined,
        directory: session.directory ?? undefined,
        agent: session.agent ?? undefined,
        created: session.time_created,
        updated: session.time_updated,
      },
      hydrated,
    )
    done++
    if (done % 500 === 0) log(`progress: ${done} updated, ${skipped} skipped, ${rows} rows, ${Math.round(performance.now() - started)} ms`)
    if (options.sleepMs) await Bun.sleep(options.sleepMs)
  }
  source.close()
  index.close()
  const result = { sessions: sessions.length, updated: done, skipped, rows, ms: Math.round(performance.now() - started) }
  log(`done: ${JSON.stringify(result)}`)
  return result
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const value = (name: string) => {
    const at = args.indexOf(name)
    return at >= 0 ? args[at + 1] : undefined
  }
  const db = value("--db") ?? process.env.OPENCODE_DB
  if (!db || args.includes("--help")) {
    console.error("Usage: bun scripts/recall-backfill.ts --db PATH/opencode.db [--index PATH] [--rebuild] [--sleep-ms N]")
    process.exit(2)
  }
  const index = value("--index") ?? defaultIndexPath({ OPENCODE_DB: db })
  console.log(`source ${db} (read-only) -> index ${index}`)
  await backfill({ db, index, rebuild: args.includes("--rebuild"), sleepMs: Number(value("--sleep-ms") ?? 0) })
}
