#!/usr/bin/env bun
// (Re)build or catch up the recall-lite index from an OpenCode v2 database, opened read-only. Writes only the
// index file. Resumable and idempotent: each session is one index transaction, and a session is skipped when this
// script already read it at its current `time_updated` (the `backfilled` column, which the plugin never writes), so
// a catch-up run with nothing changed only reads the session list. Run with Bun under `nice`.
//
//   bun scripts/recall-backfill.ts --db PATH/opencode.db [--index PATH] [--rebuild] [--sleep-ms N]
//
// --sleep-ms N pauses N ms after each session it reads, leaving the live server gaps (5 adds ~2 min for 20,000).
import { Database, constants } from "bun:sqlite"
import { resolve } from "node:path"
import { applySession, defaultIndexPath, openIndex, resetSchema } from "../plugins/opencode-recall-lite/lib.ts"

export interface BackfillOptions {
  db: string
  index: string
  rebuild?: boolean
  sleepMs?: number
  log?: (line: string) => void
}

/**
 * A stored message in the shape `ctx.session.context` returns (row data plus id and type, parts as content), cut
 * down to what indexing reads, so a session with large tool outputs stays small in memory.
 */
export function hydrate(row: { id: string; type: string; data: string }, parts: unknown[] | undefined): any {
  const data = JSON.parse(row.data)
  const content = parts ? (Array.isArray(data.content) ? [...parts, ...data.content] : parts) : data.content
  return {
    id: row.id,
    type: row.type,
    text: data.text,
    status: data.status,
    summary: data.summary,
    time: data.time,
    content: Array.isArray(content) ? content.filter((part: any) => part?.type === "text" || (part?.type === "tool" && part.name === "compress")) : content,
  }
}

export async function backfill(options: BackfillOptions) {
  const log = options.log ?? ((line: string) => console.log(line))
  // Read-only. Each read lasts one session at most (no transaction across sessions), so the script cannot hold
  // back the live WAL checkpoint for long.
  const source = new Database(`file:${options.db}?mode=ro`, constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI)
  const index = await openIndex(options.index)
  if (options.rebuild) resetSchema(index, true)
  const started = performance.now()
  const sessions = source
    .query("SELECT id, title, parent_id, project_id, directory, agent, time_created, time_updated FROM session_v2 ORDER BY time_updated")
    .all() as any[]
  const indexed = index.query("SELECT backfilled FROM sessions WHERE id = ?")
  const mark = index.query("UPDATE sessions SET backfilled = ? WHERE id = ?")
  const messages = source.query("SELECT id, type, data FROM session_message WHERE session_id = ? ORDER BY seq")
  const parts = source.query("SELECT type, data FROM session_part WHERE session_id = ? AND message_id = ? ORDER BY ordinal")
  let done = 0
  let skipped = 0
  let rows = 0
  let bad = 0
  for (const session of sessions) {
    const current = indexed.get(session.id) as { backfilled: number } | null
    if (current && current.backfilled >= session.time_updated) {
      skipped++
      continue
    }
    const hydrated: any[] = []
    for (const row of messages.iterate(session.id) as Iterable<any>) {
      try {
        const own = row.type === "assistant" ? (parts.all(session.id, row.id) as any[]) : []
        hydrated.push(hydrate(row, own.length ? own.map((part) => ({ ...JSON.parse(part.data), type: part.type })) : undefined))
      } catch (error) {
        // One unreadable row is skipped (and retried by a later run if the session changes), never fatal.
        bad++
        log(`skipped message ${row.id} in ${session.id}: ${error instanceof Error ? error.message : String(error)}`)
      }
    }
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
    mark.run(session.time_updated, session.id)
    done++
    if (done % 500 === 0) log(`progress: ${done} updated, ${skipped} skipped, ${rows} rows, ${Math.round(performance.now() - started)} ms`)
    if (options.sleepMs) await Bun.sleep(options.sleepMs)
  }
  source.close()
  index.close()
  const result = { sessions: sessions.length, updated: done, skipped, rows, bad_messages: bad, ms: Math.round(performance.now() - started) }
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
  const index = value("--index") ?? defaultIndexPath({ OPENCODE_DB: resolve(db) })
  console.log(`source ${db} (read-only) -> index ${index}`)
  await backfill({ db, index, rebuild: args.includes("--rebuild"), sleepMs: Number(value("--sleep-ms") ?? 0) })
}
