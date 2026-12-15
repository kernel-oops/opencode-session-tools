import type { Database } from "bun:sqlite"
import { mkdirSync } from "node:fs"
import { homedir } from "node:os"
import { dirname, isAbsolute, join } from "node:path"
import {
  boundedJson,
  classifyEvent,
  META_KEY,
  millis,
  sanitise,
  sessionFromCreated,
  sessionFromInfo,
  subscribeEvents,
  type SessionRecord,
  type StorageLike,
} from "./session-index.ts"

export const SCHEMA_VERSION = 1
/** rowid = sid * ROWS_PER_SESSION + n; n = 0 is the title row. */
export const ROWS_PER_SESSION = 1_048_576
export const MAX_ROW_BYTES = 64 * 1024
export const MAX_OUTPUT_BYTES = 24 * 1024
export const DEFAULT_LIMIT = 8
export const MAX_LIMIT = 20
export const MAX_GET_BYTES = 48 * 1024
const CANDIDATE_ROWS = 500
export const MAX_QUERY_WORDS = 12
const MAX_PHRASE_WORDS = 8
const SNIPPETS_PER_HIT = 3
/** Title, summary, body. As a bm25() call: `rank MATCH` measured ~1.6x slower on a 360k-row index. */
const WEIGHTS = "bm25(doc, 8.0, 4.0, 1.0)"

export const NUDGE =
  "[recall-nudge] For finding, recovering, summarising or verifying historical conversation content, decisions, commands, prior fixes or session history, call `recall` first and drill into a hit with `recall_get`; do not guess from memory. Use `opencode_meta` for exact current session metadata, relations and statistics."

export interface SessionApiLike {
  get(input: { sessionID: string }): Promise<unknown>
  context(input: { sessionID: string }): Promise<unknown>
}

export type RowKind = "title" | "summary" | "compaction" | "user" | "assistant" | "synthetic"
export interface IndexRow {
  kind: RowKind
  text: string
}

function clipBytes(value: string, maxBytes: number): string {
  if (Buffer.byteLength(value) <= maxBytes) return value
  return `${Buffer.from(value).subarray(0, maxBytes).toString("utf8")}…`
}

const nonEmpty = (value: unknown): value is string => typeof value === "string" && value.trim().length > 0

/**
 * The rows one context message contributes: user, assistant and synthetic text, each completed compress call's
 * summaries and a completed core compaction's summary. Tool calls, reasoning and system notices give nothing.
 */
export function indexRows(message: any): IndexRow[] {
  if (!message || typeof message !== "object") return []
  const rows: IndexRow[] = []
  const add = (kind: RowKind, text: string) => rows.push({ kind, text: clipBytes(text, MAX_ROW_BYTES) })
  const type = message.type
  if ((type === "user" || type === "synthetic") && nonEmpty(message.text)) add(type, message.text)
  if (type === "compaction" && message.status === "completed" && nonEmpty(message.summary)) add("compaction", message.summary)
  if (type === "assistant" && Array.isArray(message.content)) {
    const text = message.content.filter((part: any) => part?.type === "text" && nonEmpty(part.text)).map((part: any) => part.text)
    if (text.length) add("assistant", text.join("\n"))
    for (const part of message.content) {
      if (part?.type !== "tool" || part.name !== "compress" || part.state?.status !== "completed") continue
      const input = part.state.input
      const topic = nonEmpty(input?.topic) ? `${input.topic}: ` : ""
      for (const entry of Array.isArray(input?.content) ? input.content : []) {
        if (nonEmpty(entry?.summary)) add("summary", topic + entry.summary)
      }
    }
  }
  return rows
}

export function defaultIndexPath(env = process.env): string {
  // A relative OPENCODE_DB would resolve against whatever the server's cwd is, so it is ignored.
  if (env.OPENCODE_DB && isAbsolute(env.OPENCODE_DB)) return join(dirname(env.OPENCODE_DB), "plugin", "recall-index.db")
  return join(env.XDG_DATA_HOME || join(homedir(), ".local", "share"), "opencode", "plugin", "recall-index.db")
}

/** Drop and recreate the tables in place (open handles stay valid). */
export function resetSchema(db: Database, force = false) {
  db.transaction(() => {
    // Re-checked inside the write lock: another instance may have just created it.
    if (!force && (db.query("PRAGMA user_version").get() as any).user_version === SCHEMA_VERSION) return
    db.run("DROP TABLE IF EXISTS doc")
    db.run("DROP TABLE IF EXISTS seen")
    db.run("DROP TABLE IF EXISTS sessions")
    db.run(`CREATE TABLE sessions (
      sid INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
      title TEXT, parent_id TEXT, project_id TEXT, directory TEXT, agent TEXT,
      created INTEGER NOT NULL, updated INTEGER NOT NULL, n INTEGER NOT NULL DEFAULT 0,
      backfilled INTEGER NOT NULL DEFAULT 0)`)
    db.run("CREATE INDEX sessions_updated ON sessions (updated)")
    db.run("CREATE TABLE seen (sid INTEGER NOT NULL, msg TEXT NOT NULL, PRIMARY KEY (sid, msg)) WITHOUT ROWID")
    db.run(`CREATE VIRTUAL TABLE doc USING fts5 (title, summary, body, kind UNINDEXED,
      tokenize = 'porter unicode61 remove_diacritics 2')`)
    db.run(`PRAGMA user_version = ${SCHEMA_VERSION}`)
  }).immediate()
}

/** Open (creating if needed) the index file. A missing or different schema version is recreated empty. */
export async function openIndex(path: string): Promise<Database> {
  const { Database } = await import("bun:sqlite")
  mkdirSync(dirname(path), { recursive: true })
  const db = new Database(path, { create: true })
  try {
    db.run("PRAGMA busy_timeout = 2000")
    db.run("PRAGMA journal_mode = WAL")
    db.run("PRAGMA synchronous = NORMAL")
    if ((db.query("PRAGMA user_version").get() as any).user_version !== SCHEMA_VERSION) resetSchema(db)
    return db
  } catch (error) {
    db.close()
    throw error
  }
}

const range = (sid: number) => [sid * ROWS_PER_SESSION, sid * ROWS_PER_SESSION + ROWS_PER_SESSION - 1] as const

function insertRow(db: Database, rowid: number, row: IndexRow) {
  const column = row.kind === "title" ? 0 : row.kind === "summary" || row.kind === "compaction" ? 1 : 2
  const values: (string | null)[] = [null, null, null]
  values[column] = row.text
  db.query("INSERT INTO doc (rowid, title, summary, body, kind) VALUES (?, ?, ?, ?, ?)").run(rowid, ...values, row.kind)
}

/** Insert or update the session row and its title row. Call inside a transaction. Returns the sid. */
function upsertSessionRow(db: Database, record: Partial<SessionRecord> & { id: string }): number {
  const existing = db.query("SELECT sid, title FROM sessions WHERE id = ?").get(record.id) as { sid: number; title: string | null } | null
  const now = Date.now()
  if (!existing) {
    db.query(
      "INSERT INTO sessions (id, title, parent_id, project_id, directory, agent, created, updated) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    ).run(record.id, record.title ?? null, record.parentID ?? null, record.projectID ?? null, record.directory ?? null, record.agent ?? null, record.created ?? now, record.updated ?? record.created ?? now)
  } else {
    db.query(
      `UPDATE sessions SET title = coalesce(?, title), parent_id = coalesce(?, parent_id), project_id = coalesce(?, project_id),
        directory = coalesce(?, directory), agent = coalesce(?, agent), updated = max(updated, ?) WHERE sid = ?`,
    ).run(record.title ?? null, record.parentID ?? null, record.projectID ?? null, record.directory ?? null, record.agent ?? null, record.updated ?? 0, existing.sid)
  }
  const sid = existing?.sid ?? (db.query("SELECT sid FROM sessions WHERE id = ?").get(record.id) as { sid: number }).sid
  if (record.title !== undefined && record.title !== existing?.title) {
    db.query("DELETE FROM doc WHERE rowid = ?").run(range(sid)[0])
    insertRow(db, range(sid)[0], { kind: "title", text: record.title })
  }
  return sid
}

/**
 * Index the messages of one session that are not yet in `seen`, in one synchronous write transaction (no await
 * inside, so writers in this process never interleave; `seen` makes repeats and stale snapshots write nothing).
 * Every message is checked, not just the tail, so one that completes late (a compaction) is still picked up. A final
 * assistant message that has not completed is skipped and not marked seen. Returns the number of rows added.
 */
export function applySession(db: Database, record: SessionRecord, messages: unknown[]): number {
  return db.transaction(() => {
    const sid = upsertSessionRow(db, record)
    let n = (db.query("SELECT n FROM sessions WHERE sid = ?").get(sid) as { n: number }).n
    const start = n
    const seen = db.query("SELECT 1 FROM seen WHERE sid = ? AND msg = ?")
    for (let index = 0; index < messages.length; index++) {
      const message = messages[index] as any
      const id = typeof message?.id === "string" ? message.id : undefined
      if (!id || seen.get(sid, id)) continue
      if (index === messages.length - 1 && message.type === "assistant" && millis(message.time?.completed) === undefined) continue
      const rows = indexRows(message)
      if (rows.length === 0) continue
      // shortcut: a session stops gaining rows past 2^20 (largest today ~37k messages); widen the rowid split then.
      if (n + rows.length >= ROWS_PER_SESSION) break
      for (const row of rows) insertRow(db, range(sid)[0] + ++n, row)
      db.query("INSERT INTO seen (sid, msg) VALUES (?, ?)").run(sid, id)
    }
    if (n !== start) db.query("UPDATE sessions SET n = ? WHERE sid = ?").run(n, sid)
    return n - start
  }).immediate()
}

export function deleteSession(db: Database, id: string) {
  db.transaction(() => {
    const row = db.query("SELECT sid FROM sessions WHERE id = ?").get(id) as { sid: number } | null
    if (!row) return
    db.query("DELETE FROM doc WHERE rowid BETWEEN ? AND ?").run(...range(row.sid))
    db.query("DELETE FROM seen WHERE sid = ?").run(row.sid)
    db.query("DELETE FROM sessions WHERE sid = ?").run(row.sid)
  }).immediate()
}

/** Bring one session up to date from the live session API. Returns false when the session is unknown. */
export async function refreshSession(db: Database, sessions: SessionApiLike, sessionID: string): Promise<boolean> {
  const record = sessionFromInfo(await sessions.get({ sessionID }).catch(() => undefined))
  if (!record) return false
  const context = await sessions.context({ sessionID }).catch(() => [])
  applySession(db, record, Array.isArray(context) ? context : [])
  return true
}

/** Apply one server event to the index. */
export async function handleEvent(db: Database, sessions: SessionApiLike, event: any): Promise<void> {
  const { kind, sessionID } = classifyEvent(event)
  if (!sessionID || kind === "other") return
  if (kind === "created") {
    const record = sessionFromCreated(event)
    if (record) db.transaction(() => upsertSessionRow(db, record)).immediate()
  } else if (kind === "renamed") {
    if (typeof event.data?.title === "string") db.transaction(() => upsertSessionRow(db, { id: sessionID, title: event.data.title })).immediate()
  } else if (kind === "deleted") deleteSession(db, sessionID)
  else await refreshSession(db, sessions, sessionID)
}

export interface RecallArgs {
  query: string
  directory?: string
  project?: string
  days?: number
  limit?: number
}

export interface RecallHit {
  session_id: string
  title?: string
  directory?: string
  project_id?: string
  parent_id?: string
  agent?: string
  updated: string
  score: number
  snippets: string[]
}

const quote = (value: string) => `"${value.replace(/"/g, '""')}"`

// Words in nearly every row: as separate OR clauses they make each query score most of the index (~10x slower at
// 400k rows) for almost no BM25 weight. A short query keeps them in its whole-query phrase.
const STOPWORDS = new Set(
  "a an and are as at be but by can do for from has have he i if in is it its no not of on or our she so than that the their them then there these they this to was we were what when which who will with you your".split(" "),
)

/** Searchable words: 2+ characters with a letter or digit, deduplicated, at most MAX_QUERY_WORDS. */
function words(query: string): string[] {
  const all = query.split(/\s+/).filter((word) => word.length > 1 && /[\p{L}\p{N}]/u.test(word))
  return Array.from(new Set(all)).slice(0, MAX_QUERY_WORDS)
}

/** The words searched on their own: stopwords dropped unless that is all there is. */
export function queryWords(query: string): string[] {
  const all = words(query)
  const content = all.filter((word) => !STOPWORDS.has(word.toLowerCase()))
  return content.length ? content : all
}

/**
 * An FTS5 query from free text: every word is quoted (so nothing typed is FTS syntax), words of 3+ characters
 * are prefix matches, and a short query is also added as a phrase; any clause may match. Long queries are cut to
 * their first MAX_QUERY_WORDS words: each clause scores every row it matches, so a pasted paragraph would stall the
 * server's event loop for seconds. Empty when nothing is searchable.
 */
export function ftsQuery(query: string): string {
  const clauses = queryWords(query).map((word) => (word.length >= 3 ? `${quote(word)}*` : quote(word)))
  const all = query.split(/\s+/).filter((word) => word.length > 1 && /[\p{L}\p{N}]/u.test(word))
  if (all.length > 1 && all.length <= MAX_PHRASE_WORDS) clauses.push(quote(all.join(" ")))
  return clauses.join(" OR ")
}

const oneLine = (value: string) => value.replace(/\s+/g, " ").trim()

/**
 * About `width` characters of `flat` around the first occurrence of the query, else of its longest word; undefined
 * when neither occurs (a stemmed match).
 */
function excerpt(flat: string, query: string, width: number): string | undefined {
  const lower = flat.toLowerCase()
  const needles = [query.toLowerCase(), ...queryWords(query).map((word) => word.toLowerCase()).sort((a, b) => b.length - a.length)]
  for (const needle of needles) {
    const at = lower.indexOf(needle)
    if (at < 0) continue
    const start = Math.max(0, Math.min(at - Math.floor((width - needle.length) / 2), flat.length - width))
    const end = Math.min(flat.length, start + width)
    return `${start > 0 ? "…" : ""}${flat.slice(start, end)}${end < flat.length ? "…" : ""}`
  }
  return undefined
}

/** About 160 characters of a row around the query, else its start. */
export function snippetOf(text: string, query: string): string {
  const flat = oneLine(text)
  return excerpt(flat, query, 160) ?? (flat.length > 160 ? `${flat.slice(0, 160)}…` : flat)
}

export function validateRecallArgs(args: unknown): RecallArgs {
  const input = (args ?? {}) as Record<string, unknown>
  if (typeof input.query !== "string" || input.query.trim().length === 0) throw new Error("query must be a non-empty string")
  for (const key of ["directory", "project"] as const) {
    if (input[key] !== undefined && (typeof input[key] !== "string" || (input[key] as string).length === 0)) {
      throw new Error(`${key} must be a non-empty string`)
    }
  }
  if (input.limit !== undefined && (!Number.isInteger(input.limit) || (input.limit as number) < 1 || (input.limit as number) > MAX_LIMIT)) {
    throw new Error(`limit must be an integer from 1 to ${MAX_LIMIT}`)
  }
  if (input.days !== undefined && (!Number.isInteger(input.days) || (input.days as number) < 1 || (input.days as number) > 3650)) {
    throw new Error("days must be an integer from 1 to 3650")
  }
  return {
    query: input.query.trim(),
    directory: input.directory as string | undefined,
    project: input.project as string | undefined,
    days: input.days as number | undefined,
    limit: (input.limit as number | undefined) ?? DEFAULT_LIMIT,
  }
}

export function recall(db: Database, rawArgs: unknown, now = Date.now()): string {
  const args = validateRecallArgs(rawArgs)
  const match = ftsQuery(args.query)
  const filters: string[] = []
  const params: (string | number)[] = [match]
  if (args.directory) filters.push("s.directory = ?"), params.push(args.directory)
  if (args.project) filters.push("s.project_id = ?"), params.push(args.project)
  if (args.days) filters.push("s.updated >= ?"), params.push(now - args.days * 86_400_000)
  // bm25() cannot run under GROUP BY, so take the best rows and group by session here. Snippets are cut in
  // JavaScript from the few rows shown: snippet() re-runs the prefix query per row, ~50 ms each at 400k rows.
  const rows = match
    ? (db
        .query(
          `SELECT doc.rowid AS rowid, ${WEIGHTS} AS bm, s.id, s.title, s.directory, s.project_id, s.parent_id, s.agent, s.updated
           FROM doc JOIN sessions s ON s.sid = (doc.rowid >> 20)
           WHERE doc MATCH ? ${filters.map((filter) => `AND ${filter}`).join(" ")}
           ORDER BY bm LIMIT ${CANDIDATE_ROWS}`,
        )
        .all(...params) as any[])
    : []
  const hits = new Map<string, RecallHit & { rowids: number[] }>()
  for (const row of rows) {
    const hit = hits.get(row.id)
    if (hit) {
      if (hit.rowids.length < SNIPPETS_PER_HIT) hit.rowids.push(row.rowid)
      continue
    }
    hits.set(row.id, {
      session_id: row.id,
      title: row.title ?? undefined,
      directory: row.directory ?? undefined,
      project_id: row.project_id ?? undefined,
      parent_id: row.parent_id ?? undefined,
      agent: row.agent ?? undefined,
      updated: new Date(row.updated).toISOString(),
      score: Math.round(-row.bm * 1000) / 1000,
      snippets: [],
      rowids: [row.rowid],
    })
  }
  const ranked = [...hits.values()].sort((a, b) => b.score - a.score || b.updated.localeCompare(a.updated))
  const shown = ranked.slice(0, args.limit)
  const text = db.query("SELECT kind, coalesce(title, summary, body, '') AS text FROM doc WHERE rowid = ?")
  for (const hit of shown) {
    for (const rowid of hit.rowids) {
      const row = text.get(rowid) as { kind: string; text: string } | null
      if (row) hit.snippets.push(`[${row.kind}] ${snippetOf(row.text, args.query)}`)
    }
  }
  return boundedJson(
    {
      query: args.query,
      indexed_sessions: (db.query("SELECT count(*) AS n FROM sessions").get() as { n: number }).n,
      hits: shown.map(({ rowids: _, ...hit }) => hit),
      truncated: ranked.length > args.limit,
      note: "Drill into a hit with recall_get (pass query to see the matching part).",
    },
    MAX_OUTPUT_BYTES,
  )
}

export interface RecallGetArgs {
  session_id: string
  max_chars?: number
  query?: string
}

export function validateGetArgs(args: unknown): RecallGetArgs {
  const input = (args ?? {}) as Record<string, unknown>
  if (typeof input.session_id !== "string" || input.session_id.length === 0) throw new Error("session_id must be a non-empty string")
  if (
    input.max_chars !== undefined &&
    (!Number.isInteger(input.max_chars) || (input.max_chars as number) < 200 || (input.max_chars as number) > MAX_GET_BYTES)
  ) {
    throw new Error(`max_chars must be an integer from 200 to ${MAX_GET_BYTES}`)
  }
  if (input.query !== undefined && (typeof input.query !== "string" || input.query.trim().length === 0)) throw new Error("query must be a non-empty string")
  return { session_id: input.session_id, max_chars: (input.max_chars as number | undefined) ?? 12_000, query: (input.query as string | undefined)?.trim() }
}

/**
 * The transcript around one row: that row, then rows either side (alternating, nearest first) while they fit in
 * maxChars. Always at least the centre row. Returns the lines oldest first and whether anything was left out.
 */
function window(db: Database, sid: number, centre: number, maxChars: number): { lines: string[]; truncated: boolean } {
  const [lo, hi] = range(sid)
  const line = (row: any) => `[${row.kind}] ${oneLine(row.summary ?? row.body ?? "")}`
  const columns = "SELECT rowid, kind, summary, body FROM doc"
  const centreRow = db.query(`${columns} WHERE rowid = ?`).get(centre)
  // Bun leaves a partially consumed iterator's cached statement busy even after return(). Finalise both on exit.
  using olderRows = db.prepare(`${columns} WHERE rowid > ? AND rowid < ? ORDER BY rowid DESC`)
  using newerRows = db.prepare(`${columns} WHERE rowid > ? AND rowid <= ? ORDER BY rowid`)
  const before = olderRows.iterate(lo, centre)[Symbol.iterator]()
  const after = newerRows.iterate(centre, hi)[Symbol.iterator]()
  const older: string[] = []
  const newer: string[] = []
  let used = centreRow ? line(centreRow).length : 0
  let truncated = false
  const open = [true, true]
  while (open[0] || open[1]) {
    for (const side of [0, 1]) {
      if (!open[side]) continue
      const next = (side === 0 ? before : after).next()
      if (next.done) {
        open[side] = false
        continue
      }
      const text = line(next.value)
      if (used + text.length + 1 > maxChars) {
        open[side] = false
        truncated = true
        continue
      }
      used += text.length + 1
      ;(side === 0 ? older : newer).push(text)
    }
  }
  return { lines: [...older.reverse(), ...(centreRow ? [line(centreRow)] : []), ...newer], truncated }
}

export async function recallGet(db: Database, sessions: SessionApiLike, rawArgs: unknown): Promise<string> {
  const args = validateGetArgs(rawArgs)
  await refreshSession(db, sessions, args.session_id).catch(() => false)
  const record = db.query("SELECT * FROM sessions WHERE id = ?").get(args.session_id) as any
  if (!record) throw new Error(`session not found: ${args.session_id}`)
  const [lo, hi] = range(record.sid)
  const match = args.query ? ftsQuery(args.query) : ""
  const best = match
    ? (db.query(`SELECT rowid, ${WEIGHTS} AS bm FROM doc WHERE doc MATCH ? AND rowid > ? AND rowid <= ? ORDER BY bm LIMIT 1`).get(match, lo, hi) as { rowid: number } | null)
    : null
  const newest = db.query("SELECT max(rowid) AS rowid FROM doc WHERE rowid > ? AND rowid <= ?").get(lo, hi) as { rowid: number | null }
  const centre = best?.rowid ?? newest.rowid
  const { lines, truncated } = centre ? window(db, record.sid, centre, args.max_chars!) : { lines: [], truncated: false }
  const text = lines.join("\n")
  const session = sanitise({
    id: record.id,
    title: record.title ?? undefined,
    directory: record.directory ?? undefined,
    project_id: record.project_id ?? undefined,
    parent_id: record.parent_id ?? undefined,
    agent: record.agent ?? undefined,
    created: new Date(record.created).toISOString(),
    updated: new Date(record.updated).toISOString(),
  })
  // Not boundedJson: it clips every string to its first 8 KiB. Text longer than max_chars (a long centre row) is cut
  // around the match when there is one, else from its start to keep the newest text, allowing for the ellipsis. Multi-byte
  // text is then trimmed to the byte bound.
  const render = (transcript: string) =>
    JSON.stringify(
      { session, ...(args.query ? { query_matched: Boolean(best) } : {}), transcript, transcript_truncated: truncated || transcript !== text },
      null,
      2,
    )
  const clipped =
    text.length <= args.max_chars!
      ? text
      : ((best && excerpt(text, args.query!, args.max_chars! - 2)) ?? `…${text.slice(1 - args.max_chars!)}`)
  let output = render(clipped)
  const excess = Buffer.byteLength(output) - (MAX_GET_BYTES + 2048)
  // Each dropped character removes at least one output byte; +4 also covers re-adding the 3-byte ellipsis.
  if (excess > 0) output = render(`…${clipped.slice(excess + 4)}`)
  return output
}

export const RECALL_INPUT = {
  type: "object",
  properties: {
    query: { type: "string", description: "Words or a phrase to search for in session titles, transcripts and summaries." },
    directory: { type: "string", description: "Only sessions whose location directory equals this absolute path." },
    project: { type: "string", description: "Only sessions with this project ID." },
    days: { type: "integer", minimum: 1, maximum: 3650, description: "Only sessions updated within this many days." },
    limit: { type: "integer", minimum: 1, maximum: MAX_LIMIT, description: `Maximum hits (default ${DEFAULT_LIMIT}).` },
  },
  required: ["query"],
  additionalProperties: false,
} as const

export const RECALL_GET_INPUT = {
  type: "object",
  properties: {
    session_id: { type: "string", description: "Session ID from a recall hit." },
    max_chars: { type: "integer", minimum: 200, maximum: MAX_GET_BYTES, description: "Transcript size (default 12000)." },
    query: { type: "string", description: "Return the part of the transcript around the best match for these words instead of the newest part." },
  },
  required: ["session_id"],
  additionalProperties: false,
} as const

export interface RecallPluginOptions {
  nudge?: boolean
  debug?: boolean
  /** Absolute path of the index file; default beside $OPENCODE_DB, in plugin/recall-index.db. */
  indexPath?: string
  /** Remove the 0.2 KV index from this plugin's storage. */
  clearLegacy?: boolean
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

/**
 * shortcut: one-off removal of the 0.2 KV index (t:, s:, meta keys) in paced pages; delete in the next release.
 * `shared` (the combined npm entry) keeps s: and meta, which opencode-meta owns there. The meta key goes last,
 * so an interrupted run resumes.
 */
export async function clearLegacy(storage: StorageLike, shared = false, pauseMs = 100): Promise<number> {
  let removed = 0
  for (const prefix of shared ? ["t:"] : ["t:", "s:"]) {
    for (;;) {
      const page = await storage.scan({ prefix, limit: 200 })
      if (page.entries.length === 0) break
      for (const entry of page.entries) await storage.remove(entry.key)
      removed += page.entries.length
      await sleep(pauseMs)
    }
  }
  if (!shared && (await storage.get(META_KEY)) !== undefined) {
    await storage.remove(META_KEY)
    removed += 1
  }
  return removed
}

/** Wire the index, tools and nudge onto a v2 plugin context. Returns the cleanup function. */
export async function setupRecall(ctx: any, setup: { shared?: boolean } = {}): Promise<() => void> {
  const options = (ctx.options ?? {}) as RecallPluginOptions
  const sessions = ctx.session as SessionApiLike
  const log = (message: string, extra?: unknown) => {
    if (options.debug) console.error(`[opencode-recall-lite] ${message}`, extra ?? "")
  }
  let db: Database | undefined
  let unavailable = ""
  try {
    db = await openIndex(options.indexPath ?? defaultIndexPath())
  } catch (error) {
    unavailable = `recall index unavailable: ${error instanceof Error ? error.message : String(error)}`
    console.error(`[opencode-recall-lite] ${unavailable}`)
  }
  const stop = db
    ? subscribeEvents(ctx.event, (event) => handleEvent(db!, sessions, event), (error) => log("index error", error))
    : () => {}
  if (options.clearLegacy) {
    // One run per server process, however many location instances load.
    const global = globalThis as { __recallLegacyClear?: Promise<unknown> }
    global.__recallLegacyClear ??= clearLegacy(ctx.storage as StorageLike, setup.shared)
      .then((removed) => console.error(`[opencode-recall-lite] legacy index cleared: ${removed} keys`))
      .catch((error) => {
        global.__recallLegacyClear = undefined
        console.error("[opencode-recall-lite] legacy clear failed", error)
      })
  }
  await ctx.tool.transform((editor: any) => {
    editor.add({
      name: "recall",
      description:
        "Search all OpenCode sessions on this server (titles, transcripts, and compress and compaction summaries) for words or a phrase. Returns ranked hits with snippets; drill into one with recall_get.",
      input: RECALL_INPUT,
      options: { codemode: false },
      execute: async (input: unknown, context: any) => {
        if (!db) return { content: unavailable }
        if (context?.sessionID) await refreshSession(db, sessions, context.sessionID).catch(() => false)
        return { content: recall(db, input) }
      },
    })
    editor.add({
      name: "recall_get",
      description:
        "Return the bounded transcript and metadata of one session by ID: its newest part, or with query the part around the best match.",
      input: RECALL_GET_INPUT,
      options: { codemode: false },
      execute: async (input: unknown) => ({ content: db ? await recallGet(db, sessions, input) : unavailable }),
    })
    log("tools registered", editor.list?.().map((tool: any) => tool.id))
  })
  if (options.nudge !== false) {
    await ctx.session.hook("context", (event: any) => {
      const system = event.system as Array<{ type: string; text?: string }>
      if (system.some((part) => typeof part.text === "string" && part.text.includes("[recall-nudge]"))) return
      system.push({ type: "text", text: NUDGE })
    })
  }
  return () => {
    stop()
    db?.close()
  }
}
