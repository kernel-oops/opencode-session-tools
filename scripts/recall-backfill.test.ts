import { Database } from "bun:sqlite"
import { afterAll, expect, test } from "bun:test"
import { dirname, join } from "node:path"
import { applySession, openIndex, recall, recallGet } from "../plugins/opencode-recall-lite/lib.ts"
import { removeScratch, scratchIndex } from "../plugins/opencode-recall-lite/mock-ctx.ts"
import { mkdirSync } from "node:fs"
import { backfill } from "./recall-backfill.ts"

afterAll(removeScratch)

function scratchSource(index: string) {
  mkdirSync(dirname(index), { recursive: true })
  return join(dirname(index), "opencode.db")
}

// The stored layout the script reads: row data without id/type, assistant parts either inline or in session_part.
function fixture(path: string) {
  const db = new Database(path, { create: true })
  db.run("PRAGMA journal_mode = WAL")
  db.run(`CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT NOT NULL, parent_id TEXT, directory TEXT NOT NULL, title TEXT,
    agent TEXT, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL)`)
  db.run("CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL)")
  db.run("CREATE TABLE session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL, ordinal INTEGER NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL)")
  const session = db.query("INSERT INTO session_v2 VALUES (?, 'proj', NULL, '/work', ?, 'build', 1000, ?)")
  const message = db.query("INSERT INTO session_message VALUES (?, ?, ?, ?, ?)")
  const part = db.query("INSERT INTO session_part VALUES (?, ?, ?, ?, ?)")
  const done = { time: { created: 1, completed: 2 } }
  // A 2.4.1-style session: assistant content lives in session_part.
  session.run("ses_parts", "Parts session", 2000)
  message.run("m1", "ses_parts", "user", 1, JSON.stringify({ time: { created: 1 }, text: "please fix the walrus" }))
  message.run("m2", "ses_parts", "assistant", 2, JSON.stringify({ ...done, content: [] }))
  part.run("m2", "ses_parts", 0, "reasoning", JSON.stringify({ text: "secret thought" }))
  part.run("m2", "ses_parts", 1, "text", JSON.stringify({ text: "walrus fixed" }))
  part.run("m2", "ses_parts", 2, "tool", JSON.stringify({ name: "compress", state: { status: "completed", input: { topic: "Walrus", content: [{ summary: "walrus summary" }] } } }))
  message.run("m3", "ses_parts", "system", 3, JSON.stringify({ text: "Instructions from somewhere" }))
  // An older inline session that was core-compacted: everything stays in the table, the compaction comes later.
  session.run("ses_inline", "Inline session", 3000)
  message.run("i1", "ses_inline", "user", 1, JSON.stringify({ text: "before compaction platypus" }))
  message.run("i2", "ses_inline", "assistant", 2, JSON.stringify({ ...done, content: [{ type: "text", text: "inline reply" }, { type: "tool", name: "read", state: { status: "completed" } }] }))
  message.run("i3", "ses_inline", "compaction", 3, JSON.stringify({ status: "completed", summary: "compaction of the platypus work" }))
  message.run("i4", "ses_inline", "synthetic", 4, JSON.stringify({ text: "subagent report arrives" }))
  return db
}

test("backfill indexes the stored layout, reruns as a no-op and rebuilds", async () => {
  const index = scratchIndex()
  const source = scratchSource(index)
  fixture(source).close()
  const lines: string[] = []
  const first = await backfill({ db: source, index, log: (line) => lines.push(line) })
  expect(first).toMatchObject({ sessions: 2, updated: 2, skipped: 0, rows: 7 })
  expect(lines.at(-1)).toStartWith("done:")
  expect(await backfill({ db: source, index, log: () => {} })).toMatchObject({ updated: 0, skipped: 2, rows: 0 })

  const db = await openIndex(index)
  const kinds = db.query("SELECT kind FROM doc ORDER BY rowid").all().map((row: any) => row.kind)
  expect(kinds).toEqual(["title", "user", "assistant", "summary", "title", "user", "assistant", "compaction", "synthetic"])
  expect(JSON.parse(recall(db, { query: "walrus summary" })).hits[0]).toMatchObject({ session_id: "ses_parts", title: "Parts session", directory: "/work" })
  expect(JSON.parse(recall(db, { query: "secret thought" })).hits).toEqual([])
  const none = { get: async () => undefined, context: async () => [] }
  const got = JSON.parse(await recallGet(db, none, { session_id: "ses_inline", query: "platypus" }))
  expect(got.transcript).toContain("[user] before compaction platypus")

  // An update to one session is picked up; the other is skipped.
  const live = new Database(source)
  live.run("UPDATE session_v2 SET time_updated = 4000 WHERE id = 'ses_inline'")
  live.run(`INSERT INTO session_message VALUES ('i5', 'ses_inline', 'user', 5, '{"text":"late addition"}')`)
  live.close()
  expect(await backfill({ db: source, index, log: () => {} })).toMatchObject({ updated: 1, skipped: 1, rows: 1 })

  expect(await backfill({ db: source, index, rebuild: true, log: () => {} })).toMatchObject({ updated: 2, rows: 8 })
  expect((db.query("SELECT count(*) AS n FROM doc").get() as any).n).toBe(10)
  db.close()
})

test("the source database is opened read-only", async () => {
  const index = scratchIndex()
  const source = scratchSource(index)
  fixture(source).close()
  const { chmodSync } = await import("node:fs")
  chmodSync(source, 0o444)
  expect((await backfill({ db: source, index, log: () => {} })).updated).toBe(2)
})

test("a session the plugin refreshed first is still backfilled in full", async () => {
  const index = scratchIndex()
  const source = scratchSource(index)
  fixture(source).close()
  // The plugin saw only the post-compaction context, with a newer `updated` than the database row.
  const db = await openIndex(index)
  applySession(db, { id: "ses_inline", title: "Inline session", created: 1000, updated: 9_999_999 }, [
    { id: "i3", type: "compaction", status: "completed", summary: "compaction of the platypus work" },
    { id: "i4", type: "synthetic", text: "subagent report arrives" },
  ])
  db.query("UPDATE sessions SET updated = 9999999").run()
  expect(await backfill({ db: source, index, log: () => {} })).toMatchObject({ updated: 2, skipped: 0 })
  expect(JSON.parse(recall(db, { query: "platypus" })).hits[0].snippets.join(" ")).toContain("[user] before compaction platypus")
  expect((db.query("SELECT count(*) AS n FROM doc WHERE rowid >> 20 = (SELECT sid FROM sessions WHERE id = 'ses_inline')").get() as any).n).toBe(5)
  // A catch-up with nothing changed reads no session.
  expect(await backfill({ db: source, index, log: () => {} })).toMatchObject({ updated: 0, skipped: 2, rows: 0 })
  db.close()
})

test("an unparseable message row is skipped and logged, not fatal", async () => {
  const index = scratchIndex()
  const source = scratchSource(index)
  const live = fixture(source)
  live.run(`INSERT INTO session_message VALUES ('bad', 'ses_inline', 'user', 9, '{not json')`)
  live.close()
  const lines: string[] = []
  expect(await backfill({ db: source, index, log: (line) => lines.push(line) })).toMatchObject({ updated: 2, rows: 7, bad_messages: 1 })
  expect(lines.some((line) => line.startsWith("skipped message bad in ses_inline"))).toBe(true)
})
