import { Database } from "bun:sqlite"
import { afterAll, describe, expect, test } from "bun:test"
import plugin from "./index.ts"
import {
  applySession,
  clearLegacy,
  defaultIndexPath,
  deleteSession,
  ftsQuery,
  handleEvent,
  indexRows,
  MAX_QUERY_WORDS,
  MAX_ROW_BYTES,
  openIndex,
  recall,
  recallGet,
  validateRecallArgs,
} from "./lib.ts"
import { applyEvent, boundedJson, listSessions, sessionFromInfo, type SessionRecord } from "./session-index.ts"
import { makeMockCtx, removeScratch, scratchIndex, sessionInfo } from "./mock-ctx.ts"

afterAll(removeScratch)

let ids = 0
const user = (text: string, id = `msg_${++ids}`) => ({ id, type: "user", text, time: { created: { epochMillis: 1 } } })
const assistant = (text: string, extra: Record<string, unknown> = {}, id = `msg_${++ids}`) => ({
  id,
  type: "assistant",
  content: [{ type: "text", text }, { type: "tool", name: "shell", state: { status: "completed", input: { command: "ls" } } }],
  time: { created: { epochMillis: 2 }, completed: { epochMillis: 3 } },
  ...extra,
})
const compress = (entries: Array<{ summary: string }>, topic?: string, status = "completed") => ({
  id: `msg_${++ids}`,
  type: "assistant",
  content: [{ type: "tool", name: "compress", state: { status, input: { ...(topic ? { topic } : {}), content: entries } } }],
  time: { created: 4, completed: 5 },
})
const compaction = (summary: string, status = "completed") => ({ id: `msg_${++ids}`, type: "compaction", status, summary, time: { created: 6 } })
const record = (id: string, extra: Partial<SessionRecord> = {}): SessionRecord => ({
  id,
  title: `Session ${id}`,
  projectID: "proj_a",
  directory: "/tmp/project-a",
  created: 1_700_000_000_000,
  updated: 1_700_000_100_000,
  ...extra,
})
const count = (db: Database, sql: string, ...params: any[]) => (db.query(sql).get(...params) as any).n as number
const hitIDs = (db: Database, args: any) => JSON.parse(recall(db, args)).hits.map((hit: any) => hit.session_id)

describe("indexRows", () => {
  test("extracts each kind and ignores tools, reasoning and system notices", () => {
    expect(indexRows(user("hello"))).toEqual([{ kind: "user", text: "hello" }])
    expect(indexRows({ id: "m", type: "synthetic", text: "report" })).toEqual([{ kind: "synthetic", text: "report" }])
    expect(indexRows(assistant("hi"))).toEqual([{ kind: "assistant", text: "hi" }])
    expect(indexRows({ type: "system", text: "Instructions from AGENTS.md" })).toEqual([])
    expect(indexRows({ type: "assistant", content: [{ type: "reasoning", text: "x" }, { type: "tool", name: "read", state: { status: "completed" } }] })).toEqual([])
    expect(indexRows(compaction("the plan so far"))).toEqual([{ kind: "compaction", text: "the plan so far" }])
    expect(indexRows(compaction("partial", "running"))).toEqual([])
  })

  test("compress summaries: multi-entry, no topic, not completed, malformed", () => {
    expect(indexRows(compress([{ summary: "one" }, { summary: "two" }], "Topic"))).toEqual([
      { kind: "summary", text: "Topic: one" },
      { kind: "summary", text: "Topic: two" },
    ])
    expect(indexRows(compress([{ summary: "bare" }]))).toEqual([{ kind: "summary", text: "bare" }])
    expect(indexRows(compress([{ summary: "later" }], "T", "running"))).toEqual([])
    for (const bad of [null, 7, "x", {}, { type: "assistant", content: "x" }, { type: "assistant", content: [null, { type: "tool", name: "compress", state: { status: "completed", input: "oops" } }] }]) {
      expect(indexRows(bad)).toEqual([])
    }
    expect(indexRows(compress([{ summary: 5 } as any, {} as any, { summary: "ok" }]))).toEqual([{ kind: "summary", text: "ok" }])
  })

  test("clips a row to 64 KiB", () => {
    const [row] = indexRows(user("é".repeat(MAX_ROW_BYTES)))
    expect(Buffer.byteLength(row.text)).toBeLessThanOrEqual(MAX_ROW_BYTES + 3)
  })
})

describe("index updates", () => {
  test("refresh is exact: repeats, same and stale snapshots add nothing", async () => {
    const db = await openIndex(scratchIndex())
    const messages = [user("alpha"), assistant("beta"), user("gamma")]
    expect(applySession(db, record("ses_a"), messages)).toBe(3)
    expect(applySession(db, record("ses_a"), messages)).toBe(0)
    expect(applySession(db, record("ses_a"), messages.slice(0, 2))).toBe(0)
    expect(count(db, "SELECT count(*) AS n FROM doc")).toBe(4)
    expect(count(db, "SELECT n FROM sessions WHERE id = 'ses_a'")).toBe(3)
  })

  test("after a compaction the old rows stay and the new ones are added", async () => {
    const db = await openIndex(scratchIndex())
    const before = [user("prehistoric zebra detail"), assistant("ok"), user("more")]
    applySession(db, record("ses_c"), before)
    // context() now starts at the compaction and drops the messages it replaced.
    applySession(db, record("ses_c"), [compaction("compacted summary text"), user("after compaction")])
    expect(count(db, "SELECT count(*) AS n FROM doc WHERE rowid > 0")).toBe(6)
    expect(hitIDs(db, { query: "zebra" })).toEqual(["ses_c"])
    expect(JSON.parse(recall(db, { query: "compacted summary" })).hits[0].snippets[0]).toStartWith("[compaction]")
  })

  test("a late-completing compaction before seen messages is still indexed", async () => {
    const db = await openIndex(scratchIndex())
    const pending = compaction("not yet", "running")
    const after = user("next message")
    applySession(db, record("ses_l"), [pending, after])
    applySession(db, record("ses_l"), [{ ...pending, status: "completed", summary: "finished late summary" }, after])
    expect(hitIDs(db, { query: "finished late" })).toEqual(["ses_l"])
  })

  test("an incomplete final assistant message is skipped, then indexed once complete", async () => {
    const db = await openIndex(scratchIndex())
    const open = { ...assistant("half written words"), time: { created: 1 } }
    applySession(db, record("ses_i"), [user("q"), open])
    expect(hitIDs(db, { query: "half written" })).toEqual([])
    applySession(db, record("ses_i"), [user("q"), { ...open, text: "", content: [{ type: "text", text: "half written words, done" }], time: { created: 1, completed: 2 } }])
    expect(hitIDs(db, { query: "half written" })).toEqual(["ses_i"])
  })

  test("rename replaces the title row; delete removes the session's rows", async () => {
    const db = await openIndex(scratchIndex())
    applySession(db, record("ses_r", { title: "Old heading" }), [user("body")])
    await handleEvent(db, {} as any, { type: "session.renamed", data: { sessionID: "ses_r", title: "Shiny heading" } })
    expect(hitIDs(db, { query: "old" })).toEqual([])
    expect(hitIDs(db, { query: "shiny" })).toEqual(["ses_r"])
    expect(count(db, "SELECT count(*) AS n FROM doc WHERE kind = 'title'")).toBe(1)
    applySession(db, record("ses_keep"), [user("body")])
    deleteSession(db, "ses_r")
    expect(count(db, "SELECT count(*) AS n FROM sessions")).toBe(1)
    expect(count(db, "SELECT count(*) AS n FROM seen")).toBe(1)
    expect(count(db, "SELECT count(*) AS n FROM doc")).toBe(2)
  })
})

describe("recall", () => {
  test("searches more than 2,000 sessions", async () => {
    const db = await openIndex(scratchIndex())
    db.transaction(() => {
      for (let i = 0; i < 2100; i++) applySession(db, record(`ses_${i}`), [user(i === 0 ? "needle in the first" : `filler ${i}`, `m${i}`)])
    })()
    const result = JSON.parse(recall(db, { query: "needle" }))
    expect(result.indexed_sessions).toBe(2100)
    expect(result.hits.map((hit: any) => hit.session_id)).toEqual(["ses_0"])
  })

  test("a summary hit outranks an equal body hit", async () => {
    const db = await openIndex(scratchIndex())
    applySession(db, record("ses_body", { title: "x" }), [user("approved third-party connections")])
    applySession(db, record("ses_sum", { title: "y" }), [compress([{ summary: "approved third-party connections" }])])
    const hits = JSON.parse(recall(db, { query: "approved third-party" })).hits
    expect(hits.map((hit: any) => hit.session_id)).toEqual(["ses_sum", "ses_body"])
    expect(hits[0].snippets[0]).toStartWith("[summary]")
  })

  test("IDs, file names, session-ID and hash prefixes match", async () => {
    const db = await openIndex(scratchIndex())
    applySession(db, record("ses_k"), [user("Fixed ABC-123 in lib.ts for ses_0123abcd4567EXAMPLE0000 at 9fc9b212a0c4")])
    applySession(db, record("ses_o"), [user("KAN 2000 and other text")])
    for (const query of ["ABC-123", "lib.ts", "ses_0123a", "9fc9b2"]) expect(hitIDs(db, { query })[0]).toBe("ses_k")
  })

  test("FTS syntax in the query cannot raise an error", async () => {
    const db = await openIndex(scratchIndex())
    applySession(db, record("ses_q"), [user("plain words here")])
    for (const query of ['"', 'a"b', "AND", "NOT plain", "*", "plain*", "(x", "x)", "-", "col:plain", "NEAR(a b)", "^plain", "''", "é"]) {
      expect(() => recall(db, { query })).not.toThrow()
    }
    expect(hitIDs(db, { query: "NOT plain" })).toEqual(["ses_q"])
    expect(ftsQuery('a "b" cd')).toBe('"""b"""* OR "cd" OR """b"" cd"')
    expect(ftsQuery('the alerts with Slack')).toBe('"alerts"* OR "Slack"* OR "the alerts with Slack"')
    expect(ftsQuery('the')).toBe('"the"*')
  })

  test("a pasted 1,000-word query is cut to a bounded query and stays fast", async () => {
    const long = Array.from({ length: 1000 }, (_, i) => `word${i}`).join(" ")
    const match = ftsQuery(long)
    expect(match.split(" OR ")).toHaveLength(MAX_QUERY_WORDS)
    expect(match).not.toContain("word12")
    expect(ftsQuery("one two three four five six seven eight")).toContain('"one two three four five six seven eight"')
    expect(ftsQuery("one two three four five six seven eight nine")).not.toContain('"one two')
    const db = await openIndex(scratchIndex())
    db.transaction(() => {
      for (let i = 0; i < 300; i++) applySession(db, record(`ses_${i}`), [user(`word${i % 20} filler text ${"pad ".repeat(50)}`, `m${i}`)])
    })()
    const start = performance.now()
    expect(JSON.parse(recall(db, { query: long })).hits.length).toBeGreaterThan(0)
    await recallGet(db, { get: async () => undefined, context: async () => [] }, { session_id: "ses_3", query: long })
    expect(performance.now() - start).toBeLessThan(500)
  })

  test("days, directory and project filters", async () => {
    const db = await openIndex(scratchIndex())
    const now = 1_800_000_000_000
    applySession(db, record("ses_new", { updated: now - 86_400_000 }), [user("shared word")])
    applySession(db, record("ses_old", { updated: now - 40 * 86_400_000, directory: "/other", projectID: "proj_b" }), [user("shared word")])
    const ids = (args: any) => JSON.parse(recall(db, args, now)).hits.map((hit: any) => hit.session_id).sort()
    expect(ids({ query: "shared" })).toEqual(["ses_new", "ses_old"])
    expect(ids({ query: "shared", days: 30 })).toEqual(["ses_new"])
    expect(ids({ query: "shared", directory: "/other" })).toEqual(["ses_old"])
    expect(ids({ query: "shared", project: "proj_a" })).toEqual(["ses_new"])
  })

  test("validates arguments", () => {
    expect(() => validateRecallArgs({})).toThrow("query")
    expect(() => validateRecallArgs({ query: "a", limit: 99 })).toThrow("limit")
    expect(validateRecallArgs({ query: " dkim " })).toMatchObject({ query: "dkim", limit: 8 })
  })
})

describe("recall_get", () => {
  const api = (sessions: Record<string, any>, messages: Record<string, any[]>) => ({
    get: async ({ sessionID }: { sessionID: string }) => sessions[sessionID],
    context: async ({ sessionID }: { sessionID: string }) => messages[sessionID] ?? [],
  })

  test("repeated truncated windows restart both cursors and keep whole rows in chronological order", async () => {
    const db = await openIndex(scratchIndex())
    // Five 49-character lines and four newlines fit exactly.
    const rows = Array.from({ length: 11 }, (_, i) => (i === 5 ? "centre " : `row${i} `).padEnd(42, "x"))
    const source = api({ ses_repeat: sessionInfo("ses_repeat") }, { ses_repeat: rows.map((text) => user(text)) })
    const lines = rows.map((text) => `[user] ${text}`)
    for (const query of ["centre", undefined, "centre", "missing"]) {
      const result = JSON.parse(await recallGet(db, source, { session_id: "ses_repeat", max_chars: 249, query }))
      expect(result.transcript).toBe((query === "centre" ? lines.slice(3, 8) : lines.slice(-5)).join("\n"))
      expect(result.transcript_truncated).toBe(true)
    }
    const full = JSON.parse(await recallGet(db, source, { session_id: "ses_repeat", query: "centre" }))
    expect(full.transcript).toBe(lines.join("\n"))
    expect(full.transcript_truncated).toBe(false)
  })

  test("the ellipsis counts towards the character budget for a long tail", async () => {
    const source = api({ ses_tail: sessionInfo("ses_tail") }, { ses_tail: [user("x".repeat(300) + "end")] })
    const result = JSON.parse(await recallGet(await openIndex(scratchIndex()), source, { session_id: "ses_tail", max_chars: 200 }))
    expect(result.transcript).toBe("…" + "x".repeat(196) + "end")
    expect(result.transcript_truncated).toBe(true)
  })

  test("tail, query window, pre-compaction text and fallback", async () => {
    const db = await openIndex(scratchIndex())
    const early = Array.from({ length: 40 }, (_, i) => user(`early ${i} ${"pad ".repeat(40)}`))
    const messages: Record<string, any[]> = { ses_g: [...early, user("the unicorn decision was made"), ...early.map((m) => ({ ...m, id: m.id + "b" }))] }
    const sessions = { ses_g: sessionInfo("ses_g") }
    await recallGet(db, api(sessions, messages), { session_id: "ses_g" })
    // A compaction replaces everything in context(); the earlier rows stay in the index.
    messages.ses_g = [compaction("summary of it all"), { ...assistant("newest reply"), time: { created: 1, completed: 2 } }]
    const tail = JSON.parse(await recallGet(db, api(sessions, messages), { session_id: "ses_g", max_chars: 2000 }))
    expect(tail.transcript.endsWith("[assistant] newest reply")).toBe(true)
    expect(tail.transcript).not.toContain("[tool:")
    expect(tail.transcript_truncated).toBe(true)
    const around = JSON.parse(await recallGet(db, api(sessions, messages), { session_id: "ses_g", query: "unicorn", max_chars: 2000 }))
    expect(around.query_matched).toBe(true)
    expect(around.transcript).toContain("[user] the unicorn decision was made")
    expect(around.transcript).toContain("early 39")
    expect(around.transcript.length).toBeLessThanOrEqual(2000)
    const none = JSON.parse(await recallGet(db, api(sessions, messages), { session_id: "ses_g", query: "absentword", max_chars: 2000 }))
    expect(none.query_matched).toBe(false)
    expect(none.transcript).toEqual(tail.transcript)
    await expect(recallGet(db, api({}, {}), { session_id: "ses_missing" })).rejects.toThrow("session not found")
    // A match inside a row longer than max_chars comes back with the text around it, not the row's tail.
    messages.ses_g = [user(`${"lead ".repeat(3000)}the narwhal clause sits here ${"tail ".repeat(3000)}`)]
    const long = JSON.parse(await recallGet(db, api(sessions, messages), { session_id: "ses_g", query: "narwhal clause", max_chars: 2000 }))
    expect(long.query_matched).toBe(true)
    expect(long.transcript).toContain("the narwhal clause sits here")
    expect(long.transcript.length).toBeLessThanOrEqual(2000)
    expect(long.transcript_truncated).toBe(true)
    // Multi-byte text stays within the byte bound of the reply.
    messages.ses_g = [user("€".repeat(48 * 1024))]
    const wide = await recallGet(db, api(sessions, messages), { session_id: "ses_g", max_chars: 48 * 1024 })
    expect(Buffer.byteLength(wide)).toBeLessThanOrEqual(50 * 1024)
    expect(JSON.parse(wide).transcript_truncated).toBe(true)
  })
})

describe("setup", () => {
  test("an unopenable index path leaves both tools answering unavailable", async () => {
    const ctx = makeMockCtx({ options: { indexPath: "/dev/null/recall-index.db" } })
    const cleanup = await plugin.setup(ctx)
    for (const tool of ctx._tools) expect((await tool.execute({ query: "x", session_id: "ses_x" }, {})).content).toStartWith("recall index unavailable:")
    cleanup()
  })

  test("a schema version mismatch recreates the index", async () => {
    const path = scratchIndex()
    const db = await openIndex(path)
    applySession(db, record("ses_v"), [user("keep")])
    db.run("PRAGMA user_version = 99")
    db.close()
    const again = await openIndex(path)
    expect(count(again, "SELECT count(*) AS n FROM sessions")).toBe(0)
    expect((again.query("PRAGMA user_version").get() as any).user_version).toBe(1)
  })

  test("plugin indexes settled sessions from events, answers both tools and survives a reload", async () => {
    const ctx = makeMockCtx({
      sessions: { ses_a: sessionInfo("ses_a", { title: "Garmin build" }), ses_b: sessionInfo("ses_b", { title: "Mail", projectID: "proj_b", location: { directory: "/tmp/project-b" } }) },
      messages: { ses_a: [user("build the garmin mesh radio firmware"), assistant("compiled")], ses_b: [user("rotate dkim signer keys")] },
    })
    const cleanup = await plugin.setup(ctx)
    expect(ctx._tools.map((tool: any) => tool.name)).toEqual(["recall", "recall_get"])
    ctx.emit({ type: "session.created", created: 1, data: { sessionID: "ses_a", projectID: "proj_a", location: { directory: "/tmp/project-a" }, title: "Garmin build" } })
    ctx.emit({ type: "session.execution.succeeded", created: 2, data: { sessionID: "ses_a" } })
    ctx.emit({ type: "session.execution.succeeded", created: 4, data: { sessionID: "ses_b" } })
    await ctx.settle()
    const [recallTool, getTool] = ctx._tools
    const hits = JSON.parse((await recallTool.execute({ query: "dkim signer" }, {})).content)
    expect(hits.hits.map((hit: any) => hit.session_id)).toEqual(["ses_b"])
    expect(hits.hits[0].snippets[0]).toContain("dkim signer")
    expect(JSON.parse((await recallTool.execute({ query: "garmin", directory: "/tmp/project-b" }, {})).content).hits).toEqual([])
    const got = JSON.parse((await getTool.execute({ session_id: "ses_a" })).content)
    expect(got.session.title).toBe("Garmin build")
    expect(got.transcript).toBe("[user] build the garmin mesh radio firmware\n[assistant] compiled")
    const system: any[] = []
    ctx._hooks.context[0]({ system })
    ctx._hooks.context[0]({ system })
    expect(system).toHaveLength(1)
    expect(system[0].text).toContain("[recall-nudge]")
    expect(system[0].text).not.toContain("only covers")
    const rows = async () => {
      const db = new Database(ctx.options.indexPath as string, { readonly: true })
      const n = count(db, "SELECT count(*) AS n FROM doc")
      db.close()
      return n
    }
    const before = await rows()
    cleanup()
    // A hot reload: a fresh instance on the same file, sessions settling again, adds nothing.
    const reloaded = await plugin.setup(ctx)
    ctx.emit({ type: "session.execution.succeeded", created: 5, data: { sessionID: "ses_a" } })
    await ctx.settle()
    expect(await rows()).toBe(before)
    ctx.emit({ type: "session.deleted", created: 6, data: { sessionID: "ses_b" } })
    await ctx.settle()
    expect(JSON.parse((await ctx._tools[2].execute({ query: "dkim" }, {})).content).hits).toEqual([])
    reloaded()
  })

  test("nudge can be disabled by options", async () => {
    const ctx = makeMockCtx({ options: { nudge: false } })
    const cleanup = await plugin.setup(ctx)
    expect(ctx._hooks.context).toBeUndefined()
    cleanup()
  })
})

describe("legacy clear", () => {
  const seed = (ctx: ReturnType<typeof makeMockCtx>) => {
    for (let i = 0; i < 450; i++) ctx._store.set(`t:ses_${i}`, { text: "x" }), ctx._store.set(`s:ses_${i}`, { id: `ses_${i}` })
    ctx._store.set("meta", { started: 1 })
  }

  test("standalone removes t:, s: and meta; shared keeps opencode-meta's keys", async () => {
    const alone = makeMockCtx()
    seed(alone)
    expect(await clearLegacy(alone.storage, false, 0)).toBe(901)
    expect(alone._store.size).toBe(0)
    const shared = makeMockCtx()
    seed(shared)
    expect(await clearLegacy(shared.storage, true, 0)).toBe(450)
    expect([...shared._store.keys()].every((key) => !key.startsWith("t:"))).toBe(true)
    expect(shared._store.size).toBe(451)
  })

  test("runs only when the option is set", async () => {
    const ctx = makeMockCtx()
    seed(ctx)
    ;(await plugin.setup(ctx))()
    expect(ctx._store.size).toBe(901)
  })
})

describe("session-index", () => {
  test("converts Session.Info and applies created, renamed, settled and deleted events", async () => {
    expect(sessionFromInfo(sessionInfo("ses_1", { parentID: "ses_0" }))).toMatchObject({ id: "ses_1", parentID: "ses_0", directory: "/tmp/project-a", created: 1_700_000_000_000 })
    const ctx = makeMockCtx()
    const created = { type: "session.created", created: 5, data: { sessionID: "ses_1", projectID: "p", location: { directory: "/d" }, title: "t" } }
    await applyEvent(ctx.storage, created)
    await applyEvent(ctx.storage, created)
    await applyEvent(ctx.storage, { type: "session.renamed", created: 6, data: { sessionID: "ses_1", title: "renamed" } })
    let settled = ""
    await applyEvent(ctx.storage, { type: "session.execution.succeeded", created: 7, data: { sessionID: "ses_1" } }, { onSettled: async (id) => void (settled = id) })
    expect(settled).toBe("ses_1")
    expect(await listSessions(ctx.storage)).toEqual([{ id: "ses_1", projectID: "p", directory: "/d", title: "renamed", created: 5, updated: 7 }])
    await applyEvent(ctx.storage, { type: "session.deleted", created: 8, data: { sessionID: "ses_1" } })
    expect(await listSessions(ctx.storage)).toEqual([])
    expect(await applyEvent(ctx.storage, { type: "unrelated", data: {} })).toBe(false)
  })

  test("listSessions returns more than 2,000 records", async () => {
    const ctx = makeMockCtx()
    for (let i = 0; i < 2500; i++) ctx._store.set(`s:ses_${String(i).padStart(5, "0")}`, { id: `ses_${i}`, created: 0, updated: 0 })
    expect(await listSessions(ctx.storage)).toHaveLength(2500)
    expect(await listSessions(ctx.storage, 10)).toHaveLength(10)
  })

  test("bounds serialised output", () => {
    const big = { rows: Array.from({ length: 500 }, (_, i) => ({ i, text: "x".repeat(100) })) }
    const output = boundedJson(big, 4096)
    expect(Buffer.byteLength(output)).toBeLessThanOrEqual(4096)
    expect(JSON.parse(output).output_truncated).toBe(true)
  })
})

describe("defaultIndexPath", () => {
  test("sits beside an absolute OPENCODE_DB", () => {
    expect(defaultIndexPath({ OPENCODE_DB: "/data/oc/opencode.db", XDG_DATA_HOME: "/xdg" })).toBe("/data/oc/plugin/recall-index.db")
  })
  test("ignores a relative OPENCODE_DB and uses the default", () => {
    expect(defaultIndexPath({ OPENCODE_DB: "opencode.db", XDG_DATA_HOME: "/xdg" })).toBe("/xdg/opencode/plugin/recall-index.db")
  })
})
