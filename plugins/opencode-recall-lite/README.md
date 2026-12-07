# opencode-recall-lite (OpenCode v2 plugin)

A small replacement for [opencode-session-recall](https://github.com/rmk40/opencode-session-recall) by maelos (MIT), which has no OpenCode v2 release. The idea, the `recall` / `recall_get` tool names and the `[recall-nudge]` reminder come from that plugin; this is an independent, much smaller reimplementation on the v2 plugin API and shares no code with it. It keeps the two behaviours the workflow relies on: a `recall` tool that searches previously seen sessions across projects, and a `[recall-nudge]` system-prompt reminder to search history before answering questions about it.

## Tools

- `recall` — `query` (required), optional `directory`, `project`, `days`, `limit` (≤ 20). BM25 search over all history: session titles (weight 8), compress and compaction summaries (4) and transcript text (1). Returns ranked sessions with up to three labelled snippets each (`[title]`, `[summary]`, `[compaction]`, `[user]`, `[assistant]`, `[synthetic]`).
- `recall_get` — `session_id`, optional `max_chars` (≤ 49 152) and `query`. Refreshes that session, then returns its metadata and the newest part of its indexed transcript, or with `query` the part around the best match in that session. History from before a core compaction is included.

Both tools are registered with `codemode: false` so the model sees them directly rather than only through the `execute` codemode tool.

## How it indexes

The index is the plugin's own SQLite file with an FTS5 table (`porter unicode61` tokeniser), separate from the OpenCode database, disposable and rebuildable. It needs Bun's `bun:sqlite` (the OpenCode server runs on Bun). Default path: `plugin/recall-index.db` beside `$OPENCODE_DB` (when it is an absolute path), else `$XDG_DATA_HOME/opencode/plugin/recall-index.db`; set `"options": { "indexPath": "..." }` to choose. If the file cannot be opened, both tools answer `recall index unavailable: <reason>` and nothing else is affected.

- `session.created`, `session.renamed` and `session.deleted` events maintain the session row and its title row.
- `session.execution.succeeded|failed|interrupted` events refresh the session: `ctx.session.get` and `ctx.session.context`, then one write transaction adds rows for every message not yet indexed (tracked exactly by message ID, so repeats and the several per-location plugin instances never duplicate rows). An unfinished final assistant message waits for the next refresh. `recall` also refreshes the calling session, and `recall_get` its target.
- Rows are append-only. A KCP compress adds summary rows; a core compaction adds its summary and the rows of the messages it replaced stay.
- Indexed: titles, user, assistant text and synthetic messages (subagent reports, cross-session messages), compress summaries and compaction summaries, each clipped to 64 KiB. Not indexed: tool calls and output, reasoning and system notices.

**History.** Live events only cover new activity, and `ctx.session.context` cannot see text from before a compaction, so existing history is loaded once with `scripts/recall-backfill.ts`. It opens the OpenCode database read-only and writes only the index file. A rerun only reads sessions that changed since it last read them (it keeps its own mark, so plugin refreshes do not hide a session from it); with nothing changed it finishes in milliseconds, so it can run as a periodic catch-up. That catch-up also picks up text a long turn compacted away before the plugin's next refresh. `--rebuild` empties the index first, and `--sleep-ms N` pauses N ms after each session read, to leave a busy server gaps. A message row that cannot be parsed is skipped and logged.

```bash
nice bun scripts/recall-backfill.ts --db ~/.local/share/opencode/opencode.db [--index PATH] [--rebuild] [--sleep-ms N]
```

## Limits (read before relying on it)

- Matching is by word: a word typed matches its stem and, from three characters, any word it begins (`9fc9b2` finds a hash, `ABC-123` and `lib.ts` match as phrases), but not text in the middle of a word (`folio` does not find `Portfolio`).
- Very common words (`the`, `with`, …) are left out of the per-word search, though kept in the whole-query phrase. Only the first 12 words of a query are searched, and only a query of up to 8 words is also searched as a phrase, so a pasted paragraph cannot stall the server.
- A query made only of very common words scores most of the index: about 0.1 to 0.4 s on a 400,000-row index, against tens of milliseconds for ordinary queries.
- The nudge is added through `ctx.session.hook("context")`; disable it with `"options": { "nudge": false }`. `"debug": true` prints refresh errors to the server log.

**Upgrading from 0.2.** 0.2 kept its index in plugin storage (the server's `kv` table). Once the new index is accepted, set `"options": { "clearLegacy": true }` for one load: it removes those keys in paced pages, once per server process, and logs the count. (In the combined npm entry it only removes the old transcript documents; opencode-meta still uses the session records.)

## Files

`index.ts` (plain `{ id, setup }` export; local plugins outside the OpenCode repository cannot import `@opencode/plugin` at runtime), `lib.ts`, `session-index.ts` (shared with `../opencode-meta`), `../../scripts/recall-backfill.ts`, `mock-ctx.ts` and `index.test.ts` (Bun tests).
