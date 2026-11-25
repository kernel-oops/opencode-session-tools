import { afterAll, expect, test } from "bun:test"
import plugin from "./index.ts"
import { makeMockCtx, removeScratch } from "./plugins/opencode-recall-lite/mock-ctx.ts"

afterAll(removeScratch)

test("the combined entry registers all five tools, the recall indexer, one session-record indexer and the relay's turn-end watcher", async () => {
  const ctx: any = makeMockCtx()
  let subscriptions = 0
  const subscribe = ctx.event.subscribe
  ctx.event.subscribe = (...args: any[]) => {
    subscriptions++
    return subscribe(...args)
  }
  const stop = await plugin.setup(ctx)
  expect(ctx._tools.map((tool: any) => tool.name).sort()).toEqual(["opencode_meta", "peer_inbox", "recall", "recall_get", "send_message"])
  // recall's search index, opencode-meta's session records (shared storage) and the parent relay's turn-end watcher.
  expect(subscriptions).toBe(3)
  expect(Object.keys(await import("./index.ts"))).toEqual(["default"])
  await stop()
})
