import { afterEach, describe, expect, test } from "bun:test"
import plugin from "./index.ts"
import { REGISTRY_KEY } from "./digest.ts"
import { freshInbox, PeerInbox, type Receipt } from "./peer-inbox.ts"
import { makeMockCtx, sessionInfo } from "../opencode-recall-lite/mock-ctx.ts"

const fyi = (id: string): Receipt => ({ version: 1, kind: "fyi", work_item: "W-1", revision: "r", state: "progress", id })

function memoryStorage() {
  const store = new Map<string, unknown>()
  return { store, get: async (key: string) => store.get(key), set: async (key: string, value: unknown) => void store.set(key, JSON.parse(JSON.stringify(value))) }
}

describe("PeerInbox.nudge", () => {
  test("announces unread pending items once, by title, without content", async () => {
    const storage = memoryStorage()
    const inbox = new PeerInbox(freshInbox(), storage, async () => {})
    expect(await inbox.nudge("ses_a")).toBeUndefined()
    await inbox.append({ to: "ses_a", from: "ses_b", fromTitle: "Worker\none", text: "SECRET-INSTRUCTIONS", passive: true, receipt: fyi("1") })
    await inbox.append({ to: "ses_a", from: "ses_c", text: "more SECRET", passive: true, receipt: fyi("2") })
    const line = (await inbox.nudge("ses_a"))!
    expect(line).toBe("2 unread peer inbox items from Worker one, ses_c: read them with peer_inbox.")
    expect(line).not.toContain("SECRET")
    // The same entries are never announced again, in this process or after a restart.
    expect(await inbox.nudge("ses_a")).toBeUndefined()
    const restarted = new PeerInbox(freshInbox(), storage, async () => {})
    await restarted.append({ to: "ses_a", from: "ses_b", fromTitle: "Worker\none", text: "SECRET-INSTRUCTIONS", passive: true, receipt: fyi("1") })
    expect(await restarted.nudge("ses_a")).toBeUndefined()
    // A later item is announced alone; other sessions are unaffected.
    await inbox.append({ to: "ses_a", from: "ses_d", fromTitle: "Late", text: "x", passive: true, receipt: fyi("3") })
    await inbox.append({ to: "ses_z", from: "ses_d", fromTitle: "Late", text: "x", passive: true, receipt: fyi("3") })
    expect(await inbox.nudge("ses_a")).toBe("1 unread peer inbox item from Late: read them with peer_inbox.")
    expect(await inbox.nudge("ses_z")).toContain("1 unread")
  })

  test("skips read items and an incomplete inbox", async () => {
    const inbox = new PeerInbox(freshInbox(), memoryStorage(), async () => {})
    const { event } = await inbox.append({ to: "ses_a", from: "ses_b", text: "x", passive: true, receipt: fyi("1") })
    await inbox.read("ses_a", [event.ref])
    expect(await inbox.nudge("ses_a")).toBeUndefined()
    const unloaded = new PeerInbox(freshInbox(false), memoryStorage(), async () => {})
    expect(await unloaded.nudge("ses_a")).toBeUndefined()
  })
})

describe("prompt hook", () => {
  afterEach(() => void ((globalThis as any)[REGISTRY_KEY] = undefined))

  test("appends the line to a user prompt once, leaves plugin-framed prompts alone, and is disposed on cleanup", async () => {
    const ctx: any = makeMockCtx({ sessions: { ses_ctl: sessionInfo("ses_ctl", { title: "Controller" }), ses_w1: sessionInfo("ses_w1", { title: "Worker" }) } })
    const cleanup = await plugin.setup(ctx)
    const send = ctx._tools.find((tool: any) => tool.name === "send_message")
    await send.execute({ to: "ses_ctl", text: "do the thing", receipt: fyi("a") }, { sessionID: "ses_w1" })
    const [hook] = ctx._hooks.prompt
    const framed = { sessionID: "ses_ctl", prompt: { text: "framed" }, metadata: { crossSession: { from: "ses_w1" } } }
    await hook(framed)
    expect(framed.prompt.text).toBe("framed")
    const first = { sessionID: "ses_ctl", prompt: { text: "hello" } }
    await hook(first)
    expect(first.prompt.text).toBe("hello\n\n1 unread peer inbox item from Worker: read them with peer_inbox.")
    expect(first.prompt.text).not.toContain("do the thing")
    const second = { sessionID: "ses_ctl", prompt: { text: "again" } }
    await hook(second)
    expect(second.prompt.text).toBe("again")
    await cleanup()
  })
})
