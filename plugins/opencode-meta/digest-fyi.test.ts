import { describe, expect, test } from "bun:test"
import { Digest, freshRegistry } from "./digest.ts"
import { bytes, MAX_BATCH_BYTES } from "./peer-inbox.ts"

const LINE = /unread peer inbox items? from/
const SECRET = "FYI-BODY-"

function setup() {
  const kv = new Map<string, unknown>()
  const prompts: Array<{ sessionID: string; text: string; delivery?: string; id: string }> = []
  let clock = 1_000_000
  const api = {
    get: async () => ({ data: { time: { idle: 5, updated: 1 } } }),
    prompt: async (input: any) => void prompts.push(input),
  }
  const store = {
    get: async (key: string) => kv.get(key),
    set: async (key: string, value: unknown) => void kv.set(key, value),
    scan: async () => ({ entries: [] }),
  }
  const digest = new Digest(freshRegistry(), api, store, () => {}, () => (clock += 10))
  return { digest, prompts, api }
}

const fyi = (digest: Digest, id: string, fromTitle = "worker one") =>
  digest.inbox.append({
    to: "ses_me", from: "ses_w", fromTitle, text: SECRET + id, passive: true,
    receipt: { version: 1, kind: "fyi", id, state: "completed", work_item: id, revision: "r1" },
  })
const routine = (digest: Digest, text = "routine hello") => digest.hold({ to: "ses_me", from: "ses_p", fromTitle: "peer", text })

async function ready() {
  const s = setup()
  await s.digest.enable("ses_me", 15)
  return s
}

describe("digest delivers unread passive FYIs", () => {
  for (const carry of [false, true]) {
    test(`${carry ? "urgent carry" : "routine digest"}: an FYI footer cannot displace a routine original`, async () => {
      for (const withFyi of [false, true]) {
        const { digest, prompts, api } = await ready()
        // Size the two whole messages to leave one byte, including the native prompt envelope.
        const fromTitle = "p".repeat(carry ? 93 : 104)
        for (const length of [8000, 7966]) await digest.hold({ to: "ses_me", from: "ses_p", fromTitle, text: "€".repeat(length) })
        if (withFyi) await fyi(digest, "tiny")
        if (carry) await digest.sendNow(api, { to: "ses_me", text: "URGENT", metadata: {}, delivery: "steer" })
        else await digest.flush("ses_me")
        expect(prompts).toHaveLength(1)
        expect(prompts[0]!.text).toContain("2 routine messages")
        expect(bytes(prompts[0])).toBe(MAX_BATCH_BYTES - 1)
        expect(digest.pending("ses_me")).toBe(0)
        if (withFyi) expect(await digest.inbox.nudge("ses_me")).toMatch(LINE)
      }
    })

    test(`${carry ? "urgent carry" : "routine digest"}: an FYI read during lookup cannot reach the prompt`, async () => {
      const { digest, prompts, api } = await ready()
      await routine(digest)
      await fyi(digest, "late")
      const get = api.get
      let calls = 0
      api.get = async () => {
        // A standalone digest also looks up idle status before it reserves a manifest.
        if (++calls === (carry ? 1 : 2)) await digest.inbox.read("ses_me", ["ses_w:late"])
        return get()
      }
      if (carry) await digest.sendNow(api, { to: "ses_me", text: "URGENT", metadata: {}, delivery: "steer" })
      else await digest.flush("ses_me")
      expect(prompts.map((p) => p.text)).toEqual(carry ? ["URGENT"] : [])
      expect(await digest.flush("ses_me")).toBe(1)
      expect(prompts.at(-1)!.text).toContain("routine hello")
      expect(prompts.at(-1)!.text).not.toContain("FYI-BODY-")
    })
  }

  test("FYIs go out with the routine message, marked read, never repeated or re-nudged", async () => {
    const { digest, prompts } = await ready()
    await fyi(digest, "fyi-1")
    await routine(digest)
    expect(await digest.flush("ses_me")).toBe(2)
    const text = prompts[0]!.text
    expect(text).toContain("1 routine message and 1 FYI receipt")
    expect(text).toContain("FYI-BODY-fyi-1")
    expect(text).toContain("work item fyi-1")
    expect(text).toContain("id ses_w:fyi-1")
    expect(text).not.toMatch(LINE)
    expect(digest.inbox.current("ses_me", "ses_w:fyi-1")).toMatchObject({ status: "offered", read_at: expect.any(String) })
    expect(await digest.inbox.nudge("ses_me")).toBeUndefined()
    await routine(digest, "second")
    await digest.flush("ses_me")
    expect(prompts[1]!.text).not.toContain("FYI-BODY-")
    expect(prompts[1]!.text).not.toContain("FYI receipt")
  })

  test("FYIs alone trigger no digest and stay unread", async () => {
    const { digest, prompts } = await ready()
    await fyi(digest, "fyi-1")
    expect(digest.pending("ses_me")).toBe(0)
    expect(digest.dueAt("ses_me")).toBeUndefined()
    expect(await digest.flush("ses_me")).toBe(0)
    expect(prompts).toHaveLength(0)
    expect(await digest.inbox.nudge("ses_me")).toMatch(LINE)
  })

  test("a nudge does not count as a read, but an explicit read excludes the FYI", async () => {
    const { digest, prompts } = await ready()
    await fyi(digest, "fyi-1")
    await digest.inbox.read("ses_me", ["ses_w:fyi-1"])
    await fyi(digest, "fyi-2")
    expect(await digest.inbox.nudge("ses_me")).toMatch(LINE)
    await routine(digest)
    await digest.flush("ses_me")
    expect(prompts[0]!.text).not.toContain("FYI-BODY-fyi-1")
    expect(prompts[0]!.text).toContain("FYI-BODY-fyi-2")
  })

  test("FYIs that do not fit wait for the next digest, counted as more held", async () => {
    const { digest, prompts } = await ready()
    const big = "x".repeat(30_000)
    for (const id of ["a", "b", "c", "d", "e", "f"]) await digest.inbox.append({ to: "ses_me", from: "ses_w", text: big + id, passive: true, receipt: { version: 1, kind: "fyi", id: `big-${id}`, state: "completed" } as any })
    await fyi(digest, "small")
    await routine(digest)
    const first = await digest.flush("ses_me")
    expect(first).toBe(3)
    expect(prompts[0]!.text).toContain("FYI-BODY-small")
    expect(await digest.inbox.nudge("ses_me")).toContain("5 unread peer inbox items")
    expect(prompts[0]!.text).toMatch(/more held messages? wait for the next digest/)
    await routine(digest, "again")
    await digest.flush("ses_me")
    expect(prompts.length).toBe(2)
    expect(prompts[1]!.text).toContain("FYI receipt")
  })

  test("unknown admission keeps the FYI unread and fenced until native delivery is confirmed", async () => {
    const { digest, prompts, api } = await ready()
    await fyi(digest, "fyi-1")
    await routine(digest)
    const prompt = api.prompt
    api.prompt = async (input) => {
      await prompt(input)
      throw new Error("lost response")
    }
    expect(await digest.flush("ses_me")).toBe(0)
    expect(digest.inbox.current("ses_me", "ses_w:fyi-1")?.read_at).toBeUndefined()
    api.prompt = prompt
    await routine(digest, "another routine message")
    expect(await digest.flush("ses_me")).toBe(1)
    expect(prompts[1]!.text).not.toContain("FYI-BODY-")
    await digest.inbox.nativeSettled("ses_me", prompts[0]!.id, "delivered")
    expect(digest.inbox.current("ses_me", "ses_w:fyi-1")).toMatchObject({ status: "offered", read_at: expect.any(String) })
  })

  test("the carried-with-urgent path carries FYIs and marks them read", async () => {
    const { digest, prompts } = await ready()
    await fyi(digest, "fyi-1")
    await routine(digest)
    const sent = await digest.sendNow({ get: async () => ({}), prompt: async (i: any) => void prompts.push(i) } as any, { to: "ses_me", text: "URGENT: act", metadata: {}, delivery: "steer" })
    expect(sent.carried).toBe(2)
    expect(prompts[0]!.text).toContain("FYI-BODY-fyi-1")
    expect(digest.inbox.current("ses_me", "ses_w:fyi-1")?.read_at).toBeDefined()
    expect(await digest.inbox.nudge("ses_me")).toBeUndefined()
  })

  test("an urgent message with nothing routine held carries no FYI", async () => {
    const { digest, prompts } = await ready()
    await fyi(digest, "fyi-1")
    await digest.sendNow({ prompt: async (i: any) => void prompts.push(i) } as any, { to: "ses_me", text: "URGENT", metadata: {}, delivery: "steer" })
    expect(prompts[0]!.text).toBe("URGENT")
    expect(await digest.inbox.nudge("ses_me")).toMatch(LINE)
  })
})
