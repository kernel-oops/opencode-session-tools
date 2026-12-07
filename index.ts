import { setupMeta } from "./plugins/opencode-meta/lib.ts"
import { setupRecall } from "./plugins/opencode-recall-lite/lib.ts"

// npm entry: both plugins as one. recall-lite keeps its own search index file; opencode-meta keeps the session
// records in this plugin's storage, which the two share (so recall's legacy clear leaves meta's keys alone).
// Plain object rather than `Plugin.define`: a plugin outside the OpenCode repository cannot resolve
// "@opencode/plugin" at runtime, and `define` only returns its argument.
export default {
  id: "opencode-session-tools",
  async setup(ctx: any) {
    const stopRecall = await setupRecall(ctx, { shared: true })
    const stopMeta = await setupMeta(ctx)
    return async () => {
      await stopMeta()
      stopRecall()
    }
  },
}
