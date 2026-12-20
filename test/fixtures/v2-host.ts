// Loads the plugin the way OpenCode 2 does (setup() with a stub context), or
// OpenCode 1 (server()) with `entry: "v1"`, seeds the project's scope with an
// optional job, runs the given tool calls and prints their outputs as JSON.
// Run with HOME pointing at a throwaway dir: the plugin resolves its storage
// from the home directory and XDG_STATE_HOME at import time.
//
// With `backends` (a state file, see backends.ts) the scheduler backends are
// stubbed; with `platform` the plugin runs as on that platform.
import { mkdirSync, readdirSync, writeFileSync } from "fs"
import { join } from "path"
import { setCommandRunner, setHostPlatform } from "../../src/host"
import plugin from "../../src/index"
import { backendRunner } from "./backends"

const { workdir, job, calls, backends, platform, entry } = JSON.parse(process.argv[2]) as {
  workdir: string
  job?: Record<string, unknown>
  calls: [string, Record<string, unknown>][]
  backends?: string
  platform?: NodeJS.Platform
  entry?: "v1" | "v2"
}

if (backends) setCommandRunner(backendRunner(backends))
if (platform) setHostPlatform(platform)

function stateRoot(): string {
  const xdg = process.env.XDG_STATE_HOME
  return xdg && xdg.startsWith("/") ? join(xdg, "opencode-scheduler") : join(process.env.HOME!, ".local/state/opencode-scheduler")
}

const execute: Record<string, (args: unknown) => Promise<string>> = {}
let dispose = async () => {}
if (entry === "v1") {
  const hooks = (await plugin.server({} as never)) as { tool: Record<string, { execute: (a: unknown, c: unknown) => Promise<string> }> }
  for (const [name, def] of Object.entries(hooks.tool)) execute[name] = (args) => def.execute(args, undefined)
} else {
  const ctx = {
    location: { directory: workdir, project: { directory: workdir } },
    rpc: { register: async () => ({ events: { emit: async () => {} }, dispose: async () => {} }) },
    tool: {
      transform: async (edit: (editor: unknown) => void) =>
        edit({
          add: (def: { name: string; execute: (args: unknown) => Promise<{ content: string }> }) =>
            (execute[def.name] = async (args) => (await def.execute(args)).content),
        }),
    },
  }
  dispose = await plugin.setup(ctx as never)
}

// The scope folder exists once setup() started the job feed (OpenCode 2).
if (job) {
  const scopes = join(stateRoot(), "scopes")
  const scope = readdirSync(scopes).find((name) => name.startsWith("proj-"))!
  mkdirSync(join(scopes, scope, "jobs"), { recursive: true })
  writeFileSync(join(scopes, scope, "jobs", `${job.slug}.json`), JSON.stringify(job))
}

const outputs: string[] = []
for (const [name, args] of calls) outputs.push(await execute[name](args))
await dispose()
console.log(JSON.stringify(outputs))
