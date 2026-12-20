// Builds the state and timers a scheduler before 1.7.0 left behind (state in
// ~/.config/opencode, timers naming ~/.config/opencode/scheduler/supervisor.pl),
// and runs the plugin fixture against a throwaway HOME.
import { lstatSync, mkdirSync, mkdtempSync, readdirSync, readlinkSync, rmSync, writeFileSync } from "fs"
import { basename, join, resolve } from "path"
import { initialBackendState, readBackendState, writeBackendState, type BackendState } from "./backends"

const FIXTURE = join(import.meta.dir, "v2-host.ts")

// deriveScopeId of src/index.ts: <slug of the folder name>-<12 hex of FNV-1a 64>.
export function scopeIdFor(workdir: string): string {
  const normalized = resolve(workdir)
  let hash = 0xcbf29ce484222325n
  for (const byte of Buffer.from(normalized, "utf8")) {
    hash ^= BigInt(byte)
    hash = (hash * 0x100000001b3n) & 0xffffffffffffffffn
  }
  const base =
    basename(normalized)
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "") || "workspace"
  return `${base}-${hash.toString(16).padStart(16, "0").slice(0, 12)}`
}

export interface Home {
  dir: string
  workdir: string
  scopeId: string
  backends: string
  config: string
  oldScheduler: string
  oldSupervisor: string
  // The default state root (XDG_STATE_HOME unset).
  root: string
}

const homes: string[] = []

export function cleanupHomes(): void {
  for (const dir of homes.splice(0)) {
    // Undo chmod a-w so the tree can be removed.
    Bun.spawnSync(["chmod", "-R", "u+rwX", dir])
    rmSync(dir, { recursive: true, force: true })
  }
}

export function makeHome(backends: Partial<BackendState> = {}): Home {
  mkdirSync("/tmp/opencode", { recursive: true })
  const dir = mkdtempSync("/tmp/opencode/state-dir-test-")
  homes.push(dir)
  const workdir = join(dir, "proj")
  mkdirSync(workdir)
  const config = join(dir, ".config/opencode")
  const home: Home = {
    dir,
    workdir,
    scopeId: scopeIdFor(workdir),
    backends: join(dir, "backends.json"),
    config,
    oldScheduler: join(config, "scheduler"),
    oldSupervisor: join(config, "scheduler/supervisor.pl"),
    root: join(dir, ".local/state/opencode-scheduler"),
  }
  writeBackendState(home.backends, initialBackendState(backends))
  return home
}

export function backends(home: Home): BackendState {
  return readBackendState(home.backends)
}

export function setBackends(home: Home, update: (state: BackendState) => void): void {
  const state = readBackendState(home.backends)
  update(state)
  writeBackendState(home.backends, state)
}

export function oldJobPath(home: Home, slug: string, scopeId = home.scopeId): string {
  return join(home.oldScheduler, "scopes", scopeId, "jobs", `${slug}.json`)
}

export function oldRunsPath(home: Home, slug: string, scopeId = home.scopeId): string {
  return join(home.oldScheduler, "scopes", scopeId, "runs", `${slug}.jsonl`)
}

export function oldLogPath(home: Home, slug: string, scopeId = home.scopeId): string {
  return join(home.config, "logs/scheduler", scopeId, `${slug}.log`)
}

export function newJobPath(home: Home, slug: string, root = home.root, scopeId = home.scopeId): string {
  return join(root, "scopes", scopeId, "jobs", `${slug}.json`)
}

export function newRunsPath(home: Home, slug: string, root = home.root, scopeId = home.scopeId): string {
  return join(root, "scopes", scopeId, "runs", `${slug}.jsonl`)
}

export function newLogPath(home: Home, slug: string, root = home.root, scopeId = home.scopeId): string {
  return join(root, "logs", scopeId, `${slug}.log`)
}

export function jobRecord(home: Home, slug: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    scopeId: home.scopeId,
    slug,
    name: slug,
    schedule: "0 * * * *",
    workdir: home.workdir,
    run: { prompt: "Run the cycle." },
    invocation: { command: "/bin/true", args: ["run", "Run", "the", "cycle."] },
    createdAt: "2026-10-21T00:00:00.000Z",
    ...extra,
  }
}

// An old job with its run history and log. Pass `log: null` for no log folder.
export function seedOldJob(
  home: Home,
  slug: string,
  options: { job?: Record<string, unknown>; runs?: string; log?: string | null; scopeId?: string } = {}
): void {
  const scopeId = options.scopeId ?? home.scopeId
  const scope = join(home.oldScheduler, "scopes", scopeId)
  for (const sub of ["jobs", "locks", "runs"]) mkdirSync(join(scope, sub), { recursive: true })
  writeFileSync(oldJobPath(home, slug, scopeId), JSON.stringify(options.job ?? jobRecord(home, slug, { scopeId })))
  writeFileSync(oldRunsPath(home, slug, scopeId), options.runs ?? `{"runId":"1","status":"success"}\n`)
  if (options.log !== null) {
    mkdirSync(join(home.config, "logs/scheduler", scopeId), { recursive: true })
    writeFileSync(oldLogPath(home, slug, scopeId), options.log ?? "=== Scheduled run 1 ===\n")
  }
  writeFileSync(home.oldSupervisor, "# old supervisor\n")
}

export function systemdUnitPath(home: Home, slug: string, scopeId = home.scopeId): string {
  return join(home.dir, ".config/systemd/user", `opencode-job-${scopeId}-${slug}.service`)
}

// The .service and .timer 1.6.6 installed.
export function seedOldSystemdUnit(home: Home, slug: string, scopeId = home.scopeId, jobPath = oldJobPath(home, slug, scopeId)): string {
  const service = systemdUnitPath(home, slug, scopeId)
  mkdirSync(join(home.dir, ".config/systemd/user"), { recursive: true })
  writeFileSync(
    service,
    `[Unit]
Description=OpenCode Job: ${slug}

[Service]
Type=oneshot
WorkingDirectory=${home.workdir}
Environment="PATH=/usr/bin:/bin"
ExecStart="/usr/bin/perl" "${home.oldSupervisor}" "${jobPath}"
StandardOutput=append:${oldLogPath(home, slug, scopeId)}
StandardError=append:${oldLogPath(home, slug, scopeId)}

[Install]
WantedBy=default.target
`
  )
  writeFileSync(service.replace(/\.service$/, ".timer"), `[Timer]\nOnCalendar=*-*-* *:00:00\nPersistent=true\n`)
  return service
}

export function launchdLabel(home: Home, slug: string, scopeId = home.scopeId): string {
  return `com.opencode.job.${scopeId}.${slug}`
}

export function plistPath(home: Home, slug: string, scopeId = home.scopeId): string {
  return join(home.dir, "Library/LaunchAgents", `${launchdLabel(home, slug, scopeId)}.plist`)
}

// The plist 1.6.6 installed; `loaded` also loads it in the stub launchctl.
export function seedOldPlist(home: Home, slug: string, options: { loaded?: boolean; scopeId?: string } = {}): string {
  const scopeId = options.scopeId ?? home.scopeId
  const path = plistPath(home, slug, scopeId)
  const label = launchdLabel(home, slug, scopeId)
  const args = ["/usr/bin/perl", home.oldSupervisor, oldJobPath(home, slug, scopeId)]
  mkdirSync(join(home.dir, "Library/LaunchAgents"), { recursive: true })
  writeFileSync(
    path,
    `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${label}</string>
  <key>ProgramArguments</key>
  <array>
${args.map((arg) => `    <string>${arg}</string>`).join("\n")}
  </array>
</dict>
</plist>`
  )
  if (options.loaded) setBackends(home, (state) => (state.loaded[label] = args))
  return path
}

// The managed crontab block 1.6.6 installed.
export function oldCronBlock(home: Home, slug: string, scopeId = home.scopeId): string {
  return [
    `# BEGIN opencode-scheduler ${scopeId}:${slug}`,
    `0 * * * * PATH="/usr/bin:/bin" /usr/bin/perl "${home.oldSupervisor}" "${oldJobPath(home, slug, scopeId)}" >> "${oldLogPath(home, slug, scopeId)}" 2>&1`,
    `# END opencode-scheduler ${scopeId}:${slug}`,
  ].join("\n")
}

export interface HostResult {
  code: number
  outputs: string[]
  stdout: string
  stderr: string
}

// One plugin start (and the given tool calls) in a fresh process, as on Linux
// unless `platform` says otherwise.
export async function startPlugin(
  home: Home,
  input: {
    calls?: [string, Record<string, unknown>][]
    platform?: NodeJS.Platform
    entry?: "v1" | "v2"
    env?: Record<string, string>
  } = {}
): Promise<HostResult> {
  const { env, ...rest } = input
  const proc = Bun.spawn(
    ["bun", FIXTURE, JSON.stringify({ workdir: home.workdir, calls: [], backends: home.backends, platform: "linux", ...rest })],
    {
      cwd: home.workdir,
      env: {
        ...process.env,
        HOME: home.dir,
        // A test must never reach the host's systemd timer stamps.
        XDG_DATA_HOME: join(home.dir, ".local/share"),
        XDG_STATE_HOME: "",
        OPENCODE_SCHEDULER_OPENCODE_PATH: "/bin/true",
        ...env,
      },
      stdout: "pipe",
      stderr: "pipe",
    }
  )
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ])
  let outputs: string[] = []
  if (code === 0) outputs = JSON.parse(stdout.trim().split("\n").at(-1)!)
  return { code, outputs, stdout, stderr }
}

// Every entry under `dir` with its type, mode, size and mtime, to compare a
// tree before and after.
export function snapshot(dir: string): string[] {
  const out: string[] = []
  const walk = (path: string) => {
    const st = lstatSync(path)
    const kind = st.isDirectory() ? "d" : st.isSymbolicLink() ? `l:${readlinkSync(path)}` : "f"
    out.push(`${path} ${kind} ${(st.mode & 0o7777).toString(8)} ${st.isDirectory() ? "" : st.size} ${st.mtimeMs}`)
    if (st.isDirectory()) for (const name of readdirSync(path).sort()) walk(join(path, name))
  }
  walk(dir)
  return out
}
