// Where the scheduler keeps its state, and the one-time move of state written
// by versions before 1.7.0 into the OpenCode config folder.
//
// The state root is $XDG_STATE_HOME/opencode-scheduler, else
// ~/.local/state/opencode-scheduler. The config folder may be read-only, so
// the migration copies (never moves or edits) the old state, then retargets
// the installed timers that still run the old supervisor, in place.
import {
  chmodSync,
  copyFileSync,
  existsSync,
  linkSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from "fs"
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "path"
import { commandRunner } from "./host"

const LOG = "[opencode-scheduler]"
const TAKEOVER_STALE_MS = 60_000
const CRON_BEGIN = "# BEGIN opencode-scheduler "
const CRON_END = "# END opencode-scheduler "

export function opencodeConfigDir(home: string): string {
  return join(home, ".config", "opencode")
}

export interface StateRoot {
  root: string
  // Set when the root came from XDG_STATE_HOME: installed timers carry it, so
  // the `opencode run` they start resolves the same root.
  xdgStateHome?: string
  warning?: string
}

function isInside(child: string, parent: string): boolean {
  const rel = relative(parent, child)
  return rel === "" || (rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel))
}

export function resolveStateRoot(env: NodeJS.ProcessEnv, home: string): StateRoot {
  const fallback = join(home, ".local", "state", "opencode-scheduler")
  const xdg = env.XDG_STATE_HOME
  // The XDG spec: a relative path is invalid and is ignored.
  if (!xdg || !isAbsolute(xdg)) return { root: fallback }
  const root = join(resolve(xdg), "opencode-scheduler")
  const config = opencodeConfigDir(home)
  if (isInside(root, config)) {
    return {
      root: fallback,
      warning: `${LOG} XDG_STATE_HOME (${xdg}) lies inside ${config}, which the scheduler does not write to; using ${fallback}`,
    }
  }
  return { root, xdgStateHome: xdg }
}

export interface MigrationPaths {
  home: string
  root: string
  oldScheduler: string
  oldScopes: string
  oldLogs: string
  oldSupervisor: string
  lock: string
  takeover: string
  marker: string
  pending: string
}

export function migrationPaths(home: string, root: string): MigrationPaths {
  const config = opencodeConfigDir(home)
  const oldScheduler = join(config, "scheduler")
  const lock = `${root}.migrate.lock`
  return {
    home,
    root,
    oldScheduler,
    oldScopes: join(oldScheduler, "scopes"),
    oldLogs: join(config, "logs", "scheduler"),
    oldSupervisor: join(oldScheduler, "supervisor.pl"),
    lock,
    takeover: `${lock}.takeover`,
    marker: join(root, "migrated.json"),
    pending: join(root, "migration-pending.json"),
  }
}

function isPidAlive(pid: unknown): boolean {
  if (typeof pid !== "number" || !Number.isInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    // EPERM: the process exists but belongs to another user.
    return (error as NodeJS.ErrnoException).code === "EPERM"
  }
}

function errorCode(error: unknown): string | undefined {
  return typeof error === "object" && error !== null ? (error as NodeJS.ErrnoException).code : undefined
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function readText(path: string): string | undefined {
  try {
    return readFileSync(path, "utf-8")
  } catch {
    return undefined
  }
}

function writeAtomic(path: string, content: string): void {
  const tmp = `${path}.tmp.${process.pid}`
  writeFileSync(tmp, content)
  renameSync(tmp, path)
}

// === GATE ===

export type StateGate =
  | { kind: "open" }
  // Another OpenCode process holds the migration lock.
  | { kind: "in-progress"; pid: number }
  // Old state exists and is not copied yet: nothing may create the root.
  | { kind: "not-copied" }
  // Copied, but timers still run the old supervisor: no mutations.
  | { kind: "unfinished" }

function lockHolder(path: string): number | undefined {
  const raw = readText(path)
  if (raw === undefined) return undefined
  const pid = Number.parseInt(raw.trim(), 10)
  return Number.isInteger(pid) && pid > 0 ? pid : undefined
}

export function stateGate(paths: MigrationPaths, ownPid = process.pid): StateGate {
  const holder = lockHolder(paths.lock)
  if (holder !== undefined && holder !== ownPid && isPidAlive(holder)) return { kind: "in-progress", pid: holder }
  if (!existsSync(paths.oldScopes) || existsSync(paths.marker)) return { kind: "open" }
  if (existsSync(paths.pending)) return { kind: "unfinished" }
  return { kind: "not-copied" }
}

// === LOCK ===

// Creates `path` holding `content` only if it does not exist. A hard link of a
// complete temporary file, so a reader never sees the file half written.
function createExclusive(path: string, content: string): boolean {
  const tmp = `${path}.${process.pid}.tmp`
  writeFileSync(tmp, content)
  try {
    linkSync(tmp, path)
    return true
  } catch (error) {
    if (errorCode(error) === "EEXIST") return false
    // Filesystems without hard links.
    try {
      writeFileSync(path, content, { flag: "wx" })
      return true
    } catch (fallbackError) {
      if (errorCode(fallbackError) === "EEXIST") return false
      throw fallbackError
    }
  } finally {
    rmSync(tmp, { force: true })
  }
}

// Removes a lock left by a dead process, serialized through the takeover file
// so two processes that both saw the same dead pid cannot remove each other's
// new lock.
function takeOverLock(paths: MigrationPaths, seen: string, own: string): boolean {
  if (!createExclusive(paths.takeover, own)) {
    let stale = false
    try {
      stale = Date.now() - statSync(paths.takeover).mtimeMs > TAKEOVER_STALE_MS
    } catch {}
    if (!stale) return false
    rmSync(paths.takeover, { force: true })
    if (!createExclusive(paths.takeover, own)) return false
  }
  try {
    const current = readText(paths.lock)
    if (current !== undefined) {
      if (current !== seen) return false
      rmSync(paths.lock, { force: true })
    }
    return createExclusive(paths.lock, own)
  } finally {
    rmSync(paths.takeover, { force: true })
  }
}

export function acquireMigrationLock(paths: MigrationPaths, pid = process.pid): boolean {
  mkdirSync(dirname(paths.lock), { recursive: true })
  const own = `${pid}\n`
  if (createExclusive(paths.lock, own)) return true
  const seen = readText(paths.lock)
  if (seen === undefined) return createExclusive(paths.lock, own)
  const holder = lockHolder(paths.lock)
  if (holder === pid) return true
  if (holder !== undefined && isPidAlive(holder)) return false
  return takeOverLock(paths, seen, own)
}

export function releaseMigrationLock(paths: MigrationPaths, pid = process.pid): void {
  if (readText(paths.lock) === `${pid}\n`) rmSync(paths.lock, { force: true })
}

// === COPY ===

// Copies keeping modes and timestamps, plus owner write (u+w on files, u+wx on
// folders): the old state may sit in a read-only tree, and the new state must
// take job saves, locks, run records and log appends.
function copyTree(src: string, dest: string, skip?: (rel: string) => boolean, rel = ""): void {
  const st = lstatSync(src)
  if (st.isSymbolicLink()) {
    symlinkSync(readlinkSync(src), dest)
    return
  }
  if (st.isDirectory()) {
    mkdirSync(dest)
    for (const name of readdirSync(src)) {
      const childRel = rel ? `${rel}/${name}` : name
      if (skip?.(childRel)) continue
      copyTree(join(src, name), join(dest, name), skip, childRel)
    }
    chmodSync(dest, (st.mode & 0o7777) | 0o300)
    utimesSync(dest, st.atime, st.mtime)
    return
  }
  if (!st.isFile()) return
  copyFileSync(src, dest)
  chmodSync(dest, (st.mode & 0o7777) | 0o200)
  utimesSync(dest, st.atime, st.mtime)
}

function copyFileAtomic(src: string, dest: string): void {
  mkdirSync(dirname(dest), { recursive: true })
  const st = statSync(src)
  const tmp = `${dest}.tmp.${process.pid}`
  copyFileSync(src, tmp)
  chmodSync(tmp, (st.mode & 0o7777) | 0o200)
  utimesSync(tmp, st.atime, st.mtime)
  renameSync(tmp, dest)
}

interface PendingEntry {
  backend: "systemd" | "launchd" | "cron"
  // The unit or plist file, or the crontab block id.
  id: string
  scopeId: string
  slug: string
  label?: string
  // The file's content, or the block's command line, before the retarget.
  previous: string
  wasLoaded?: boolean
}

interface PendingFile {
  from: string
  version: string
  createdAt: string
  entries: PendingEntry[]
}

// Locks are not copied: a run of the old supervisor is not live here (the
// migration waits for none to be in progress).
function copyOldState(paths: MigrationPaths, version: string, supervisorScript: string): void {
  mkdirSync(dirname(paths.root), { recursive: true })
  // Copies left by a process that died mid-copy.
  const prefix = `${basename(paths.root)}.tmp-`
  for (const name of readdirSync(dirname(paths.root))) {
    if (!name.startsWith(prefix)) continue
    const pid = Number(name.slice(prefix.length))
    if (Number.isInteger(pid) && pid !== process.pid && !isPidAlive(pid)) {
      rmSync(join(dirname(paths.root), name), { recursive: true, force: true })
    }
  }
  const tmp = `${paths.root}.tmp-${process.pid}`
  rmSync(tmp, { recursive: true, force: true })
  mkdirSync(tmp)
  try {
    copyTree(paths.oldScopes, join(tmp, "scopes"), (rel) => /^[^/]+\/locks$/.test(rel))
    if (existsSync(paths.oldLogs)) copyTree(paths.oldLogs, join(tmp, "logs"))
    writeFileSync(join(tmp, "supervisor.pl"), supervisorScript)
    const pending: PendingFile = { from: paths.oldScheduler, version, createdAt: new Date().toISOString(), entries: [] }
    writeFileSync(join(tmp, "migration-pending.json"), JSON.stringify(pending, null, 2))
    // One step: <root> holding migration-pending.json means the copy is complete.
    renameSync(tmp, paths.root)
  } catch (error) {
    rmSync(tmp, { recursive: true, force: true })
    throw error
  }
}

// The old state is a job's truth until its timer runs the new supervisor:
// copied again right before that timer goes live.
function recopyJob(paths: MigrationPaths, scopeId: string, slug: string): void {
  const pairs: [string, string][] = [
    [join(paths.oldScopes, scopeId, "jobs", `${slug}.json`), join(paths.root, "scopes", scopeId, "jobs", `${slug}.json`)],
    [join(paths.oldScopes, scopeId, "runs", `${slug}.jsonl`), join(paths.root, "scopes", scopeId, "runs", `${slug}.jsonl`)],
    [join(paths.oldLogs, scopeId, `${slug}.log`), join(paths.root, "logs", scopeId, `${slug}.log`)],
  ]
  for (const [src, dest] of pairs) {
    if (existsSync(src)) copyFileAtomic(src, dest)
  }
}

// === TIMERS ===

export interface OldTimer {
  backend: "systemd" | "launchd" | "cron"
  id: string
  label?: string
  jobPath: string
  // Set when the job path lies in the old scopes.
  scopeId?: string
  slug?: string
}

function quotedStrings(text: string, unescape: (value: string) => string): string[] {
  const out: string[] = []
  for (const match of text.matchAll(/"((?:[^"\\]|\\.)*)"/g)) out.push(unescape(match[1]))
  return out
}

function unescapeSystemd(value: string): string {
  return value.replace(/\\(.)/g, "$1").replace(/%%/g, "%").replace(/\$\$/g, "$")
}

function unescapeShell(value: string): string {
  return value.replace(/\\%/g, "%").replace(/\\(["\\$`])/g, "$1")
}

function unescapeXml(value: string): string {
  return value
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&")
}

function systemdUserDir(home: string): string {
  return join(home, ".config", "systemd", "user")
}

function launchAgentsDir(home: string): string {
  return join(home, "Library", "LaunchAgents")
}

function listFiles(dir: string, prefix: string, suffix: string): string[] {
  try {
    return readdirSync(dir)
      .filter((name) => name.startsWith(prefix) && name.endsWith(suffix))
      .sort()
      .map((name) => join(dir, name))
  } catch {
    return []
  }
}

function plistArgs(content: string): string[] {
  const block = content.match(/<key>ProgramArguments<\/key>\s*<array>([\s\S]*?)<\/array>/)
  if (!block) return []
  return Array.from(block[1].matchAll(/<string>([\s\S]*?)<\/string>/g), (m) => unescapeXml(m[1]))
}

function plistLabel(content: string): string | undefined {
  const match = content.match(/<key>Label<\/key>\s*<string>([\s\S]*?)<\/string>/)
  return match ? unescapeXml(match[1]) : undefined
}

function oldJobOf(paths: MigrationPaths, jobPath: string): { scopeId: string; slug: string } | undefined {
  const rel = relative(paths.oldScopes, jobPath)
  const parts = rel.split(sep)
  if (parts.length !== 3 || parts[0] === ".." || parts[1] !== "jobs" || !parts[2].endsWith(".json")) return undefined
  const slug = parts[2].slice(0, -".json".length)
  if (!parts[0] || !slug) return undefined
  return { scopeId: parts[0], slug }
}

function timerFor(paths: MigrationPaths, timer: Omit<OldTimer, "scopeId" | "slug">): OldTimer {
  return { ...timer, ...oldJobOf(paths, timer.jobPath) }
}

function readCrontab(): string {
  try {
    return commandRunner().run("crontab", ["-l"])
  } catch (error) {
    const status = (error as { status?: number }).status
    const stderr = String((error as { stderr?: unknown }).stderr ?? "")
    if (status === 1 && (!stderr.trim() || /no crontab/i.test(stderr))) return ""
    throw error
  }
}

interface CronLine {
  index: number
  blockId: string
  timer: OldTimer
}

function oldCronLines(paths: MigrationPaths, lines: string[]): CronLine[] {
  const found: CronLine[] = []
  let blockId: string | undefined
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index].replace(/\r$/, "")
    if (line.startsWith(CRON_BEGIN)) {
      blockId = line.slice(CRON_BEGIN.length).trim()
      continue
    }
    if (blockId !== undefined && line === `${CRON_END}${blockId}`) {
      blockId = undefined
      continue
    }
    if (blockId === undefined) continue
    const args = quotedStrings(line, unescapeShell)
    const at = args.indexOf(paths.oldSupervisor)
    if (at < 0) continue
    found.push({ index, blockId, timer: timerFor(paths, { backend: "cron", id: blockId, jobPath: args[at + 1] ?? "" }) })
  }
  return found
}

// Timers whose command names the old supervisor, found from the backends.
export function findOldTimers(
  paths: MigrationPaths,
  platform: NodeJS.Platform,
  cronAvailable: () => boolean,
  crontab?: string
): OldTimer[] {
  const timers: OldTimer[] = []
  if (platform === "linux") {
    for (const file of listFiles(systemdUserDir(paths.home), "opencode-job-", ".service")) {
      const content = readText(file) ?? ""
      const execStart = content.split(/\r?\n/).find((line) => line.startsWith("ExecStart="))
      if (!execStart) continue
      const args = quotedStrings(execStart, unescapeSystemd)
      if (args[1] !== paths.oldSupervisor) continue
      timers.push(timerFor(paths, { backend: "systemd", id: file, jobPath: args[2] ?? "" }))
    }
  }
  if (platform === "darwin") {
    for (const file of listFiles(launchAgentsDir(paths.home), "com.opencode.job.", ".plist")) {
      const content = readText(file) ?? ""
      const args = plistArgs(content)
      if (args[1] !== paths.oldSupervisor) continue
      timers.push(timerFor(paths, { backend: "launchd", id: file, label: plistLabel(content), jobPath: args[2] ?? "" }))
    }
  }
  if (platform !== "win32" && cronAvailable()) {
    const text = crontab ?? readCrontab()
    for (const line of oldCronLines(paths, text.split("\n"))) timers.push(line.timer)
  }
  return timers
}

function newJobPath(paths: MigrationPaths, scopeId: string, slug: string): string {
  return join(paths.root, "scopes", scopeId, "jobs", `${slug}.json`)
}

function readPending(paths: MigrationPaths): PendingFile {
  const parsed = JSON.parse(readFileSync(paths.pending, "utf-8")) as Partial<PendingFile>
  return {
    from: parsed.from ?? paths.oldScheduler,
    version: parsed.version ?? "unknown",
    createdAt: parsed.createdAt ?? new Date().toISOString(),
    entries: Array.isArray(parsed.entries) ? parsed.entries : [],
  }
}

// Timers that still run the old supervisor (strays aside), plus rewritten
// timers whose activation has not succeeded yet.
export function countUnfinishedTimers(
  paths: MigrationPaths,
  platform: NodeJS.Platform,
  cronAvailable: () => boolean
): number {
  let pending: PendingEntry[] = []
  try {
    pending = readPending(paths).entries
  } catch {}
  const ids = new Set(pending.map((entry) => entry.id))
  let old: OldTimer[] = []
  try {
    old = findOldTimers(paths, platform, cronAvailable)
  } catch {}
  const live = old.filter(
    (timer) => timer.scopeId && timer.slug && existsSync(newJobPath(paths, timer.scopeId, timer.slug)) && !ids.has(timer.id)
  )
  return pending.length + live.length
}

export interface MigrationHooks<J> {
  // The job at <root>/scopes/<scopeId>/jobs/<slug>.json, or null.
  loadJob(scopeId: string, slug: string): J | null
  systemdService(job: J): string
  launchdPlist(job: J): string
  cronEntry(job: J): string
}

export interface MigrationOptions<J> {
  home: string
  root: string
  platform: NodeJS.Platform
  version: string
  supervisorScript: string
  cronAvailable: () => boolean
  hooks: MigrationHooks<J>
}

export type MigrationOutcome =
  | "none"
  | "already-done"
  | "done"
  | "live-run"
  | "locked"
  | "blocked-root"
  | "copy-failed"
  | "unfinished"

export interface MigrationResult {
  outcome: MigrationOutcome
  // Timers still on the old supervisor or awaiting activation.
  remaining?: number
  strays?: OldTimer[]
}

class Retarget<J> {
  private pending: PendingFile

  constructor(
    private paths: MigrationPaths,
    private options: MigrationOptions<J>
  ) {
    this.pending = readPending(paths)
  }

  get entries(): PendingEntry[] {
    return this.pending.entries
  }

  private save(): void {
    writeAtomic(this.paths.pending, JSON.stringify(this.pending, null, 2))
  }

  private add(entry: PendingEntry): PendingEntry {
    this.pending.entries = [...this.pending.entries.filter((e) => e.id !== entry.id), entry]
    this.save()
    return entry
  }

  private remove(entry: PendingEntry): void {
    this.pending.entries = this.pending.entries.filter((e) => e.id !== entry.id)
    this.save()
  }

  private job(entry: { scopeId: string; slug: string }): J {
    const job = this.options.hooks.loadJob(entry.scopeId, entry.slug)
    if (!job) throw new Error(`job ${entry.scopeId}/${entry.slug} is missing from ${this.paths.root}`)
    // A cron >> redirect or systemd append: into a missing folder fails
    // before the supervisor starts.
    mkdirSync(join(this.paths.root, "logs", entry.scopeId), { recursive: true })
    return job
  }

  private fail(entry: { backend: string; id: string }, error: unknown): void {
    console.error(`${LOG} cannot retarget ${entry.backend} timer ${entry.id} to ${this.paths.root}; retried at the next start:`, message(error))
  }

  run(): OldTimer[] {
    const replay = [...this.entries]
    // Cron blocks are rewritten in one crontab write; one still naming the
    // old supervisor is found again by the scan below.
    for (const entry of replay.filter((e) => e.backend === "cron")) this.remove(entry)

    let old: OldTimer[]
    try {
      old = findOldTimers(this.paths, this.options.platform, this.options.cronAvailable)
    } catch (error) {
      console.error(`${LOG} cannot list the timers to retarget; retried at the next start:`, message(error))
      old = []
    }
    const strays = old.filter((t) => !t.scopeId || !t.slug || !existsSync(newJobPath(this.paths, t.scopeId, t.slug)))
    for (const stray of strays) {
      console.warn(
        `${LOG} ${stray.backend} timer ${stray.id} runs the old supervisor for ${stray.jobPath || "an unknown job"}, which is not in ${this.paths.root}; left as it is`
      )
    }
    const targets = old.filter((t) => !strays.includes(t))
    const pendingIds = new Set(this.entries.map((e) => e.id))

    this.systemd([
      ...this.entries.filter((e) => e.backend === "systemd"),
      ...targets.filter((t) => t.backend === "systemd" && !pendingIds.has(t.id)),
    ])
    for (const entry of this.entries.filter((e) => e.backend === "launchd")) this.launchd(entry)
    for (const timer of targets.filter((t) => t.backend === "launchd" && !pendingIds.has(t.id))) this.launchd(timer)
    this.cron()
    return strays
  }

  // systemd: rewrite the .service (the .timer holds no path), then
  // daemon-reload. No enable, start or stamp removal, so a disabled timer
  // stays disabled.
  private systemd(items: (PendingEntry | OldTimer)[]): void {
    const written: PendingEntry[] = []
    for (const item of items) {
      try {
        const entry =
          "previous" in item
            ? item
            : this.add({ backend: "systemd", id: item.id, scopeId: item.scopeId!, slug: item.slug!, previous: readFileSync(item.id, "utf-8") })
        writeAtomic(entry.id, this.options.hooks.systemdService(this.job(entry)))
        written.push(entry)
      } catch (error) {
        this.fail(item, error)
      }
    }
    if (written.length === 0) return
    const ready: PendingEntry[] = []
    for (const entry of written) {
      try {
        recopyJob(this.paths, entry.scopeId, entry.slug)
        ready.push(entry)
      } catch (error) {
        this.fail(entry, error)
      }
    }
    if (ready.length === 0) return
    try {
      commandRunner().run("systemctl", ["--user", "daemon-reload"])
    } catch (error) {
      for (const entry of ready) this.fail(entry, error)
      return
    }
    for (const entry of ready) this.remove(entry)
  }

  private loadedSupervisor(label: string): string | undefined | null {
    let output: string
    try {
      output = commandRunner().run("launchctl", ["list", label])
    } catch {
      return null
    }
    const block = output.match(/"ProgramArguments"\s*=\s*\(([\s\S]*?)\);/)
    if (!block) return undefined
    return quotedStrings(block[1], (value) => value.replace(/\\(.)/g, "$1"))[1]
  }

  // launchd: write the plist; reload it only if the label was loaded. A label
  // that was not loaded is never loaded.
  private launchd(item: PendingEntry | OldTimer): void {
    const newSupervisor = join(this.paths.root, "supervisor.pl")
    try {
      let entry: PendingEntry
      if ("previous" in item) {
        entry = item
      } else {
        const label = item.label
        if (!label) throw new Error("plist has no Label")
        const wasLoaded = this.loadedSupervisor(label) !== null
        entry = this.add({
          backend: "launchd",
          id: item.id,
          label,
          scopeId: item.scopeId!,
          slug: item.slug!,
          previous: readFileSync(item.id, "utf-8"),
          wasLoaded,
        })
      }
      const content = this.options.hooks.launchdPlist(this.job(entry))
      const label = entry.label!

      if (!entry.wasLoaded) {
        recopyJob(this.paths, entry.scopeId, entry.slug)
        writeAtomic(entry.id, content)
        this.remove(entry)
        return
      }

      const loaded = this.loadedSupervisor(label)
      if (loaded === newSupervisor) {
        // Loaded on the new supervisor before the entry was removed.
        this.remove(entry)
        return
      }
      writeAtomic(entry.id, content)
      recopyJob(this.paths, entry.scopeId, entry.slug)
      if (loaded !== null) commandRunner().run("launchctl", ["unload", entry.id])
      try {
        commandRunner().run("launchctl", ["load", entry.id])
      } catch (error) {
        // Back on the old state until the retry.
        writeAtomic(entry.id, entry.previous)
        try {
          commandRunner().run("launchctl", ["load", entry.id])
        } catch {}
        throw error
      }
      const now = this.loadedSupervisor(label)
      if (now !== newSupervisor) throw new Error(`launchctl list ${label} shows ${now ?? "no ProgramArguments"}, not ${newSupervisor}`)
      this.remove(entry)
    } catch (error) {
      this.fail(item, error)
    }
  }

  // cron: replace only the matched command lines in the raw `crontab -l`
  // text and write it in one `crontab -` call, so every other byte stays.
  private cron(): void {
    if (this.options.platform === "win32" || !this.options.cronAvailable()) return
    let text: string
    try {
      text = readCrontab()
    } catch (error) {
      console.error(`${LOG} cannot read the crontab; retried at the next start:`, message(error))
      return
    }
    const lines = text.split("\n")
    const found = oldCronLines(this.paths, lines)
    const entries: PendingEntry[] = []
    for (const { index, blockId, timer } of found) {
      if (!timer.scopeId || !timer.slug || !existsSync(newJobPath(this.paths, timer.scopeId, timer.slug))) continue
      try {
        const replacement = this.options.hooks.cronEntry(this.job({ scopeId: timer.scopeId, slug: timer.slug }))
        const cr = lines[index].endsWith("\r") ? "\r" : ""
        entries.push({ backend: "cron", id: blockId, scopeId: timer.scopeId, slug: timer.slug, previous: lines[index] })
        lines[index] = `${replacement}${cr}`
      } catch (error) {
        this.fail(timer, error)
      }
    }
    if (entries.length === 0) return
    try {
      for (const entry of entries) this.add(entry)
      for (const entry of entries) recopyJob(this.paths, entry.scopeId, entry.slug)
      commandRunner().run("crontab", ["-"], { input: lines.join("\n") })
    } catch (error) {
      for (const entry of entries) this.fail(entry, error)
      return
    }
    for (const entry of entries) this.remove(entry)
  }
}

function liveOldRun(paths: MigrationPaths): string | undefined {
  let scopes: string[]
  try {
    scopes = readdirSync(paths.oldScopes)
  } catch {
    return undefined
  }
  for (const scope of scopes) {
    const locks = join(paths.oldScopes, scope, "locks")
    let files: string[]
    try {
      files = readdirSync(locks).filter((name) => name.endsWith(".json"))
    } catch {
      continue
    }
    for (const file of files) {
      try {
        const lock = JSON.parse(readFileSync(join(locks, file), "utf-8")) as { pid?: unknown }
        if (isPidAlive(lock.pid)) return join(locks, file)
      } catch {}
    }
  }
  return undefined
}

function writeMarker(paths: MigrationPaths, version: string, strays: OldTimer[]): void {
  const marker = {
    from: paths.oldScheduler,
    migratedAt: new Date().toISOString(),
    version,
    strays: strays.map(({ backend, id, jobPath }) => ({ backend, id, jobPath })),
  }
  writeAtomic(paths.marker, JSON.stringify(marker, null, 2))
  rmSync(paths.pending, { force: true })
}

// Runs at plugin start, before anything touches storage. Every step that does
// not finish is retried at the next start.
export function migrateState<J>(options: MigrationOptions<J>): MigrationResult {
  const paths = migrationPaths(options.home, options.root)
  if (!existsSync(paths.oldScopes)) return { outcome: "none" }
  if (existsSync(paths.marker)) return { outcome: "already-done" }

  // The old supervisor checks only its own locks, so a run still going there
  // could overlap one the new supervisor starts, and `launchctl unload` of a
  // running job ends its run.
  const live = liveOldRun(paths)
  if (live) {
    console.info(`${LOG} state migration to ${paths.root} skipped: a scheduled run is in progress (${live}); retried at the next start`)
    return { outcome: "live-run" }
  }

  try {
    if (!acquireMigrationLock(paths)) {
      console.info(`${LOG} state migration to ${paths.root} skipped: another OpenCode process is migrating it`)
      return { outcome: "locked" }
    }
  } catch (error) {
    console.error(`${LOG} cannot take the state migration lock ${paths.lock}; retried at the next start:`, message(error))
    return { outcome: "locked" }
  }

  try {
    if (existsSync(paths.marker)) return { outcome: "already-done" }
    if (!existsSync(paths.pending)) {
      if (existsSync(paths.root)) {
        if (readdirSync(paths.root).length > 0) {
          console.error(
            `${LOG} ${paths.root} exists but holds neither migrated.json nor migration-pending.json, so the state in ${paths.oldScheduler} is not copied there; move ${paths.root} aside to retry`
          )
          return { outcome: "blocked-root" }
        }
        rmdirSync(paths.root)
      }
      try {
        copyOldState(paths, options.version, options.supervisorScript)
      } catch (error) {
        console.error(`${LOG} cannot copy the state in ${paths.oldScheduler} to ${paths.root}; retried at the next start:`, message(error))
        return { outcome: "copy-failed" }
      }
    }

    // Windows tasks run the stored invocation, not the supervisor.
    if (options.platform === "win32") {
      writeMarker(paths, options.version, [])
      return { outcome: "done", remaining: 0, strays: [] }
    }

    const retarget = new Retarget(paths, options)
    const strays = retarget.run()
    const remaining = countUnfinishedTimers(paths, options.platform, options.cronAvailable)
    if (remaining > 0) return { outcome: "unfinished", remaining, strays }
    writeMarker(paths, options.version, strays)
    return { outcome: "done", remaining: 0, strays }
  } catch (error) {
    console.error(`${LOG} state migration to ${paths.root} failed; retried at the next start:`, message(error))
    return { outcome: "unfinished" }
  } finally {
    releaseMigrationLock(paths)
  }
}
