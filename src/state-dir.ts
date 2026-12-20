// Where the scheduler keeps its state, and the one-time move of state written
// by versions before 1.7.0 into the OpenCode config folder.
//
// The state root is $XDG_STATE_HOME/opencode-scheduler, else
// ~/.local/state/opencode-scheduler. The config folder may be read-only, so
// the migration copies (never moves or edits) the old state, then retargets
// the installed timers that still run the old supervisor, in place.
import {
  type Dirent,
  chmodSync,
  copyFileSync,
  existsSync,
  linkSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
  utimesSync,
  writeFileSync,
} from "fs"
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "path"
import { commandRunner } from "./host"

const LOG = "[opencode-scheduler]"
export const CRON_BEGIN = "# BEGIN opencode-scheduler "
export const CRON_END = "# END opencode-scheduler "
// Nested takeovers of claims left by dead processes, at most.
const TAKEOVER_DEPTH = 8
const CLAIM_STALE_MS = 60_000

export function opencodeConfigDir(home: string): string {
  return join(home, ".config", "opencode")
}

export interface StateRoot {
  root: string
  // Set when the root came from XDG_STATE_HOME: installed timers carry it, so
  // the `opencode run` they start resolves the same root.
  xdgStateHome?: string
  warning?: string
  // Set when even the default root lies inside the config folder (through a
  // symbolic link): nothing may be written, every tool returns this.
  unusable?: string
}

function isInside(child: string, parent: string): boolean {
  const rel = relative(parent, child)
  return rel === "" || (rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel))
}

// The path with its longest existing prefix resolved through symbolic links.
function resolveExisting(path: string): string {
  let existing = resolve(path)
  const rest: string[] = []
  while (!existsSync(existing)) {
    const parent = dirname(existing)
    if (parent === existing) return resolve(path)
    rest.unshift(basename(existing))
    existing = parent
  }
  try {
    return join(realpathSync(existing), ...rest)
  } catch {
    return resolve(path)
  }
}

function insideConfig(root: string, home: string): boolean {
  const config = opencodeConfigDir(home)
  return isInside(root, config) || isInside(resolveExisting(root), resolveExisting(config))
}

export function resolveStateRoot(env: NodeJS.ProcessEnv, home: string): StateRoot {
  const resolved = resolveXdgRoot(env, home)
  if (resolved.xdgStateHome === undefined && insideConfig(resolved.root, home)) {
    return {
      ...resolved,
      unusable: `${LOG} the state root ${resolved.root} lies inside ${opencodeConfigDir(home)} through a symbolic link, and the scheduler does not write there; point XDG_STATE_HOME at another absolute folder`,
    }
  }
  return resolved
}

function resolveXdgRoot(env: NodeJS.ProcessEnv, home: string): StateRoot {
  const fallback = join(home, ".local", "state", "opencode-scheduler")
  const xdg = env.XDG_STATE_HOME
  // The XDG spec: a relative path is invalid and is ignored.
  if (!xdg || !isAbsolute(xdg)) return { root: fallback }
  // A control character would end a unit or crontab line early.
  if (/[\0-\x1f\x7f]/.test(xdg)) {
    return { root: fallback, warning: `${LOG} XDG_STATE_HOME holds a control character; using ${fallback}` }
  }
  const root = join(resolve(xdg), "opencode-scheduler")
  const config = opencodeConfigDir(home)
  if (insideConfig(root, home)) {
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
    marker: join(root, "migrated.json"),
    pending: join(root, "migration-pending.json"),
  }
}

export function isPidAlive(pid: unknown): boolean {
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
  return raw === undefined ? undefined : pidOf(raw)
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

function olderThan(path: string, ms: number): boolean {
  try {
    return Date.now() - statSync(path).mtimeMs > ms
  } catch {
    return false
  }
}

function pidOf(content: string): number | undefined {
  const pid = Number.parseInt(content.trim(), 10)
  return Number.isInteger(pid) && pid > 0 ? pid : undefined
}

// Replaces `path`, which held `seen` (no live pid), with `own`. Only the
// process that creates the claim `<path>.takeover-<dead pid>` may replace it,
// and it re-reads `path` under that claim, so two processes that both saw the
// same dead pid cannot both take it. Nothing is removed that another process
// may own: `path` is replaced by a rename, and a claim is removed only by the
// process it names. A claim left by a dead process, or older than 60 s (a
// claim lives for milliseconds, so its pid was reused), is taken over the
// same way, one level down.
function replaceDead(path: string, seen: string, own: string, depth = 0): boolean {
  if (depth > TAKEOVER_DEPTH) return false
  const claim = `${path}.takeover-${pidOf(seen) ?? 0}`
  if (!createExclusive(claim, own)) {
    const claimSeen = readText(claim)
    if (claimSeen === undefined) return false
    if (isPidAlive(pidOf(claimSeen)) && !olderThan(claim, CLAIM_STALE_MS)) return false
    if (!replaceDead(claim, claimSeen, own, depth + 1)) return false
  }
  try {
    if (readText(path) !== seen) return false
    writeAtomic(path, own)
    return true
  } finally {
    if (readText(claim) === own) rmSync(claim, { force: true })
  }
}

export interface LockHooks {
  // Called once the lock is found held by a dead pid, before taking it over.
  beforeTakeover?: () => void
}

export function acquireMigrationLock(paths: MigrationPaths, pid = process.pid, hooks: LockHooks = {}): boolean {
  mkdirSync(dirname(paths.lock), { recursive: true, mode: 0o700 })
  const own = `${pid}\n`
  if (createExclusive(paths.lock, own)) return true
  const seen = readText(paths.lock)
  if (seen === undefined) return createExclusive(paths.lock, own)
  const holder = pidOf(seen)
  if (holder === pid) return true
  if (isPidAlive(holder)) return false
  hooks.beforeTakeover?.()
  return replaceDead(paths.lock, seen, own)
}

export function releaseMigrationLock(paths: MigrationPaths, pid = process.pid): void {
  if (readText(paths.lock) === `${pid}\n`) rmSync(paths.lock, { force: true })
}

// === COPY ===

// Copies keeping modes and timestamps, plus owner write (u+w on files, u+wx on
// folders): the old state may sit in a read-only tree, and the new state must
// take job saves, locks, run records and log appends. A symbolic link is
// copied as what it points to, so no write to the new state can follow it back
// into the config folder; a dangling one is left out.
function copyTree(src: string, dest: string, skip?: (rel: string) => boolean, rel = "", parents: string[] = []): void {
  let st = lstatSync(src)
  if (st.isSymbolicLink()) {
    try {
      st = statSync(src)
    } catch (error) {
      if (errorCode(error) === "ENOENT") return
      throw error
    }
  }
  if (st.isDirectory()) {
    const real = realpathSync(src)
    if (parents.includes(real)) throw new Error(`${src} links back to a folder it is in`)
    mkdirSync(dest)
    for (const name of readdirSync(src)) {
      const childRel = rel ? `${rel}/${name}` : name
      if (skip?.(childRel)) continue
      copyTree(join(src, name), join(dest, name), skip, childRel, [...parents, real])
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
  // Jobs (`<scopeId>/<slug>`) a timer already runs on the new supervisor:
  // their new state is the truth, never copied over again.
  live?: string[]
}

// Locks are not copied: a run of the old supervisor is not live here (the
// migration waits for none to be in progress).
function copyOldState(paths: MigrationPaths, version: string, supervisorScript: string): void {
  // Private, as the XDG spec says for a base directory it creates.
  mkdirSync(dirname(paths.root), { recursive: true, mode: 0o700 })
  const tmp = `${paths.root}.tmp-${process.pid}`
  rmSync(tmp, { recursive: true, force: true })
  mkdirSync(tmp, { mode: 0o700 })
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

// The old state is a job's truth until a timer runs it on the new supervisor:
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

// Unlike the scheduler's own listing, a folder that cannot be read throws: a
// timer the migration cannot see must keep it from finishing.
function listFiles(dir: string, prefix: string, suffix: string): string[] {
  let entries: Dirent[]
  try {
    entries = readdirSync(dir, { withFileTypes: true })
  } catch (error) {
    if (errorCode(error) === "ENOENT") return []
    throw error
  }
  return entries
    .filter((entry) => (entry.isFile() || entry.isSymbolicLink()) && entry.name.startsWith(prefix) && entry.name.endsWith(suffix))
    .map((entry) => join(dir, entry.name))
    .sort()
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

function fromBytes(text: string): string {
  return Buffer.from(text, "latin1").toString("utf-8")
}

function toBytes(text: string): string {
  return Buffer.from(text, "utf-8").toString("latin1")
}

// The user's crontab as `crontab -l` prints it; "" when there is none.
export function readCrontab(encoding: "utf-8" | "latin1" = "utf-8"): string {
  try {
    return commandRunner().run("crontab", ["-l"], { encoding })
  } catch (error) {
    const status = typeof error === "object" && error !== null ? (error as { status?: number }).status : undefined
    const stderrValue =
      typeof error === "object" && error !== null ? (error as { stderr?: string | Buffer }).stderr : undefined
    const stderr = Buffer.isBuffer(stderrValue) ? stderrValue.toString("utf-8") : (stderrValue ?? "")
    if (status === 1 && (!stderr.trim() || /no crontab/i.test(stderr))) return ""
    throw error
  }
}

interface CronLine {
  index: number
  blockId: string
  // The `#` (and the blanks around it) of a line the user commented out:
  // kept on the retargeted line, so a disabled job stays disabled.
  comment: string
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
    const comment = line.match(/^\s*#\s*/)?.[0] ?? ""
    found.push({ index, blockId, comment, timer: timerFor(paths, { backend: "cron", id: blockId, jobPath: args[at + 1] ?? "" }) })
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
      const content = readFileSync(file, "utf-8")
      const execStart = content.split(/\r?\n/).find((line) => line.startsWith("ExecStart="))
      if (!execStart) continue
      const args = quotedStrings(execStart, unescapeSystemd)
      if (args[1] !== paths.oldSupervisor) continue
      timers.push(timerFor(paths, { backend: "systemd", id: file, jobPath: args[2] ?? "" }))
    }
  }
  if (platform === "darwin") {
    for (const file of listFiles(launchAgentsDir(paths.home), "com.opencode.job.", ".plist")) {
      const content = readFileSync(file, "utf-8")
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

const PATH_PART = /^(?!\.\.?$)[^/\\]+$/

// An entry names only a file the migration itself would touch: its paths come
// from a file in the state root, not from the scheduler.
function validEntry(paths: MigrationPaths, entry: PendingEntry): boolean {
  if (typeof entry !== "object" || entry === null || typeof entry.previous !== "string") return false
  if (!PATH_PART.test(String(entry.scopeId)) || !PATH_PART.test(String(entry.slug)) || typeof entry.id !== "string") return false
  const name = basename(entry.id)
  switch (entry.backend) {
    case "systemd":
      return dirname(entry.id) === systemdUserDir(paths.home) && name.startsWith("opencode-job-") && name.endsWith(".service")
    case "launchd":
      return (
        dirname(entry.id) === launchAgentsDir(paths.home) &&
        name.startsWith("com.opencode.job.") &&
        name.endsWith(".plist") &&
        entry.label === name.slice(0, -".plist".length)
      )
    case "cron":
      return true
    default:
      return false
  }
}

function readPending(paths: MigrationPaths): PendingFile {
  const parsed = JSON.parse(readFileSync(paths.pending, "utf-8")) as Partial<PendingFile>
  const entries = Array.isArray(parsed.entries) ? parsed.entries : []
  const valid = entries.filter((entry) => validEntry(paths, entry))
  if (valid.length < entries.length) {
    console.warn(`${LOG} ${paths.pending} holds ${entries.length - valid.length} entr(ies) that name no managed timer; ignored`)
  }
  return {
    from: parsed.from ?? paths.oldScheduler,
    version: parsed.version ?? "unknown",
    createdAt: parsed.createdAt ?? new Date().toISOString(),
    entries: valid,
    live: Array.isArray(parsed.live) ? parsed.live.filter((key): key is string => typeof key === "string") : [],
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
  } catch (error) {
    // A journal that exists but cannot be read may hold unfinished entries.
    if (errorCode(error) !== "ENOENT") return 1
  }
  const ids = new Set(pending.map((entry) => entry.id))
  let old: OldTimer[]
  try {
    old = findOldTimers(paths, platform, cronAvailable)
  } catch {
    // Timers that cannot be listed may still run the old supervisor.
    return pending.length + 1
  }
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

  private recopy(entry: { scopeId: string; slug: string }): void {
    if (this.pending.live?.includes(`${entry.scopeId}/${entry.slug}`)) return
    recopyJob(this.paths, entry.scopeId, entry.slug)
  }

  // A timer of these jobs now runs the new supervisor: a second timer of the
  // same job (a systemd unit left beside a cron block) must not copy the old
  // state over the runs it records.
  private markLive(entries: { scopeId: string; slug: string }[]): void {
    const live = new Set(this.pending.live ?? [])
    for (const entry of entries) live.add(`${entry.scopeId}/${entry.slug}`)
    this.pending.live = [...live]
    this.save()
  }

  // True when systemd already runs the unit on the new supervisor: the reload
  // of an earlier start succeeded and the process ended before the entry was
  // removed.
  private systemdActive(entry: PendingEntry): boolean {
    try {
      const output = commandRunner().run("systemctl", ["--user", "show", "-p", "ExecStart", "--value", basename(entry.id)])
      return output.includes(` ${join(this.paths.root, "supervisor.pl")} `)
    } catch {
      return false
    }
  }

  private fail(entry: { backend: string; id: string }, error: unknown): void {
    console.error(`${LOG} cannot retarget ${entry.backend} timer ${entry.id} to ${this.paths.root}; retried at the next start:`, message(error))
  }

  // The strays, and whether every timer could be listed.
  run(): { strays: OldTimer[]; listed: boolean } {
    let listed = true
    // Read once: the scan and the rewrite work on the same text.
    let crontab: string | undefined
    if (this.options.platform !== "win32" && this.options.cronAvailable()) {
      try {
        // As bytes, so a line that is not UTF-8 is written back unchanged.
        crontab = readCrontab("latin1")
      } catch (error) {
        listed = false
        console.error(`${LOG} cannot read the crontab; retried at the next start:`, message(error))
      }
    }

    let old: OldTimer[]
    try {
      old = findOldTimers(
        this.paths,
        this.options.platform,
        () => crontab !== undefined,
        crontab === undefined ? undefined : fromBytes(crontab)
      )
    } catch (error) {
      listed = false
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
    if (crontab !== undefined) this.cron(crontab)
    return { strays, listed }
  }

  // systemd: copy the job again, rewrite the .service (the .timer holds no
  // path), then one daemon-reload. No enable, start or stamp removal, so a
  // disabled timer stays disabled. A job whose copy or rewrite fails gets its
  // previous unit back, so the reload never activates it.
  private systemd(items: (PendingEntry | OldTimer)[]): void {
    const ready: PendingEntry[] = []
    for (const item of items) {
      let entry: PendingEntry | undefined
      try {
        if ("previous" in item && this.systemdActive(item)) {
          this.markLive([item])
          this.remove(item)
          continue
        }
        entry =
          "previous" in item
            ? item
            : this.add({ backend: "systemd", id: item.id, scopeId: item.scopeId!, slug: item.slug!, previous: readFileSync(item.id, "utf-8") })
        this.recopy(entry)
        writeAtomic(entry.id, this.options.hooks.systemdService(this.job(entry)))
        ready.push(entry)
      } catch (error) {
        this.fail(item, error)
        if (entry && readText(entry.id) !== entry.previous) {
          try {
            writeAtomic(entry.id, entry.previous)
          } catch (restoreError) {
            this.fail(entry, restoreError)
          }
        }
      }
    }
    if (ready.length === 0) return
    try {
      commandRunner().run("systemctl", ["--user", "daemon-reload"])
    } catch (error) {
      for (const entry of ready) this.fail(entry, error)
      return
    }
    this.markLive(ready)
    for (const entry of ready) this.remove(entry)
  }

  private loadedSupervisor(label: string): string | undefined | null {
    let output: string
    try {
      output = commandRunner().run("launchctl", ["list", label])
    } catch {
      return null
    }
    // `"ProgramArguments" = ( "a"; "b"; );`, unquoted on some macOS versions.
    const block = output.match(/"?ProgramArguments"?\s*=\s*\(([\s\S]*?)\);/)
    if (!block) return undefined
    const quoted = quotedStrings(block[1], (value) => value.replace(/\\(.)/g, "$1"))
    if (quoted.length > 0) return quoted[1]
    return block[1]
      .split(";")
      .map((value) => value.trim())
      .filter(Boolean)[1]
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
        this.recopy(entry)
        writeAtomic(entry.id, content)
        this.remove(entry)
        return
      }

      const loaded = this.loadedSupervisor(label)
      if (loaded === newSupervisor) {
        // Loaded on the new supervisor before the entry was removed.
        this.markLive([entry])
        this.remove(entry)
        return
      }
      this.recopy(entry)
      writeAtomic(entry.id, content)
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
      this.markLive([entry])
      this.remove(entry)
    } catch (error) {
      this.fail(item, error)
    }
  }

  // cron: replace only the matched command lines in the raw `crontab -l`
  // text and write it in one `crontab -` call, so every other byte stays.
  private cron(text: string): void {
    // A pending block either was written (no longer in the text) or still
    // names the old supervisor and is found again below.
    for (const entry of this.entries.filter((e) => e.backend === "cron")) this.remove(entry)
    // `text` holds bytes; lines are matched as UTF-8 and written as bytes.
    const lines = text.split("\n")
    const found = oldCronLines(this.paths, lines.map(fromBytes))
    const entries: PendingEntry[] = []
    for (const { index, blockId, comment, timer } of found) {
      if (!timer.scopeId || !timer.slug || !existsSync(newJobPath(this.paths, timer.scopeId, timer.slug))) continue
      try {
        const replacement = this.options.hooks.cronEntry(this.job({ scopeId: timer.scopeId, slug: timer.slug }))
        const cr = lines[index].endsWith("\r") ? "\r" : ""
        entries.push({ backend: "cron", id: blockId, scopeId: timer.scopeId, slug: timer.slug, previous: fromBytes(lines[index]) })
        lines[index] = `${toBytes(`${comment}${replacement}`)}${cr}`
      } catch (error) {
        this.fail(timer, error)
      }
    }
    if (entries.length === 0) return
    try {
      for (const entry of entries) this.add(entry)
      for (const entry of entries) this.recopy(entry)
      commandRunner().run("crontab", ["-"], { input: lines.join("\n"), encoding: "latin1" })
    } catch (error) {
      for (const entry of entries) this.fail(entry, error)
      return
    }
    // A commented-out line runs nothing.
    this.markLive(entries.filter((entry) => !found.find((line) => line.blockId === entry.id)?.comment))
    for (const entry of entries) this.remove(entry)
  }
}

function liveOldRun(paths: MigrationPaths): string | undefined {
  // A lock that cannot be read may belong to a live run: only a missing one,
  // or one that is not JSON, counts as no run.
  let scopes: string[]
  try {
    scopes = readdirSync(paths.oldScopes)
  } catch (error) {
    if (errorCode(error) === "ENOENT") return undefined
    return paths.oldScopes
  }
  for (const scope of scopes) {
    const locks = join(paths.oldScopes, scope, "locks")
    let files: string[]
    try {
      files = readdirSync(locks).filter((name) => name.endsWith(".json"))
    } catch (error) {
      if (errorCode(error) === "ENOENT" || errorCode(error) === "ENOTDIR") continue
      return locks
    }
    for (const file of files) {
      let raw: string
      try {
        raw = readFileSync(join(locks, file), "utf-8")
      } catch (error) {
        if (errorCode(error) === "ENOENT") continue
        return join(locks, file)
      }
      try {
        const lock = JSON.parse(raw) as { pid?: unknown }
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
    const { strays, listed } = retarget.run()
    // A start that could not list every timer may have missed a stray the
    // marker must name: the next start lists them again.
    if (!listed) return { outcome: "unfinished", strays }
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
