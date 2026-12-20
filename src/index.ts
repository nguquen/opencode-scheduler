/**
 * OpenCode Scheduler Plugin
 *
 * Schedule recurring jobs using launchd (Mac), systemd (Linux), schtasks (Windows), or cron fallback.
 * State (jobs scoped by workdir, run history, logs, the supervisor) lives under
 * $XDG_STATE_HOME/opencode-scheduler, else ~/.local/state/opencode-scheduler.
 *
 * Features:
 * - Survives reboots
 * - Catches up on missed runs (if computer was asleep)
 * - Cross-platform (Mac + Linux + Windows)
 * - Working directory support for MCP configs
 * - Environment variable injection (PATH for node/npx)
 */
import type { Plugin } from "@opencode-ai/plugin"
import { tool } from "@opencode-ai/plugin"
import type { Plugin as PluginV2 } from "@opencode/plugin"

type PluginV2Context = PluginV2.Context
import { createWriteStream, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, watch, writeFileSync, unlinkSync, type FSWatcher } from "fs"
import { basename, dirname, join, resolve as resolvePath } from "path"
import { homedir } from "os"
import { execFileSync, execSync, spawn, type ChildProcess } from "child_process"
import { fileURLToPath } from "url"
import { nextCronRun, parseCronField, splitCronExpression, validateCronExpression } from "./cron"
import {
  buildOpencodeV2Args,
  migrateV2Invocations,
  validateV2Prompt,
  type JobRunSpec,
  type OpencodeRunFormat,
} from "./invocation"
import { SchedulerRpc, type JobState, type JobSummary } from "./rpc"
import { SUPERVISOR_SCRIPT } from "./supervisor"
import { commandRunner, hostPlatform } from "./host"
import {
  countUnfinishedTimers,
  migrateState,
  migrationPaths,
  opencodeConfigDir,
  resolveStateRoot,
  stateGate,
} from "./state-dir"

// The config folder is only read: the config file, and legacy jobs.
const OPENCODE_CONFIG = opencodeConfigDir(homedir())
const LEGACY_JOBS_DIR = join(OPENCODE_CONFIG, "jobs")
const SCHEDULER_CONFIG = join(OPENCODE_CONFIG, "opencode-scheduler.json")

// Everything the scheduler writes.
const STATE = resolveStateRoot(process.env, homedir())
if (STATE.warning) console.warn(STATE.warning)
const STATE_ROOT = STATE.root
const LOGS_DIR = join(STATE_ROOT, "logs")
const SCOPES_DIR = join(STATE_ROOT, "scopes")
const SUPERVISOR_PATH = join(STATE_ROOT, "supervisor.pl")
const MIGRATION = migrationPaths(homedir(), STATE_ROOT)

// Platform detection
// Set by the entry point the host calls. Decides which `opencode run` flags
// job invocations use: OpenCode 2 dropped --dir, --attach, --variant,
// --command, --port and --share.
let HOST_GENERATION: 1 | 2 = 1

function isMac(): boolean {
  return hostPlatform() === "darwin"
}

function isLinux(): boolean {
  return hostPlatform() === "linux"
}

function isWindows(): boolean {
  return hostPlatform() === "win32"
}

// launchd paths (Mac)
const LAUNCH_AGENTS_DIR = join(homedir(), "Library", "LaunchAgents")
const LAUNCHD_PREFIX = "com.opencode.job"

// systemd paths (Linux)
const SYSTEMD_USER_DIR = join(homedir(), ".config", "systemd", "user")

// Windows Task Scheduler
const WINDOWS_TASK_ROOT = "\\OpenCode"
const WINDOWS_TASK_PREFIX = "opencode-job"

// cron backend
const CRON_MANAGED_PREFIX = "opencode-scheduler"

// Ensure directory exists
function ensureDir(dir: string) {
  if (!existsSync(dir)) {
    mkdirSync(dir, { recursive: true })
  }
}

// Slugify a name
function slugify(name: string): string {
  return name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "")
}

function normalizeWorkdirPath(input: string): string {
  const trimmed = input.trim()
  if (!trimmed) return homedir()
  return resolvePath(trimmed)
}

function fnv1a64(input: string): bigint {
  // 64-bit FNV-1a
  let hash = 0xcbf29ce484222325n
  const prime = 0x100000001b3n
  const data = Buffer.from(input, "utf8")
  for (const byte of data) {
    hash ^= BigInt(byte)
    hash = (hash * prime) & 0xffffffffffffffffn
  }
  return hash
}

function fnv1a64Hex(input: string): string {
  return fnv1a64(input).toString(16).padStart(16, "0")
}

function deriveScopeId(workdir: string): string {
  const normalized = normalizeWorkdirPath(workdir)
  const base = slugify(basename(normalized)) || "workspace"
  // 48 bits of hash is enough here; keep label/unit names short.
  const suffix = fnv1a64Hex(normalized).slice(0, 12)
  return `${base}-${suffix}`
}

function scopeDir(scopeId: string): string {
  return join(SCOPES_DIR, scopeId)
}

function scopeJobsDir(scopeId: string): string {
  return join(scopeDir(scopeId), "jobs")
}

function scopeLocksDir(scopeId: string): string {
  return join(scopeDir(scopeId), "locks")
}

function scopeRunsDir(scopeId: string): string {
  return join(scopeDir(scopeId), "runs")
}

function scopeLogsDir(scopeId: string): string {
  return join(LOGS_DIR, scopeId)
}

function jobFilePath(scopeId: string, slug: string): string {
  return join(scopeJobsDir(scopeId), `${slug}.json`)
}

function scopedLogPath(scopeId: string, slug: string): string {
  return join(scopeLogsDir(scopeId), `${slug}.log`)
}

function currentScopeId(): string {
  return deriveScopeId(process.cwd())
}

function ensureSupervisorScript(): void {
  assertStateWritable()
  ensureDir(STATE_ROOT)
  try {
    if (readFileSync(SUPERVISOR_PATH, "utf-8") === SUPERVISOR_SCRIPT) return
  } catch {}
  // Atomic, so a timer firing mid-write never runs a partial script.
  const tmp = `${SUPERVISOR_PATH}.tmp.${process.pid}`
  writeFileSync(tmp, SUPERVISOR_SCRIPT)
  renameSync(tmp, SUPERVISOR_PATH)
}

// Installed jobs run whatever supervisor.pl is on disk, so bring it up to date
// when the plugin loads rather than waiting for the next schedule_job.
function refreshSupervisorScript(): void {
  if (stateBlocked() || !existsSync(SUPERVISOR_PATH)) return
  try {
    ensureSupervisorScript()
  } catch (error) {
    console.error("[opencode-scheduler] cannot update supervisor.pl:", error)
  }
}

// Jobs created before 1.6.4 on OpenCode 2 stored `run … -- <prompt words>`,
// which OpenCode 2 sends as the prompt twice. supervisor.pl only executes the
// stored invocation, so rewrite it when the plugin loads.
function migrateStoredInvocations(): void {
  if (stateBlocked()) return
  try {
    migrateV2Invocations(SCOPES_DIR, (raw) => {
      const job = normalizeJob(raw)
      if (!job) throw new Error("not a job")
      return normalizeRunSpec(getJobRun(job))
    })
  } catch (error) {
    console.error("[opencode-scheduler] cannot migrate job invocations:", error)
  }
}

// === STATE MIGRATION ===

// Versions before 1.7.0 kept their state in the config folder. It is copied
// to the state root once, at plugin start (see state-dir.ts).
function runStateMigration(): void {
  try {
    migrateState({
      home: homedir(),
      root: STATE_ROOT,
      platform: hostPlatform(),
      version: loadPackageInfo().version,
      supervisorScript: SUPERVISOR_SCRIPT,
      cronAvailable: isCronAvailable,
      hooks: {
        loadJob: loadMigratedJob,
        systemdService: createSystemdService,
        launchdPlist: createLaunchdPlist,
        cronEntry: createCronEntry,
      },
    })
  } catch (error) {
    console.error("[opencode-scheduler] state migration failed; retried at the next start:", error)
  }
}

// Reads a migrated job without creating storage. Scope and slug come from its
// path, so the timer keeps naming the same job file.
function loadMigratedJob(scopeId: string, slug: string): Job | null {
  const path = jobFilePath(scopeId, slug)
  if (!existsSync(path)) return null
  try {
    const job = normalizeJob(JSON.parse(readFileSync(path, "utf-8")))
    return job ? { ...job, scopeId, slug } : null
  } catch {
    return null
  }
}

// True while nothing may create or change the state root: another process is
// migrating it, or the old state is not copied yet.
function stateBlocked(): boolean {
  const gate = stateGate(MIGRATION).kind
  return gate === "in-progress" || gate === "not-copied"
}

function assertStateWritable(): void {
  const blocked = stateGateMessage("list_jobs")
  if (blocked) throw new Error(blocked)
}

function unfinishedTimerCount(): number {
  return countUnfinishedTimers(MIGRATION, hostPlatform(), isCronAvailable)
}

const STORAGE_TOOLS = new Set([
  "schedule_job",
  "list_jobs",
  "get_job",
  "update_job",
  "delete_job",
  "cleanup_global",
  "run_job",
  "job_logs",
])
const MUTATING_TOOLS = new Set(["schedule_job", "update_job", "delete_job", "run_job", "cleanup_global"])

function unfinishedMessage(count: number): string {
  return `the scheduler state migration to ${STATE_ROOT} is not finished: ${count} timer(s) still use the old supervisor; it is retried at the next plugin start`
}

// The error a tool returns instead of running, or undefined when it may run.
function stateGateMessage(name: string): string | undefined {
  if (!STORAGE_TOOLS.has(name)) return undefined
  const gate = stateGate(MIGRATION)
  switch (gate.kind) {
    case "in-progress":
      return `State migration in progress: OpenCode process ${gate.pid} is moving the scheduler state to ${STATE_ROOT}. Try again in a moment.`
    case "not-copied":
      return `The scheduler state migration has not finished: the state in ${MIGRATION.oldScheduler} is not copied to ${STATE_ROOT} yet. It is retried at the next plugin start.`
    case "unfinished":
      if (!MUTATING_TOOLS.has(name)) return undefined
      return `Jobs cannot be changed yet: ${unfinishedMessage(unfinishedTimerCount())}.`
    default:
      return undefined
  }
}

function stateWarningLine(): string | undefined {
  if (stateGate(MIGRATION).kind !== "unfinished") return undefined
  return `Note: ${unfinishedMessage(unfinishedTimerCount())}.`
}

// Job type

type SchedulerEnvConfig = {
  preserve?: string[]
  set?: Record<string, string>
  preserveOpencodeEnv?: boolean
}

type SchedulerConfig = {
  env?: SchedulerEnvConfig
}

type JobInvocation = {
  command: string
  args: string[]
}

interface Job {
  // Scope isolates jobs per opencode "owner" (usually the workspace workdir).
  // Jobs scheduled from different workdirs should not collide.
  scopeId?: string

  slug: string
  name: string
  schedule: string

  // Legacy fields (kept for backward compatibility)
  prompt?: string
  attachUrl?: string

  // Preferred run specification (maps to `opencode run` flags)
  run?: JobRunSpec

  // Snapshot of the command line the OS scheduler should execute.
  // This keeps scheduled runs stable even if run/prompt is updated.
  invocation?: JobInvocation

  // Reliability knobs (optional)
  timeoutSeconds?: number

  source?: string
  workdir?: string
  createdAt: string
  updatedAt?: string
  lastRunAt?: string
  lastRunExitCode?: number
  lastRunError?: string
  lastRunSource?: "manual" | "scheduled"
  lastRunStatus?: "running" | "success" | "failed"
}

type OutputFormat = "text" | "json"

interface ToolResult<T = unknown> {
  success: boolean
  output: string
  shouldContinue: boolean
  data?: T
}

function normalizeFormat(format?: string): OutputFormat {
  return format === "json" ? "json" : "text"
}

function formatToolResult<T>(format: OutputFormat, result: ToolResult<T>): string {
  return format === "json" ? JSON.stringify(result, null, 2) : result.output
}

function okResult<T>(format: OutputFormat, output: string, data?: T): string {
  return formatToolResult(format, { success: true, output, shouldContinue: false, data })
}

function errorResult<T>(format: OutputFormat, output: string, data?: T): string {
  return formatToolResult(format, { success: false, output, shouldContinue: true, data })
}

// === Built-in Skills ===

interface BuiltinSkill {
  name: string
  description: string
  suggestedPath: string
  files: Record<string, string>
}

const SCHEDULED_JOB_BEST_PRACTICES_SKILL: BuiltinSkill = {
  name: "scheduled-job-best-practices",
  description: "Patterns for resilient, non-interactive scheduled opencode jobs",
  suggestedPath: ".opencode/skill/scheduled-job-best-practices/SKILL.md",
  files: {
    "SKILL.md": `---
name: scheduled-job-best-practices
description: Patterns for resilient, non-interactive scheduled opencode jobs
---

## Use This Skill

Put this line at the very top of any scheduled job prompt:

@scheduled-job-best-practices

Then write your task below it.

## Core Principles

1. **No magic injection.** Do not assume placeholders like __TODAY__ exist. Compute runtime values using tools (bash) during the run.
2. **Non-interactive.** Scheduled jobs must not rely on QR codes, manual logins, or confirmation dialogs.
3. **Idempotent.** Make reruns safe (maintain a seen/state file; avoid duplicate messages).
4. **Observable.** Print a short summary at the end with status + outputs.
5. **Minimal side effects.** Write durable artifacts under outputs/ in the job workdir.

## Runtime Values: Dates

If you need local dates, compute them at runtime.

### macOS

~~~bash
TODAY="$(date +%F)"
TOMORROW="$(date -v+1d +%F)"
~~~

### Linux

~~~bash
TODAY="$(date +%F)"
TOMORROW="$(date -d 'tomorrow' +%F)"
~~~

### Portable snippet

~~~bash
if [ "$(uname)" = "Darwin" ]; then
  TODAY="$(date +%F)"
  TOMORROW="$(date -v+1d +%F)"
else
  TODAY="$(date +%F)"
  TOMORROW="$(date -d 'tomorrow' +%F)"
fi
~~~

If timezone matters, set TZ explicitly (example: TZ=America/Los_Angeles date +%F).

## Preflight Checklist

Before doing any expensive work:

- Confirm required tools are available (browser, network, etc).
- Confirm required env vars exist (source .env only if needed).
- If a dependency is missing/offline, stop early and emit a single concise reason.

## Notifications (Telegram)

Prefer the Telegram Bot API (non-interactive) over web.telegram.org.

## Output Contract

End every run with a compact summary:

- Status: success | skipped | failed
- Reason (1 line)
- Outputs written (paths)
- Notifications sent (message_id, chat_id) if applicable

## Idempotency Pattern

When notifying about “new” items (deals, alerts, etc.):

- Store a seen list in outputs/<job>/seen.json
- Only notify on items not in seen.json
- Update seen.json after sending
`,
  },
}

const BUILTIN_SKILLS: Record<string, BuiltinSkill> = {
  [SCHEDULED_JOB_BEST_PRACTICES_SKILL.name]: SCHEDULED_JOB_BEST_PRACTICES_SKILL,
}

const SKILL_ALIASES: Record<string, string> = {
  "job-best-practices": SCHEDULED_JOB_BEST_PRACTICES_SKILL.name,
  "scheduled-jobs": SCHEDULED_JOB_BEST_PRACTICES_SKILL.name,
  scheduler: SCHEDULED_JOB_BEST_PRACTICES_SKILL.name,
}

function normalizeSkillName(name?: string): string {
  const trimmed = (name ?? "").trim()
  if (!trimmed) return SCHEDULED_JOB_BEST_PRACTICES_SKILL.name
  return SKILL_ALIASES[trimmed] ?? trimmed
}

function getBuiltinSkill(name?: string): BuiltinSkill | undefined {
  return BUILTIN_SKILLS[normalizeSkillName(name)]
}

function listBuiltinSkills(): BuiltinSkill[] {
  return Object.values(BUILTIN_SKILLS)
}

function installBuiltinSkill(skill: BuiltinSkill, rootDir: string, overwrite = false): { directory: string; files: string[] } {
  const installRoot = rootDir.trim()
  if (!installRoot) {
    throw new Error("Install directory cannot be empty.")
  }

  if (!existsSync(installRoot)) {
    throw new Error(`Directory not found: ${installRoot}`)
  }

  const relativeDir = dirname(skill.suggestedPath)
  const installDir = join(installRoot, relativeDir)
  ensureDir(installDir)

  const files: string[] = []
  for (const [filename, content] of Object.entries(skill.files)) {
    const targetPath = join(installDir, filename)
    if (existsSync(targetPath) && !overwrite) {
      throw new Error(`File already exists: ${targetPath} (pass overwrite=true to replace)`)
    }
    writeFileSync(targetPath, `${content.trimEnd()}\n`)
    files.push(targetPath)
  }

  return { directory: installDir, files }
}

function loadPackageInfo(): { name: string; version: string } {
  const fallback = { name: "opencode-scheduler", version: "unknown" }
  try {
    const packagePath = join(dirname(fileURLToPath(import.meta.url)), "..", "package.json")
    const raw = readFileSync(packagePath, "utf-8")
    const parsed = JSON.parse(raw) as { name?: string; version?: string }
    return {
      name: typeof parsed.name === "string" ? parsed.name : fallback.name,
      version: typeof parsed.version === "string" ? parsed.version : fallback.version,
    }
  } catch {
    return fallback
  }
}

// Find opencode binary
function findOpencode(): string {
  // Allow explicit override for edge cases (multiple installs, etc.)
  const override = process.env.OPENCODE_SCHEDULER_OPENCODE_PATH?.trim()
  if (override) return override

  // Prefer PATH resolution so the scheduler uses the same `opencode` as the user.
  // This fixes cases where an old install exists at ~/.opencode/bin/opencode.
  try {
    const resolved = execSync("command -v opencode", {
      env: { ...process.env, PATH: getEnhancedPath() + ":" + (process.env.PATH ?? "") },
      stdio: ["ignore", "pipe", "ignore"],
    })
      .toString()
      .trim()

    if (resolved) {
      // If command -v returns a path, prefer it.
      if (resolved.includes("/")) return resolved
      // Fallback: let the OS resolve via PATH at runtime.
      return "opencode"
    }
  } catch {
    // ignore
  }

  // Fallbacks (common install locations)
  const paths = [
    "/opt/homebrew/bin/opencode",
    "/usr/local/bin/opencode",
    join(homedir(), ".opencode", "bin", "opencode"),
  ]

  for (const p of paths) {
    if (existsSync(p)) {
      return p
    }
  }

  return "opencode" // hope it's in PATH
}

// Get PATH that includes common locations for node/npx
function getEnhancedPath(): string {
  const paths = [
    "/opt/homebrew/bin",
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
    "/usr/sbin",
    "/sbin",
  ]
  return paths.join(":")
}

function expandLaunchdEntries(
  entries: Record<string, number>[],
  key: string,
  values: number[] | null
): Record<string, number>[] {
  if (!values) return entries
  const expanded: Record<string, number>[] = []
  for (const entry of entries) {
    for (const value of values) {
      expanded.push({ ...entry, [key]: value })
    }
  }
  return expanded
}

function buildLaunchdCalendars(
  minuteValues: number[] | null,
  hourValues: number[] | null,
  dayValues: number[] | null,
  monthValues: number[] | null,
  weekdayValues: number[] | null
): Record<string, number>[] {
  let entries: Record<string, number>[] = [{}]
  entries = expandLaunchdEntries(entries, "Minute", minuteValues)
  entries = expandLaunchdEntries(entries, "Hour", hourValues)
  entries = expandLaunchdEntries(entries, "Day", dayValues)
  entries = expandLaunchdEntries(entries, "Month", monthValues)
  entries = expandLaunchdEntries(entries, "Weekday", weekdayValues)
  return entries
}

function cronToLaunchdCalendars(cron: string): Record<string, number>[] {
  const [minute, hour, dayOfMonth, month, dayOfWeek] = splitCronExpression(cron)
  const minuteValues = parseCronField(minute, 0, 59, "minute")
  const hourValues = parseCronField(hour, 0, 23, "hour")
  const dayValues = parseCronField(dayOfMonth, 1, 31, "day of month")
  const monthValues = parseCronField(month, 1, 12, "month")
  const weekdayValues = parseCronField(dayOfWeek, 0, 7, "day of week", true)

  if (dayValues && weekdayValues) {
    return [
      ...buildLaunchdCalendars(minuteValues, hourValues, dayValues, monthValues, null),
      ...buildLaunchdCalendars(minuteValues, hourValues, null, monthValues, weekdayValues),
    ]
  }

  return buildLaunchdCalendars(minuteValues, hourValues, dayValues, monthValues, weekdayValues)
}

function escapePlistString(value: string): string {
  return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
}

// The environment every installed timer sets: PATH, and XDG_STATE_HOME when the
// state root came from it, so the `opencode run` a timer starts resolves the
// same root.
function timerEnvironment(): [string, string][] {
  const env: [string, string][] = [["PATH", getEnhancedPath()]]
  if (STATE.xdgStateHome) env.push(["XDG_STATE_HOME", STATE.xdgStateHome])
  return env
}

// systemd expands %-specifiers in most settings.
function escapeSystemdSpecifiers(value: string): string {
  return value.replace(/%/g, "%%")
}

// A quoted word of ExecStart= or Environment=. ExecStart= also expands $VAR.
function escapeSystemdArg(value: string, options: { dollar?: boolean } = {}): string {
  const escaped = escapeSystemdSpecifiers(value.replace(/\\/g, "\\\\").replace(/"/g, '\\"'))
  return options.dollar ? escaped.replace(/\$/g, "$$$$") : escaped
}

function renderLaunchdCalendar(calendar: Record<string, number>): string {
  return Object.entries(calendar)
    .map(([key, value]) => `    <key>${key}</key>\n    <integer>${value}</integer>`)
    .join("\n")
}

const SYSTEMD_WEEKDAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]

function formatSystemdValue(value: number, size: number): string {
  return value.toString().padStart(size, "0")
}

function cronToSystemdCalendars(cron: string): string[] {
  const [minute, hour, dayOfMonth, month, dayOfWeek] = splitCronExpression(cron)
  const minuteValues = parseCronField(minute, 0, 59, "minute")
  const hourValues = parseCronField(hour, 0, 23, "hour")
  const dayValues = parseCronField(dayOfMonth, 1, 31, "day of month")
  const monthValues = parseCronField(month, 1, 12, "month")
  const weekdayValues = parseCronField(dayOfWeek, 0, 7, "day of week", true)

  const minutes = minuteValues ? minuteValues.map((value) => formatSystemdValue(value, 2)) : ["*"]
  const hours = hourValues ? hourValues.map((value) => formatSystemdValue(value, 2)) : ["*"]
  const days = dayValues ? dayValues.map((value) => formatSystemdValue(value, 2)) : ["*"]
  const months = monthValues ? monthValues.map((value) => formatSystemdValue(value, 2)) : ["*"]
  const weekdays = weekdayValues
    ? weekdayValues.map((value) => SYSTEMD_WEEKDAYS[value] ?? "*")
    : ["*"]

  const calendars: string[] = []

  const buildCalendars = (domValues: string[], dowValues: string[]) => {
    for (const minuteValue of minutes) {
      for (const hourValue of hours) {
        for (const domValue of domValues) {
          for (const monthValue of months) {
            for (const dowValue of dowValues) {
              calendars.push(
                dowValue === "*"
                  ? `*-${monthValue}-${domValue} ${hourValue}:${minuteValue}:00`
                  : `${dowValue} *-${monthValue}-${domValue} ${hourValue}:${minuteValue}:00`
              )
            }
          }
        }
      }
    }
  }

  if (dayValues && weekdayValues) {
    buildCalendars(days, ["*"])
    buildCalendars(["*"], weekdays)
  } else {
    buildCalendars(days, weekdays)
  }

  return calendars
}

const WINDOWS_WEEKDAYS = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"]
const WINDOWS_MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]

interface WindowsTaskDefinition {
  name: string
  args: string[]
}

interface WindowsCronPlan {
  schedule: "MINUTE" | "HOURLY" | "DAILY" | "WEEKLY" | "MONTHLY"
  modifier?: string
  weekdays?: string
  days?: string
  months?: string
  startTime: string
}

function pad2(value: number): string {
  return value.toString().padStart(2, "0")
}

function formatStartTime(hour: number, minute: number): string {
  return `${pad2(hour)}:${pad2(minute)}`
}

function windowsTaskBaseName(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  return `${WINDOWS_TASK_PREFIX}-${scopeId}-${job.slug}`
}

function windowsTaskName(baseName: string, index: number, total: number): string {
  const suffix = total > 1 ? `-${index + 1}` : ""
  return `${WINDOWS_TASK_ROOT}\\${baseName}${suffix}`
}

function quoteWindowsArg(value: string): string {
  if (!/[\s"]/u.test(value)) return value
  return `"${value.replace(/"/g, '""')}"`
}

function getWindowsInvocation(job: Job): JobInvocation {
  const invocation = job.invocation ?? buildOpencodeArgs(job)
  return invocation
}

function buildWindowsTaskCommand(job: Job): string {
  const invocation = getWindowsInvocation(job)
  return [invocation.command, ...invocation.args].map((arg) => quoteWindowsArg(arg)).join(" ")
}

function maybeStep(field: string): number | null {
  const match = field.match(/^\*\/(\d+)$/)
  if (!match) return null
  const step = parseInt(match[1], 10)
  return Number.isFinite(step) && step > 0 ? step : null
}

function ensureWindowsRepresentable(cron: string): WindowsCronPlan[] {
  const [minuteField, hourField, dayField, monthField, weekdayField] = splitCronExpression(cron)

  const minuteStep = maybeStep(minuteField)
  const hourStep = maybeStep(hourField)

  if (minuteField === "*" && hourField === "*" && dayField === "*" && monthField === "*" && weekdayField === "*") {
    return [{ schedule: "MINUTE", modifier: "1", startTime: "00:00" }]
  }

  if (minuteStep !== null && hourField === "*" && dayField === "*" && monthField === "*" && weekdayField === "*") {
    if (minuteStep > 1439) {
      throw new Error(
        `Windows Task Scheduler supports at most every 1439 minutes. Use ${minuteStep} with a smaller value or switch to an hourly/daily cron.`
      )
    }
    return [{ schedule: "MINUTE", modifier: String(minuteStep), startTime: "00:00" }]
  }

  const minuteValues = parseCronField(minuteField, 0, 59, "minute")
  const hourValues = parseCronField(hourField, 0, 23, "hour")
  const dayValues = parseCronField(dayField, 1, 31, "day of month")
  const monthValues = parseCronField(monthField, 1, 12, "month")
  const weekdayValues = parseCronField(weekdayField, 0, 7, "day of week", true)

  if (hourStep !== null && minuteValues && minuteValues.length === 1 && dayField === "*" && monthField === "*" && weekdayField === "*") {
    return [{ schedule: "HOURLY", modifier: String(hourStep), startTime: formatStartTime(0, minuteValues[0]) }]
  }

  if (!minuteValues || minuteValues.length === 0 || !hourValues || hourValues.length === 0) {
    throw new Error(
      "Windows Task Scheduler requires explicit minute and hour values for this cron expression. Use formats like '0 9 * * *', '30 8 * * 1', '*/15 * * * *', or '0 */6 * * *'."
    )
  }

  if (monthValues && weekdayValues) {
    throw new Error(
      "Windows Task Scheduler cannot combine specific months with day-of-week constraints in cron. Split this into multiple jobs (for example: one monthly job and one weekly job)."
    )
  }

  if (monthValues && !dayValues) {
    throw new Error(
      "Windows Task Scheduler cannot represent 'every day in selected months'. Use explicit day-of-month values (for example '0 9 1,15 1,7 *') or create separate jobs."
    )
  }

  const plans: WindowsCronPlan[] = []
  for (const minute of minuteValues) {
    for (const hour of hourValues) {
      const startTime = formatStartTime(hour, minute)

      if (dayValues && weekdayValues) {
        plans.push({
          schedule: "MONTHLY",
          days: dayValues.join(","),
          months: monthValues ? monthValues.map((value) => WINDOWS_MONTHS[value - 1]).join(",") : undefined,
          startTime,
        })
        plans.push({
          schedule: "WEEKLY",
          weekdays: weekdayValues.map((value) => WINDOWS_WEEKDAYS[value]).join(","),
          startTime,
        })
      } else if (weekdayValues) {
        plans.push({
          schedule: "WEEKLY",
          weekdays: weekdayValues.map((value) => WINDOWS_WEEKDAYS[value]).join(","),
          startTime,
        })
      } else if (dayValues) {
        plans.push({
          schedule: "MONTHLY",
          days: dayValues.join(","),
          months: monthValues ? monthValues.map((value) => WINDOWS_MONTHS[value - 1]).join(",") : undefined,
          startTime,
        })
      } else if (monthValues) {
        throw new Error(
          "Windows Task Scheduler cannot represent month-only cron constraints without day-of-month. Use explicit days or create separate jobs."
        )
      } else {
        plans.push({ schedule: "DAILY", startTime })
      }
    }
  }

  return plans
}

function cronToWindowsTaskDefinitions(job: Job): WindowsTaskDefinition[] {
  const plans = ensureWindowsRepresentable(job.schedule)
  const baseName = windowsTaskBaseName(job)
  const command = buildWindowsTaskCommand(job)

  return plans.map((plan, index) => {
    const args = ["/Create", "/F", "/TN", windowsTaskName(baseName, index, plans.length), "/TR", command, "/SC", plan.schedule]

    if (plan.modifier) {
      args.push("/MO", plan.modifier)
    }

    if (plan.weekdays) {
      args.push("/D", plan.weekdays)
    }

    if (plan.days) {
      args.push("/D", plan.days)
    }

    if (plan.months) {
      args.push("/M", plan.months)
    }

    args.push("/ST", plan.startTime)
    return { name: windowsTaskName(baseName, index, plans.length), args }
  })
}

// === LAUNCHD (Mac) ===

function createLaunchdPlist(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const label = `${LAUNCHD_PREFIX}.${scopeId}.${job.slug}`
  const logFilePath = scopedLogPath(scopeId, job.slug)
  const jobPath = jobFilePath(scopeId, job.slug)

  const calendars = cronToLaunchdCalendars(job.schedule)
  const calendarXml =
    calendars.length === 1
      ? `  <dict>\n${renderLaunchdCalendar(calendars[0])}\n  </dict>`
      : `  <array>\n${calendars
          .map((calendar) => `  <dict>\n${renderLaunchdCalendar(calendar)}\n  </dict>`)
          .join("\n")}\n  </array>`

  const programArgumentsXml = [
    `    <string>${escapePlistString("/usr/bin/perl")}</string>`,
    `    <string>${escapePlistString(SUPERVISOR_PATH)}</string>`,
    `    <string>${escapePlistString(jobPath)}</string>`,
  ].join("\n")

  // Use workdir if specified, otherwise default to home directory
  const workdir = job.workdir || homedir()
  const enhancedPath = getEnhancedPath()
  const environmentXml = timerEnvironment()
    .map(([key, value]) => `    <key>${key}</key>\n    <string>${escapePlistString(value)}</string>`)
    .join("\n")

  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${label}</string>
  
  <key>WorkingDirectory</key>
  <string>${escapePlistString(workdir)}</string>
  
  <key>EnvironmentVariables</key>
  <dict>
${environmentXml}
  </dict>
  
  <key>ProgramArguments</key>
  <array>
${programArgumentsXml}
  </array>
  
  <key>StartCalendarInterval</key>
${calendarXml}
  
  <key>StandardOutPath</key>
  <string>${escapePlistString(logFilePath)}</string>
  
  <key>StandardErrorPath</key>
  <string>${escapePlistString(logFilePath)}</string>
  
  <key>RunAtLoad</key>
  <false/>
</dict>
</plist>`
}


function installLaunchdJob(job: Job): void {
  ensureDir(LAUNCH_AGENTS_DIR)
  ensureDir(LOGS_DIR)

  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  ensureDir(scopeLogsDir(scopeId))
  ensureSupervisorScript()

  const legacyLabel = `${LAUNCHD_PREFIX}.${job.slug}`
  const legacyPlistPath = join(LAUNCH_AGENTS_DIR, `${legacyLabel}.plist`)

  const label = `${LAUNCHD_PREFIX}.${scopeId}.${job.slug}`
  const plistPath = join(LAUNCH_AGENTS_DIR, `${label}.plist`)

  // Unload if exists
  try {
    commandRunner().run("launchctl", ["unload", plistPath])
  } catch {}

  // Also unload legacy label (pre-scope)
  if (existsSync(legacyPlistPath)) {
    try {
      commandRunner().run("launchctl", ["unload", legacyPlistPath])
    } catch {}
  }

  // Write plist
  const plist = createLaunchdPlist(job)
  writeFileSync(plistPath, plist)

  // Load
  commandRunner().run("launchctl", ["load", plistPath])
}

function uninstallLaunchdJob(job: Job): void {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const scopedLabel = `${LAUNCHD_PREFIX}.${scopeId}.${job.slug}`
  const scopedPlistPath = join(LAUNCH_AGENTS_DIR, `${scopedLabel}.plist`)

  const legacyLabel = `${LAUNCHD_PREFIX}.${job.slug}`
  const legacyPlistPath = join(LAUNCH_AGENTS_DIR, `${legacyLabel}.plist`)

  for (const plistPath of [scopedPlistPath, legacyPlistPath]) {
    if (!existsSync(plistPath)) continue
    try {
      commandRunner().run("launchctl", ["unload", plistPath])
    } catch {}
    try {
      unlinkSync(plistPath)
    } catch {}
  }
}

// === SYSTEMD (Linux) ===

function createSystemdService(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const logFilePath = scopedLogPath(scopeId, job.slug)
  const jobPath = jobFilePath(scopeId, job.slug)
  const workdir = job.workdir || homedir()

  const execStart = ["/usr/bin/perl", SUPERVISOR_PATH, jobPath]
    .map((arg) => `"${escapeSystemdArg(arg, { dollar: true })}"`)
    .join(" ")
  const environment = timerEnvironment()
    .map(([key, value]) => `Environment="${escapeSystemdArg(`${key}=${value}`)}"`)
    .join("\n")
  const logPath = escapeSystemdSpecifiers(logFilePath)

  return `[Unit]
Description=OpenCode Job: ${escapeSystemdSpecifiers(job.name)}

[Service]
Type=oneshot
WorkingDirectory=${escapeSystemdSpecifiers(workdir)}
${environment}
ExecStart=${execStart}
StandardOutput=append:${logPath}
StandardError=append:${logPath}

[Install]
WantedBy=default.target
`
}

function createSystemdTimer(job: Job): string {
  const calendars = cronToSystemdCalendars(job.schedule)
  const calendarLines = calendars.map((calendar) => `OnCalendar=${calendar}`).join("\n")

  return `[Unit]
Description=Timer for OpenCode Job: ${job.name}

[Timer]
${calendarLines}
Persistent=true

[Install]
WantedBy=timers.target
`
}

function installSystemdJob(job: Job): void {
  ensureDir(SYSTEMD_USER_DIR)
  ensureDir(LOGS_DIR)

  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  ensureDir(scopeLogsDir(scopeId))
  ensureSupervisorScript()

  const servicePath = join(SYSTEMD_USER_DIR, `opencode-job-${scopeId}-${job.slug}.service`)
  const timerPath = join(SYSTEMD_USER_DIR, `opencode-job-${scopeId}-${job.slug}.timer`)

  // A new job must not inherit the last-run stamp of a deleted job with the
  // same name (older versions left it behind): Persistent=true would treat
  // the slots since then as missed and run immediately.
  if (!existsSync(timerPath)) {
    removeSystemdTimerStamp(`opencode-job-${scopeId}-${job.slug}.timer`)
  }

  // Also stop/disable legacy units (pre-scope)
  try {
    commandRunner().run("systemctl", ["--user", "stop", `opencode-job-${job.slug}.timer`])
    commandRunner().run("systemctl", ["--user", "disable", `opencode-job-${job.slug}.timer`])
  } catch {}

  // Write service and timer
  writeFileSync(servicePath, createSystemdService(job))
  writeFileSync(timerPath, createSystemdTimer(job))

  // Reload and enable
  commandRunner().run("systemctl", ["--user", "daemon-reload"])
  commandRunner().run("systemctl", ["--user", "enable", `opencode-job-${scopeId}-${job.slug}.timer`])
  commandRunner().run("systemctl", ["--user", "start", `opencode-job-${scopeId}-${job.slug}.timer`])
}

// Persistent=true timers keep their last trigger time here. It outlives the
// unit files, so it has to be removed explicitly.
function removeSystemdTimerStamp(timerUnit: string): void {
  try {
    commandRunner().run("systemctl", ["--user", "clean", "--what=state", timerUnit])
  } catch {}
  const dataHome = process.env.XDG_DATA_HOME || join(homedir(), ".local", "share")
  try {
    rmSync(join(dataHome, "systemd", "timers", `stamp-${timerUnit}`), { force: true })
  } catch {}
}

function uninstallSystemdJob(job: Job): void {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())

  const scopedTimerUnit = `opencode-job-${scopeId}-${job.slug}.timer`
  const legacyTimerUnit = `opencode-job-${job.slug}.timer`

  for (const timerUnit of [scopedTimerUnit, legacyTimerUnit]) {
    for (const action of ["stop", "disable"]) {
      try {
        commandRunner().run("systemctl", ["--user", action, timerUnit])
      } catch {}
    }
    removeSystemdTimerStamp(timerUnit)
  }

  const scopedServicePath = join(SYSTEMD_USER_DIR, `opencode-job-${scopeId}-${job.slug}.service`)
  const scopedTimerPath = join(SYSTEMD_USER_DIR, `opencode-job-${scopeId}-${job.slug}.timer`)
  const legacyServicePath = join(SYSTEMD_USER_DIR, `opencode-job-${job.slug}.service`)
  const legacyTimerPath = join(SYSTEMD_USER_DIR, `opencode-job-${job.slug}.timer`)

  for (const p of [scopedServicePath, scopedTimerPath, legacyServicePath, legacyTimerPath]) {
    if (existsSync(p)) {
      try {
        unlinkSync(p)
      } catch {}
    }
  }

  try {
    commandRunner().run("systemctl", ["--user", "daemon-reload"])
  } catch {}
}

// === WINDOWS TASK SCHEDULER ===

function installWindowsJob(job: Job): void {
  // Remove stale task variants before (re)creating current definitions.
  uninstallWindowsJob(job)

  const taskDefinitions = cronToWindowsTaskDefinitions(job)
  for (const task of taskDefinitions) {
    commandRunner().run("schtasks", task.args)
  }
}

function uninstallWindowsJob(job: Job): void {
  const candidates = new Set<string>()
  const scopedBase = windowsTaskBaseName(job)
  const legacyBase = `${WINDOWS_TASK_PREFIX}-${job.slug}`

  for (let i = 0; i < 64; i += 1) {
    const suffix = i === 0 ? "" : `-${i + 1}`
    candidates.add(`${WINDOWS_TASK_ROOT}\\${scopedBase}${suffix}`)
    candidates.add(`${WINDOWS_TASK_ROOT}\\${legacyBase}${suffix}`)
  }

  for (const taskName of candidates) {
    try {
      commandRunner().run("schtasks", ["/Delete", "/TN", taskName, "/F"])
    } catch {}
  }
}

// === CROSS-PLATFORM ===

type SchedulerBackend = "launchd" | "systemd" | "schtasks" | "cron"

function isCommandAvailable(command: string): boolean {
  return commandRunner().exists(command, { env: buildRunEnvironment() })
}

function isSystemdUserAvailable(): boolean {
  if (!isLinux()) return false
  if (!isCommandAvailable("systemctl")) return false
  try {
    commandRunner().run("systemctl", ["--user", "show-environment"], { env: buildRunEnvironment() })
    return true
  } catch {
    return false
  }
}

function isCronAvailable(): boolean {
  if (isWindows()) return false
  return isCommandAvailable("crontab")
}

function cronBlockId(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  return `${scopeId}:${job.slug}`
}

function cronLegacyBlockId(job: Job): string {
  return `legacy:${job.slug}`
}

function cronBlockStart(id: string): string {
  return `# BEGIN ${CRON_MANAGED_PREFIX} ${id}`
}

function cronBlockEnd(id: string): string {
  return `# END ${CRON_MANAGED_PREFIX} ${id}`
}

function shellEscapeDoubleQuoted(value: string): string {
  return value.replace(/(["\\$`])/g, "\\$1")
}

function readUserCrontab(): string {
  try {
    return commandRunner().run("crontab", ["-l"])
  } catch (error) {
    const status = typeof error === "object" && error !== null ? (error as { status?: number }).status : undefined
    const stderrValue =
      typeof error === "object" && error !== null && "stderr" in error
        ? (error as { stderr?: string | Buffer }).stderr
        : undefined
    const stderr = Buffer.isBuffer(stderrValue) ? stderrValue.toString("utf-8") : (stderrValue ?? "")
    const noCrontab = status === 1 && (!stderr.trim() || /no crontab/i.test(stderr))
    if (noCrontab) return ""
    throw error
  }
}

function writeUserCrontab(content: string): void {
  const normalized = content.trim()
  const input = normalized ? `${normalized}\n` : ""
  commandRunner().run("crontab", ["-"], { input })
}

function stripManagedCronBlocks(content: string, blockIds: Set<string>): { content: string; removed: number } {
  const lines = content ? content.split(/\r?\n/) : []
  const retained: string[] = []
  const prefix = `# BEGIN ${CRON_MANAGED_PREFIX} `
  const endPrefix = `# END ${CRON_MANAGED_PREFIX} `
  let removed = 0

  for (let index = 0; index < lines.length; ) {
    const line = lines[index]
    if (!line.startsWith(prefix)) {
      retained.push(line)
      index += 1
      continue
    }

    const id = line.slice(prefix.length).trim()
    let endIndex = lines.length - 1
    for (let probe = index + 1; probe < lines.length; probe += 1) {
      if (lines[probe] === `${endPrefix}${id}`) {
        endIndex = probe
        break
      }
    }

    if (blockIds.has(id)) {
      removed += 1
    } else {
      for (let keep = index; keep <= endIndex; keep += 1) {
        retained.push(lines[keep])
      }
    }

    index = endIndex + 1
  }

  return {
    content: retained.join("\n").replace(/\n{3,}/g, "\n\n").trimEnd(),
    removed,
  }
}

function createCronEntry(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const jobPath = jobFilePath(scopeId, job.slug)
  const logFilePath = scopedLogPath(scopeId, job.slug)
  // cron turns an unescaped % into a newline.
  const quote = (value: string) => `"${shellEscapeDoubleQuoted(value).replace(/%/g, "\\%")}"`
  const environment = timerEnvironment()
    .map(([key, value]) => `${key}=${quote(value)}`)
    .join(" ")

  return `${job.schedule} ${environment} /usr/bin/perl ${quote(SUPERVISOR_PATH)} ${quote(jobPath)} >> ${quote(logFilePath)} 2>&1`
}

function installCronJob(job: Job): void {
  if (!isCronAvailable()) {
    throw new Error("cron backend is unavailable: `crontab` command not found.")
  }

  ensureDir(LOGS_DIR)
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  ensureDir(scopeLogsDir(scopeId))
  ensureSupervisorScript()

  const blockId = cronBlockId(job)
  const current = readUserCrontab()
  const stripped = stripManagedCronBlocks(current, new Set([blockId, cronLegacyBlockId(job)]))
  const block = [cronBlockStart(blockId), createCronEntry(job), cronBlockEnd(blockId)].join("\n")
  const next = [stripped.content.trim(), block].filter(Boolean).join("\n\n")
  writeUserCrontab(next)
}

function uninstallCronJob(job: Job): void {
  if (!isCronAvailable()) return

  const current = readUserCrontab()
  const stripped = stripManagedCronBlocks(current, new Set([cronBlockId(job), cronLegacyBlockId(job)]))
  if (stripped.removed === 0) return
  writeUserCrontab(stripped.content)
}

function resolveSchedulerBackend(): SchedulerBackend {
  if (isMac()) return "launchd"
  if (isWindows()) return "schtasks"
  if (isSystemdUserAvailable()) return "systemd"
  if (isCronAvailable()) return "cron"

  if (isLinux()) {
    throw new Error(
      "No supported scheduler backend found: systemd --user is unavailable and `crontab` is not installed."
    )
  }

  throw new Error(
    `Unsupported platform: ${hostPlatform()}. Supported platforms: macOS (launchd), Linux (systemd or cron), Windows, and POSIX systems with cron.`
  )
}

function installJob(job: Job): SchedulerBackend {
  const backend = resolveSchedulerBackend()
  if (backend === "launchd") {
    installLaunchdJob(job)
  } else if (backend === "systemd") {
    try {
      installSystemdJob(job)
    } catch (error) {
      if (!isCronAvailable()) {
        throw error
      }
      installCronJob(job)
      return "cron"
    }
  } else if (backend === "schtasks") {
    installWindowsJob(job)
  } else {
    installCronJob(job)
  }
  return backend
}

function uninstallJob(job: Job): void {
  if (isMac()) {
    uninstallLaunchdJob(job)
    return
  }

  if (isWindows()) {
    uninstallWindowsJob(job)
    return
  }

  if (isLinux()) {
    uninstallSystemdJob(job)
    uninstallCronJob(job)
    return
  }

  uninstallCronJob(job)
}

// === JOB STORAGE ===

function ensureScopeStorage(scopeId: string): void {
  assertStateWritable()
  ensureDir(SCOPES_DIR)
  ensureDir(scopeJobsDir(scopeId))
  ensureDir(scopeLocksDir(scopeId))
  ensureDir(scopeRunsDir(scopeId))
  ensureDir(scopeLogsDir(scopeId))
}

function loadScopedJob(scopeId: string, slug: string): Job | null {
  ensureScopeStorage(scopeId)
  const path = jobFilePath(scopeId, slug)
  if (!existsSync(path)) return null
  try {
    return normalizeJob(JSON.parse(readFileSync(path, "utf-8")))
  } catch {
    return null
  }
}

function loadAllScopedJobs(scopeId: string): Job[] {
  ensureScopeStorage(scopeId)
  const files = readdirSync(scopeJobsDir(scopeId)).filter((f) => f.endsWith(".json"))
  return files
    .map((f) => {
      try {
        return normalizeJob(JSON.parse(readFileSync(join(scopeJobsDir(scopeId), f), "utf-8")))
      } catch {
        return null
      }
    })
    .filter(Boolean) as Job[]
}

function listScopeIds(): string[] {
  assertStateWritable()
  ensureDir(SCOPES_DIR)
  try {
    return readdirSync(SCOPES_DIR)
      .filter((name) => {
        try {
          return existsSync(scopeDir(name))
        } catch {
          return false
        }
      })
      .sort()
  } catch {
    return []
  }
}

function loadAllJobsAcrossScopes(): Job[] {
  const scopeIds = listScopeIds()
  const out: Job[] = []
  for (const scopeId of scopeIds) {
    out.push(...loadAllScopedJobs(scopeId))
  }
  return out
}

// Legacy jobs are only read, from the config folder; the scheduler never
// creates, rewrites or deletes them.
function loadLegacyJob(slug: string): Job | null {
  const path = join(LEGACY_JOBS_DIR, `${slug}.json`)
  if (!existsSync(path)) return null
  try {
    return normalizeJob(JSON.parse(readFileSync(path, "utf-8")))
  } catch {
    return null
  }
}

function loadAllLegacyJobs(): Job[] {
  if (!existsSync(LEGACY_JOBS_DIR)) return []
  const files = readdirSync(LEGACY_JOBS_DIR).filter((f) => f.endsWith(".json"))
  return files
    .map((f) => {
      try {
        return normalizeJob(JSON.parse(readFileSync(join(LEGACY_JOBS_DIR, f), "utf-8")))
      } catch {
        return null
      }
    })
    .filter(Boolean) as Job[]
}

function saveJob(job: Job): void {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const normalizedJob: Job = { ...job, scopeId }
  ensureScopeStorage(scopeId)
  const path = jobFilePath(scopeId, normalizedJob.slug)
  // Atomic: supervisor.pl reads the file while a run is in progress.
  const tmp = `${path}.tmp.${process.pid}`
  writeFileSync(tmp, JSON.stringify(sanitizeJob(normalizedJob), null, 2))
  renameSync(tmp, path)
}

function deleteJobFile(job: Job): void {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const path = jobFilePath(scopeId, job.slug)
  if (existsSync(path)) {
    unlinkSync(path)
  }
}

// Moves a deleted job's run history and log aside, so a new job with the same
// name starts clean while the old files stay on disk. Slugs contain no dots,
// so archived names never collide with a live job's files.
function archiveJobHistory(job: Job, now = new Date()): string[] {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const stamp = now.toISOString().replace(/[-:]/g, "").replace(/\.\d+Z$/, "Z")
  const archived: string[] = []
  for (const [path, ext] of [
    [join(scopeRunsDir(scopeId), `${job.slug}.jsonl`), "jsonl"],
    [scopedLogPath(scopeId, job.slug), "log"],
  ]) {
    if (!existsSync(path)) continue
    const target = join(dirname(path), `${job.slug}.deleted-${stamp}.${ext}`)
    try {
      renameSync(path, target)
      archived.push(target)
    } catch {}
  }
  return archived
}

// Manual runs (run_job) are children of this process and hold no lock file.
const manualRuns = new Map<string, ChildProcess>()

function runKey(scopeId: string, slug: string): string {
  return `${scopeId}/${slug}`
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function signal(pid: unknown, sig: NodeJS.Signals): void {
  if (typeof pid !== "number" || !Number.isInteger(pid) || pid === 0) return
  try {
    process.kill(pid, sig)
  } catch {}
}

// SIGTERM, then SIGKILL if the process is still alive after the grace period.
async function terminate(options: {
  term: () => void
  kill: () => void
  exited: () => boolean
  graceMs: number
}): Promise<void> {
  options.term()
  const deadline = Date.now() + options.graceMs
  while (Date.now() < deadline) {
    if (options.exited()) return
    await sleep(100)
  }
  options.kill()
  const killDeadline = Date.now() + 2_000
  while (Date.now() < killDeadline && !options.exited()) await sleep(100)
}

function readLockFile(path: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(readFileSync(path, "utf-8"))
    return isRecord(parsed) ? parsed : null
  } catch {
    return null
  }
}

// Stops a run of this job that is in progress, scheduled or manual, and
// returns a description of each run stopped. The runs record their result
// before returning, while the job file still exists.
async function stopJobRuns(job: Job): Promise<string[]> {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const stopped: string[] = []

  const manual = manualRuns.get(runKey(scopeId, job.slug))
  if (manual && manual.exitCode === null && manual.signalCode === null) {
    await terminate({
      term: () => manual.kill("SIGTERM"),
      kill: () => manual.kill("SIGKILL"),
      exited: () => manual.exitCode !== null || manual.signalCode !== null,
      graceMs: 10_000,
    })
    stopped.push(`manual run (pid ${manual.pid})`)
  }

  const lockPath = join(scopeLocksDir(scopeId), `${job.slug}.json`)
  const lock = readLockFile(lockPath)
  const running = lock !== null && isPidAlive(lock.pid)
  const services = isLinux()
    ? [`opencode-job-${scopeId}-${job.slug}.service`, `opencode-job-${job.slug}.service`]
    : []
  // Also cancels a start the timer queued just before it was stopped, which
  // the lock check below could miss. The unit stays loaded while it runs, so
  // this works after its file is gone.
  for (const service of services) {
    try {
      commandRunner().run("systemctl", ["--user", "stop", service], { timeout: 30_000 })
    } catch {}
  }
  if (lock && running) {
    // supervisor.pl passes SIGTERM on to the run's process group and waits up
    // to 5s before killing it, so 10s covers a clean stop.
    await terminate({
      term: () => signal(lock.pid, "SIGTERM"),
      kill: () => {
        if (typeof lock.childPid === "number") signal(-lock.childPid, "SIGKILL")
        signal(lock.pid, "SIGKILL")
      },
      exited: () => !isPidAlive(lock.pid),
      graceMs: 10_000,
    })
    stopped.push(`scheduled run (pid ${lock.pid})`)
  }
  rmSync(lockPath, { force: true })
  // A stopped run leaves its service in the failed list; the unit is gone.
  for (const service of services) {
    try {
      commandRunner().run("systemctl", ["--user", "reset-failed", service])
    } catch {}
  }

  return stopped
}

interface GlobalCleanupPlan {
  scopeIds: string[]
  jobsToUninstall: Job[]
  scopedJobDefinitionPaths: string[]
  legacyJobDefinitionPaths: string[]
  lockPaths: string[]
  runHistoryPaths: string[]
  logPaths: string[]
  launchdPaths: string[]
  systemdPaths: string[]
}

interface GlobalCleanupExecution {
  dryRun: boolean
  includeHistory: boolean
  removed: {
    scopedJobDefinitions: string[]
    locks: string[]
    runHistory: string[]
    logs: string[]
    launchdUnits: string[]
    systemdUnits: string[]
  }
  // Legacy definitions live in the config folder, which the scheduler does
  // not write to; they are left for the user to remove.
  leftInPlace: {
    legacyJobDefinitions: string[]
  }
  errors: string[]
}

function listDirectoryFiles(
  dir: string,
  options?: { prefix?: string; suffix?: string }
): string[] {
  if (!existsSync(dir)) return []
  try {
    const entries = readdirSync(dir, { withFileTypes: true })
    return entries
      .filter((entry) => entry.isFile())
      .map((entry) => entry.name)
      .filter((name) => (options?.prefix ? name.startsWith(options.prefix) : true))
      .filter((name) => (options?.suffix ? name.endsWith(options.suffix) : true))
      .map((name) => join(dir, name))
      .sort()
  } catch {
    return []
  }
}

function listDirectoryNames(dir: string): string[] {
  if (!existsSync(dir)) return []
  try {
    return readdirSync(dir, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .sort()
  } catch {
    return []
  }
}

function uniquePaths(paths: string[]): string[] {
  return Array.from(new Set(paths)).sort()
}

function buildGlobalCleanupPlan(includeHistory: boolean): GlobalCleanupPlan {
  const scopeIds = listScopeIds()
  const scopedJobDefinitionPaths = scopeIds.flatMap((scopeId) => listDirectoryFiles(scopeJobsDir(scopeId), { suffix: ".json" }))
  const lockPaths = scopeIds.flatMap((scopeId) => listDirectoryFiles(scopeLocksDir(scopeId), { suffix: ".json" }))
  const runHistoryPaths = includeHistory
    ? scopeIds.flatMap((scopeId) => listDirectoryFiles(scopeRunsDir(scopeId), { suffix: ".jsonl" }))
    : []

  const logScopeIds = listDirectoryNames(LOGS_DIR)
  const logPaths = includeHistory
    ? logScopeIds.flatMap((scopeId) => listDirectoryFiles(join(LOGS_DIR, scopeId), { suffix: ".log" }))
    : []

  const launchdPaths = isMac()
    ? listDirectoryFiles(LAUNCH_AGENTS_DIR, { prefix: `${LAUNCHD_PREFIX}.`, suffix: ".plist" })
    : []
  const systemdPaths = isLinux()
    ? [
        ...listDirectoryFiles(SYSTEMD_USER_DIR, { prefix: "opencode-job-", suffix: ".service" }),
        ...listDirectoryFiles(SYSTEMD_USER_DIR, { prefix: "opencode-job-", suffix: ".timer" }),
      ]
    : []

  const jobsToUninstall = [...loadAllJobsAcrossScopes(), ...loadAllLegacyJobs()]

  return {
    scopeIds,
    jobsToUninstall,
    scopedJobDefinitionPaths: uniquePaths(scopedJobDefinitionPaths),
    legacyJobDefinitionPaths: listDirectoryFiles(LEGACY_JOBS_DIR, { suffix: ".json" }),
    lockPaths: uniquePaths(lockPaths),
    runHistoryPaths: uniquePaths(runHistoryPaths),
    logPaths: uniquePaths(logPaths),
    launchdPaths: uniquePaths(launchdPaths),
    systemdPaths: uniquePaths(systemdPaths),
  }
}

function removePaths(paths: string[], errors: string[]): string[] {
  const removed: string[] = []
  for (const path of uniquePaths(paths)) {
    if (!existsSync(path)) continue
    try {
      rmSync(path, { recursive: true, force: true })
      removed.push(path)
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error)
      errors.push(`Failed to remove ${path}: ${msg}`)
    }
  }
  return removed
}

function executeGlobalCleanup(plan: GlobalCleanupPlan, options: { dryRun: boolean; includeHistory: boolean }): GlobalCleanupExecution {
  const errors: string[] = []
  const dryRun = options.dryRun

  if (!dryRun) {
    for (const job of plan.jobsToUninstall) {
      try {
        uninstallJob(job)
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error)
        errors.push(`Failed to uninstall scheduler entry for ${job.slug}: ${msg}`)
      }
    }
  }

  const removeOrPreview = (paths: string[]): string[] => {
    if (dryRun) return uniquePaths(paths).filter((path) => existsSync(path))
    return removePaths(paths, errors)
  }

  const removed = {
    scopedJobDefinitions: removeOrPreview(plan.scopedJobDefinitionPaths),
    locks: removeOrPreview(plan.lockPaths),
    runHistory: options.includeHistory ? removeOrPreview(plan.runHistoryPaths) : [],
    logs: options.includeHistory ? removeOrPreview(plan.logPaths) : [],
    launchdUnits: removeOrPreview(plan.launchdPaths),
    systemdUnits: removeOrPreview(plan.systemdPaths),
  }

  return {
    dryRun,
    includeHistory: options.includeHistory,
    removed,
    leftInPlace: { legacyJobDefinitions: plan.legacyJobDefinitionPaths.filter((path) => existsSync(path)) },
    errors,
  }
}

function formatCleanupLine(label: string, count: number, location: string): string {
  return `- ${label}: ${count} (${location})`
}

function formatGlobalCleanupOutput(execution: GlobalCleanupExecution): string {
  const mode = execution.dryRun ? "DRY RUN (no files deleted)" : "EXECUTED"
  const lines = [
    `Global scheduler cleanup: ${mode}`,
    "",
    formatCleanupLine("Scoped job definitions", execution.removed.scopedJobDefinitions.length, `${SCOPES_DIR}/*/jobs`),
    `- Legacy job definitions left in place: ${execution.leftInPlace.legacyJobDefinitions.length} (${LEGACY_JOBS_DIR}; remove them by hand)`,
    ...execution.leftInPlace.legacyJobDefinitions.map((path) => `  - ${path}`),
    formatCleanupLine("Lock files", execution.removed.locks.length, `${SCOPES_DIR}/*/locks`),
  ]

  if (execution.includeHistory) {
    lines.push(formatCleanupLine("Run history", execution.removed.runHistory.length, `${SCOPES_DIR}/*/runs`))
    lines.push(formatCleanupLine("Logs", execution.removed.logs.length, `${LOGS_DIR}/*`))
  } else {
    lines.push("- Run history: skipped (set includeHistory=true)")
    lines.push("- Logs: skipped (set includeHistory=true)")
  }

  if (isMac()) {
    lines.push(formatCleanupLine("launchd plists", execution.removed.launchdUnits.length, LAUNCH_AGENTS_DIR))
  }

  if (isLinux()) {
    lines.push(formatCleanupLine("systemd units", execution.removed.systemdUnits.length, SYSTEMD_USER_DIR))
  }

  if (execution.errors.length > 0) {
    lines.push("")
    lines.push("Errors:")
    for (const error of execution.errors) {
      lines.push(`- ${error}`)
    }
  }

  if (execution.dryRun) {
    lines.push("")
    lines.push("Re-run with confirm=true to apply this cleanup.")
  }

  return lines.join("\n")
}

function normalizeAttachUrl(attachUrl?: string): string | undefined {
  if (attachUrl === undefined) return undefined
  const trimmed = attachUrl.trim()
  if (!trimmed) return undefined
  try {
    new URL(trimmed)
  } catch {
    throw new Error(`Invalid attach URL: ${attachUrl}`)
  }
  return trimmed
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function normalizeRunFormat(value: unknown): OpencodeRunFormat | undefined {
  if (typeof value !== "string") return undefined
  const trimmed = value.trim()
  if (trimmed === "json") return "json"
  if (trimmed === "default") return "default"
  return undefined
}

function parseRunFormatInput(value: unknown): OpencodeRunFormat | undefined {
  if (value === undefined) return undefined
  if (typeof value === "string" && !value.trim()) return undefined
  const normalized = normalizeRunFormat(value)
  if (normalized) return normalized
  throw new Error(`Invalid runFormat: ${String(value)} (expected: default | json)`)
}

function normalizeRunSpec(run: JobRunSpec): JobRunSpec {
  const normalized: JobRunSpec = { ...run }

  if (typeof normalized.prompt === "string") {
    const trimmed = normalized.prompt.trim()
    normalized.prompt = trimmed ? trimmed : undefined
  }

  if (typeof normalized.slashCommand === "string") {
    const trimmed = normalized.slashCommand.trim()
    normalized.slashCommand = trimmed ? trimmed : undefined
  }

  if (typeof normalized.slashCommandArgs === "string") {
    const trimmed = normalized.slashCommandArgs.trim()
    normalized.slashCommandArgs = trimmed ? trimmed : undefined
  }

  if (Array.isArray(normalized.files)) {
    const files = normalized.files.map((file) => String(file).trim()).filter(Boolean)
    normalized.files = files.length ? files : undefined
  }

  if (typeof normalized.agent === "string") {
    const trimmed = normalized.agent.trim()
    normalized.agent = trimmed ? trimmed : undefined
  }

  if (typeof normalized.model === "string") {
    const trimmed = normalized.model.trim()
    normalized.model = trimmed ? trimmed : undefined
  }

  if (typeof normalized.variant === "string") {
    const trimmed = normalized.variant.trim()
    normalized.variant = trimmed ? trimmed : undefined
  }

  if (typeof normalized.title === "string") {
    const trimmed = normalized.title.trim()
    normalized.title = trimmed ? trimmed : undefined
  }

  if (normalized.share !== true) {
    normalized.share = undefined
  }

  if (normalized.continue !== true) {
    normalized.continue = undefined
  }

  if (typeof normalized.session === "string") {
    const trimmed = normalized.session.trim()
    normalized.session = trimmed ? trimmed : undefined
  }

  if (normalized.runFormat !== "json") {
    normalized.runFormat = normalized.runFormat === "default" ? "default" : undefined
  }

  if (typeof normalized.attachUrl === "string") {
    const trimmed = normalized.attachUrl.trim()
    normalized.attachUrl = trimmed ? trimmed : undefined
  }

  if (typeof normalized.port === "number" && Number.isFinite(normalized.port)) {
    normalized.port = Math.floor(normalized.port)
    if (normalized.port <= 0) normalized.port = undefined
  } else {
    normalized.port = undefined
  }

  return normalized
}

function validateRunSpec(run: JobRunSpec): void {
  const hasPrompt = typeof run.prompt === "string" && run.prompt.trim().length > 0
  const hasCommand = typeof run.slashCommand === "string" && run.slashCommand.trim().length > 0

  if (!hasPrompt && !hasCommand) {
    throw new Error("Job must have either run.prompt or run.slashCommand")
  }

  if (hasPrompt && hasCommand) {
    throw new Error("Job cannot specify both run.prompt and run.slashCommand")
  }

  if (hasCommand && run.slashCommandArgs !== undefined && typeof run.slashCommandArgs !== "string") {
    throw new Error("run.slashCommandArgs must be a string")
  }

  if (run.attachUrl !== undefined) {
    normalizeAttachUrl(run.attachUrl)
  }

  if (run.port !== undefined) {
    if (!Number.isFinite(run.port) || run.port <= 0) {
      throw new Error("run.port must be a positive integer")
    }
  }

  if (run.runFormat !== undefined && run.runFormat !== "default" && run.runFormat !== "json") {
    throw new Error("run.runFormat must be 'default' or 'json'")
  }
}

// validateRunSpec plus the rules of the host's `opencode run`. Kept out of
// validateRunSpec, which also runs when job files are loaded: a stored job
// must stay readable even when the host would refuse its prompt.
function validateRunSpecForHost(run: JobRunSpec): void {
  validateRunSpec(run)
  if (HOST_GENERATION === 2) validateV2Prompt(run.prompt)
}

function getJobRun(job: Job): JobRunSpec {
  if (job.run) {
    return job.run
  }

  const fallbackPrompt = (job.prompt ?? "").trim()
  if (!fallbackPrompt) {
    throw new Error(`Job "${job.slug}" is missing a prompt. Update the job to include run.prompt or prompt.`)
  }

  return {
    prompt: fallbackPrompt,
    attachUrl: job.attachUrl,
  }
}

function sanitizeJob(job: Job): Job {
  const sanitized: Job = { ...job }

  if (typeof sanitized.workdir === "string") {
    const trimmed = sanitized.workdir.trim()
    sanitized.workdir = trimmed ? trimmed : undefined
  }

  if (typeof sanitized.scopeId === "string") {
    const trimmed = sanitized.scopeId.trim()
    sanitized.scopeId = trimmed ? trimmed : undefined
  }

  if (!sanitized.scopeId) {
    sanitized.scopeId = deriveScopeId(sanitized.workdir || homedir())
  }

  if (sanitized.timeoutSeconds !== undefined) {
    const n = sanitized.timeoutSeconds
    if (typeof n !== "number" || !Number.isFinite(n) || n < 0 || Math.floor(n) !== n) {
      throw new Error("timeoutSeconds must be a non-negative integer")
    }
  }

  if (sanitized.invocation !== undefined) {
    const inv = sanitized.invocation as unknown
    if (!inv || typeof inv !== "object") {
      throw new Error("invocation must be an object")
    }
    const rec = inv as Record<string, unknown>
    if (typeof rec.command !== "string" || !rec.command.trim()) {
      throw new Error("invocation.command must be a non-empty string")
    }
    if (!Array.isArray(rec.args)) {
      throw new Error("invocation.args must be an array")
    }
    sanitized.invocation = {
      command: rec.command,
      args: rec.args.map((v) => String(v)),
    }
  }

  if (sanitized.run) {
    const normalized = normalizeRunSpec(sanitized.run)
    validateRunSpec(normalized)
    sanitized.run = normalized
  }

  if (sanitized.attachUrl !== undefined) {
    sanitized.attachUrl = normalizeAttachUrl(sanitized.attachUrl)
  }

  if (sanitized.prompt !== undefined) {
    const trimmed = sanitized.prompt.trim()
    sanitized.prompt = trimmed ? trimmed : undefined
  }

  return sanitized
}

function normalizeJobInvocation(raw: unknown): JobInvocation | undefined {
  if (!isRecord(raw)) return undefined
  if (typeof raw.command !== "string") return undefined
  if (!Array.isArray(raw.args)) return undefined
  const command = raw.command.trim()
  if (!command) return undefined
  return { command, args: raw.args.map((v) => String(v)) }
}

function normalizeJobRun(raw: unknown): JobRunSpec | undefined {
  if (!isRecord(raw)) return undefined

  const run: JobRunSpec = {}

  if (typeof raw.prompt === "string") run.prompt = raw.prompt
  // Support both new field names and legacy names from stored JSON
  if (typeof raw.slashCommand === "string") run.slashCommand = raw.slashCommand
  else if (typeof raw.command === "string") run.slashCommand = raw.command
  if (typeof raw.slashCommandArgs === "string") run.slashCommandArgs = raw.slashCommandArgs
  else if (typeof raw.arguments === "string") run.slashCommandArgs = raw.arguments

  if (Array.isArray(raw.files)) {
    run.files = raw.files.map((file) => String(file))
  }

  if (typeof raw.agent === "string") run.agent = raw.agent
  if (typeof raw.model === "string") run.model = raw.model
  if (typeof raw.variant === "string") run.variant = raw.variant
  if (typeof raw.title === "string") run.title = raw.title

  if (typeof raw.share === "boolean") run.share = raw.share
  if (typeof raw.continue === "boolean") run.continue = raw.continue
  if (typeof raw.session === "string") run.session = raw.session

  const runFormat = normalizeRunFormat(raw.runFormat)
  if (runFormat) run.runFormat = runFormat

  if (typeof raw.attachUrl === "string") run.attachUrl = raw.attachUrl

  if (typeof raw.port === "number" && Number.isFinite(raw.port)) {
    run.port = raw.port
  }

  return run
}

function normalizeJob(raw: unknown): Job | null {
  if (!isRecord(raw)) return null

  if (typeof raw.slug !== "string" || typeof raw.name !== "string" || typeof raw.schedule !== "string") {
    return null
  }

  const job: Job = {
    scopeId: typeof raw.scopeId === "string" ? raw.scopeId : undefined,
    slug: raw.slug,
    name: raw.name,
    schedule: raw.schedule,
    source: typeof raw.source === "string" ? raw.source : undefined,
    workdir: typeof raw.workdir === "string" ? raw.workdir : undefined,
    timeoutSeconds: typeof raw.timeoutSeconds === "number" ? raw.timeoutSeconds : undefined,
    createdAt: typeof raw.createdAt === "string" ? raw.createdAt : new Date().toISOString(),
    updatedAt: typeof raw.updatedAt === "string" ? raw.updatedAt : undefined,
    lastRunAt: typeof raw.lastRunAt === "string" ? raw.lastRunAt : undefined,
    lastRunExitCode: typeof raw.lastRunExitCode === "number" ? raw.lastRunExitCode : undefined,
    lastRunError: typeof raw.lastRunError === "string" ? raw.lastRunError : undefined,
    lastRunSource:
      raw.lastRunSource === "manual" || raw.lastRunSource === "scheduled" ? raw.lastRunSource : undefined,
    lastRunStatus:
      raw.lastRunStatus === "running" || raw.lastRunStatus === "success" || raw.lastRunStatus === "failed"
        ? raw.lastRunStatus
        : undefined,
  }

  if (typeof raw.prompt === "string") job.prompt = raw.prompt
  if (typeof raw.attachUrl === "string") job.attachUrl = raw.attachUrl

  const run = normalizeJobRun(raw.run)
  if (run) job.run = run

  const inv = normalizeJobInvocation(raw.invocation)
  if (inv) job.invocation = inv

  return sanitizeJob(job)
}

function findJobByName(
  name: string,
  options?: { scopeId?: string; allScopes?: boolean; includeLegacy?: boolean }
): Job | null {
  const scopeId = options?.scopeId ?? currentScopeId()
  const slug = slugify(name)

  let job = loadScopedJob(scopeId, slug) || loadScopedJob(scopeId, name)

  if (!job) {
    const allJobs = loadAllScopedJobs(scopeId)
    job =
      allJobs.find(
        (j) =>
          j.slug === name ||
          j.slug.endsWith(`-${slug}`) ||
          j.name.toLowerCase() === name.toLowerCase() ||
          j.name.toLowerCase().includes(name.toLowerCase())
      ) || null
  }

  if (!job && options?.allScopes) {
    const allJobs = loadAllJobsAcrossScopes()
    job =
      allJobs.find(
        (j) =>
          j.slug === name ||
          j.slug.endsWith(`-${slug}`) ||
          j.name.toLowerCase() === name.toLowerCase() ||
          j.name.toLowerCase().includes(name.toLowerCase())
      ) || null
  }

  if (!job && options?.includeLegacy) {
    job = loadLegacyJob(slug) || loadLegacyJob(name)
    if (!job) {
      const allJobs = loadAllLegacyJobs()
      job =
        allJobs.find(
          (j) =>
            j.slug === name ||
            j.slug.endsWith(`-${slug}`) ||
            j.name.toLowerCase() === name.toLowerCase() ||
            j.name.toLowerCase().includes(name.toLowerCase())
        ) || null
    }
  }

  return job
}

// Returns null without writing when the job has been deleted, so a run that
// finishes afterwards cannot bring it back.
function updateJobRecord(job: Job, updates: Partial<Job>): Job | null {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  const latest = loadScopedJob(scopeId, job.slug)
  if (!latest) return null
  const updated: Job = {
    ...latest,
    ...updates,
    scopeId,
    updatedAt: new Date().toISOString(),
  }
  saveJob(updated)
  return updated
}

function getLogPath(job: Job): string {
  const scopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
  return scopedLogPath(scopeId, job.slug)
}

function buildOpencodeArgs(job: Job): { command: string; args: string[] } {
  const command = findOpencode()
  const run = normalizeRunSpec(getJobRun(job))
  validateRunSpec(run)

  if (HOST_GENERATION === 2) return { command, args: buildOpencodeV2Args(run) }

  const args = ["run"]

  if (job.workdir) {
    args.push("--dir", job.workdir)
  }

  if (run.attachUrl) {
    args.push("--attach", run.attachUrl)
  }

  if (run.port !== undefined) {
    args.push("--port", String(run.port))
  }

  if (run.slashCommand) {
    args.push("--command", run.slashCommand)
  }

  if (run.agent) {
    args.push("--agent", run.agent)
  }

  if (run.model) {
    args.push("--model", run.model)
  }

  if (run.variant) {
    args.push("--variant", run.variant)
  }

  if (run.runFormat) {
    args.push("--format", run.runFormat)
  }

  if (run.share) {
    args.push("--share")
  }

  if (run.title) {
    args.push("--title", run.title)
  }

  if (run.continue) {
    args.push("--continue")
  }

  if (run.session) {
    args.push("--session", run.session)
  }

  for (const file of run.files ?? []) {
    args.push("--file", file)
  }

  // Split into individual words so opencode's message parser doesn't
  // quote-wrap a single multi-word argument.  opencode joins positional
  // args with spaces: any arg containing a space gets wrapped in literal
  // quotes which the agent then sees in the prompt text.
  const message = run.slashCommand ? (run.slashCommandArgs ?? "") : (run.prompt ?? "")
  const words = message.split(/\s+/).filter(Boolean)
  args.push("--", ...words)

  return { command, args }
}

function buildRunEnvironment(): NodeJS.ProcessEnv {
  const enhancedPath = getEnhancedPath()
  const existingPath = process.env.PATH
  const combinedPath = existingPath ? `${enhancedPath}:${existingPath}` : enhancedPath

  // Keep scheduled jobs non-interactive by default.
  //
  // - `question: deny` ensures scheduled runs never block waiting for a prompt.
  // - We merge this with any existing OPENCODE_PERMISSION JSON if present.
  const basePolicy: Record<string, unknown> = { question: "deny" }

  const mergedPolicy = (() => {
    const raw = process.env.OPENCODE_PERMISSION
    if (!raw) return basePolicy
    try {
      const existing = JSON.parse(raw) as unknown
      if (isRecord(existing)) {
        return { ...existing, ...basePolicy }
      }
    } catch {}
    return basePolicy
  })()

  const baseEnv: NodeJS.ProcessEnv = { ...process.env }
  const config = loadSchedulerConfig()
  const preserveOpencodeEnv = config.env?.preserveOpencodeEnv === true
  const preserved = new Set(["OPENCODE_PERMISSION", ...(config.env?.preserve ?? [])])

  if (!preserveOpencodeEnv) {
    for (const key of Object.keys(baseEnv)) {
      if (!key.startsWith("OPENCODE_")) continue
      if (key.startsWith("OPENCODE_SCHEDULER_")) continue
      if (preserved.has(key)) continue
      delete baseEnv[key]
    }
  }

  return {
    ...baseEnv,
    ...config.env?.set,
    PATH: combinedPath,
    OPENCODE_PERMISSION: JSON.stringify(mergedPolicy),
  }
}

function loadSchedulerConfig(): SchedulerConfig {
  if (!existsSync(SCHEDULER_CONFIG)) return {}
  try {
    const raw = readFileSync(SCHEDULER_CONFIG, "utf-8")
    const parsed = JSON.parse(raw) as unknown
    if (!isRecord(parsed)) return {}
    return parsed as SchedulerConfig
  } catch {
    return {}
  }
}

function getOpencodeVersion(opencodePath: string): string | null {
  try {
    const output = execSync(`"${opencodePath}" --version`, { env: buildRunEnvironment() })
      .toString()
      .trim()
    return output || null
  } catch {
    return null
  }
}

function runJobNow(job: Job): { startedAt: string; logPath: string; pid?: number; job: Job | null } {
  ensureDir(LOGS_DIR)
  ensureDir(scopeLogsDir(job.scopeId || deriveScopeId(job.workdir || homedir())))
  const startedAt = new Date().toISOString()
  const logPath = getLogPath(job)
  const logStream = createWriteStream(logPath, { flags: "a" })
  const workdir = job.workdir || homedir()

  logStream.write(`\n=== Manual run ${startedAt} ===\n`)

  const { command, args } = buildOpencodeArgs(job)
  let child: ChildProcess
  try {
    child = spawn(command, args, {
      cwd: workdir,
      // OpenCode 2 `run` resolves its directory from PWD before cwd.
      env: { ...buildRunEnvironment(), PWD: workdir },
      stdio: ["ignore", "pipe", "pipe"],
    })
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    logStream.write(`\n=== Run error ${new Date().toISOString()} ===\n${message}\n`)
    logStream.end()
    updateJobRecord(job, {
      lastRunStatus: "failed",
      lastRunExitCode: undefined,
      lastRunError: message,
    })
    throw error
  }

  const runningJob = updateJobRecord(job, {
    lastRunAt: startedAt,
    lastRunSource: "manual",
    lastRunStatus: "running",
    lastRunExitCode: undefined,
    lastRunError: undefined,
  })

  // The close handler ends the log, after both streams and the result line.
  if (child.stdout) child.stdout.pipe(logStream, { end: false })
  if (child.stderr) child.stderr.pipe(logStream, { end: false })

  const key = runKey(job.scopeId || deriveScopeId(job.workdir || homedir()), job.slug)
  manualRuns.set(key, child)
  const forget = () => {
    if (manualRuns.get(key) === child) manualRuns.delete(key)
  }
  child.on("exit", forget)

  child.on("error", (error) => {
    forget()
    logStream.write(`\n=== Run error ${new Date().toISOString()} ===\n${error.message}\n`)
    logStream.end()
    updateJobRecord(job, {
      lastRunStatus: "failed",
      lastRunExitCode: undefined,
      lastRunError: error.message,
    })
  })

  child.on("close", (code) => {
    const exitCode = typeof code === "number" ? code : undefined
    logStream.write(`\n=== Run complete (${exitCode ?? "unknown"}) ${new Date().toISOString()} ===\n`)
    logStream.end()
    updateJobRecord(job, {
      lastRunStatus: exitCode === 0 ? "success" : "failed",
      lastRunExitCode: exitCode,
      lastRunError: exitCode === 0 ? undefined : `Exit code ${exitCode ?? "unknown"}`,
    })
  })

  return { startedAt, logPath, pid: child.pid, job: runningJob }
}

// === HELPERS ===

function describeCron(cron: string): string {
  const parts = cron.split(" ")
  if (parts.length !== 5) return cron

  const [min, hour, dom, mon, dow] = parts

  if (mon === "*" && dom === "*") {
    if (dow === "*" && hour !== "*" && min !== "*" && !hour.includes("*") && !hour.includes("/")) {
      const h = parseInt(hour)
      const m = parseInt(min)
      const ampm = h >= 12 ? "PM" : "AM"
      const displayH = h > 12 ? h - 12 : h === 0 ? 12 : h
      return `daily at ${displayH}:${m.toString().padStart(2, "0")} ${ampm}`
    }
    if (hour.startsWith("*/")) {
      return `every ${hour.slice(2)} hours`
    }
    if (min.startsWith("*/")) {
      return `every ${min.slice(2)} minutes`
    }
  }

  if (dow !== "*" && dom === "*" && mon === "*") {
    const days = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
    const day = days[parseInt(dow)]
    if (day && hour !== "*") {
      const h = parseInt(hour)
      const ampm = h >= 12 ? "PM" : "AM"
      const displayH = h > 12 ? h - 12 : h === 0 ? 12 : h
      return `${day}s at ${displayH}:${(min || "00").padStart(2, "0")} ${ampm}`
    }
  }

  return cron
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

function hasLiveLock(scopeId: string, slug: string): boolean {
  try {
    const lock = JSON.parse(readFileSync(join(scopeLocksDir(scopeId), `${slug}.json`), "utf-8"))
    return isPidAlive(isRecord(lock) ? lock.pid : undefined)
  } catch {
    return false
  }
}

// Scheduled runs hold a pid lock (see supervisor.pl), so "running" without a
// live lock means the supervisor died mid-run. Manual runs are children of an
// OpenCode process and leave no lock; their status is taken as written.
function jobState(job: Job, liveLock: boolean): JobState {
  if (liveLock) return "running"
  switch (job.lastRunStatus) {
    case "running":
      return job.lastRunSource === "manual" ? "running" : "stale"
    case "success":
    case "failed":
      return job.lastRunStatus
    default:
      return job.lastRunAt ? "stale" : "never"
  }
}

function summarizeJob(job: Job, scopeId: string, now: Date): JobSummary {
  let nextRunAt: string | undefined
  try {
    nextRunAt = nextCronRun(job.schedule, now)?.toISOString()
  } catch {
    nextRunAt = undefined
  }
  // RPC output is validated before serialization, so optional fields must be
  // absent rather than undefined.
  const summary: JobSummary = {
    slug: job.slug,
    name: job.name,
    schedule: job.schedule,
    scheduleText: describeCron(job.schedule),
    state: jobState(job, hasLiveLock(scopeId, job.slug)),
  }
  if (nextRunAt) summary.nextRunAt = nextRunAt
  if (job.lastRunAt) summary.lastRunAt = job.lastRunAt
  if (job.lastRunSource) summary.lastRunSource = job.lastRunSource
  if (typeof job.lastRunExitCode === "number") summary.lastRunExitCode = job.lastRunExitCode
  if (job.lastRunError) summary.lastRunError = job.lastRunError
  return summary
}

function listJobSummaries(scopeIds: string[], now = new Date()): JobSummary[] {
  const summaries: JobSummary[] = []
  const seen = new Set<string>()
  for (const scopeId of scopeIds) {
    for (const job of loadAllScopedJobs(scopeId)) {
      const key = `${scopeId}/${job.slug}`
      if (seen.has(key)) continue
      seen.add(key)
      summaries.push(summarizeJob(job, scopeId, now))
    }
  }
  return summaries.sort((a, b) => a.name.localeCompare(b.name))
}

function formatJobDetails(job: Job): string {
  const lines = [
    `Job: ${job.name}`,
    `Slug: ${job.slug}`,
    `Schedule: ${job.schedule} (${describeCron(job.schedule)})`,
    `Working Directory: ${job.workdir || homedir()}`,
  ]

  const run = (() => {
    try {
      return normalizeRunSpec(getJobRun(job))
    } catch {
      return undefined
    }
  })()

  if (run?.attachUrl) {
    lines.push(`Attach URL: ${run.attachUrl}`)
  } else if (job.attachUrl) {
    lines.push(`Attach URL: ${job.attachUrl}`)
  }

  if (run?.slashCommand) {
    lines.push(`Slash command: ${run.slashCommand}`)
    if (run.slashCommandArgs) lines.push(`Slash command args: ${run.slashCommandArgs}`)
  }

  if (run?.prompt) {
    lines.push(`Prompt: ${run.prompt}`)
  } else if (job.prompt) {
    lines.push(`Prompt: ${job.prompt}`)
  }

  if (run?.files?.length) {
    lines.push(`Files: ${run.files.join(", ")}`)
  }

  if (run?.agent) {
    lines.push(`Agent: ${run.agent}`)
  }

  if (run?.model) {
    lines.push(`Model: ${run.model}`)
  }

  if (run?.variant) {
    lines.push(`Variant: ${run.variant}`)
  }

  if (run?.runFormat) {
    lines.push(`Run Format: ${run.runFormat}`)
  }

  if (run?.title) {
    lines.push(`Title: ${run.title}`)
  }

  if (run?.share) {
    lines.push("Share: true")
  }

  if (run?.continue) {
    lines.push("Continue: true")
  }

  if (run?.session) {
    lines.push(`Session: ${run.session}`)
  }

  if (run?.port !== undefined) {
    lines.push(`Port: ${run.port}`)
  }

  lines.push(`Created: ${job.createdAt}`)

  if (job.updatedAt) {
    lines.push(`Updated: ${job.updatedAt}`)
  }

  if (job.lastRunAt) {
    lines.push(`Last Run: ${job.lastRunAt}`)
  }

  if (job.lastRunSource) {
    lines.push(`Last Run Source: ${job.lastRunSource}`)
  }

  if (job.lastRunStatus) {
    lines.push(`Last Run Status: ${job.lastRunStatus}`)
  }

  if (job.lastRunExitCode !== undefined) {
    lines.push(`Last Exit Code: ${job.lastRunExitCode}`)
  }

  if (job.lastRunError) {
    lines.push(`Last Error: ${job.lastRunError}`)
  }

  return lines.join("\n")
}

function getJobLogs(job: Job, options?: { tailLines?: number; maxChars?: number }): string | null {
  const logPath = getLogPath(job)
  if (!existsSync(logPath)) return null

  const maxChars = options?.maxChars ?? 5000
  const tailLines = options?.tailLines

  try {
    if (typeof tailLines === "number" && Number.isFinite(tailLines) && tailLines > 0) {
      const clampedLines = Math.max(1, Math.min(5000, Math.floor(tailLines)))

      try {
        const output = execFileSync("tail", ["-n", String(clampedLines), logPath], {
          env: buildRunEnvironment(),
        }).toString()
        return output.length > maxChars ? output.slice(-maxChars) : output
      } catch {
        const content = readFileSync(logPath, "utf-8")
        const lines = content.split(/\r?\n/)
        const output = lines.slice(-clampedLines).join("\n")
        return output.length > maxChars ? output.slice(-maxChars) : output
      }
    }

    const content = readFileSync(logPath, "utf-8")
    return content.length > maxChars ? content.slice(-maxChars) : content
  } catch {
    return null
  }
}

// === PLUGIN ===

const TOOLS = {
       schedule_job: tool({
           description:
            "Schedule a recurring job to run an opencode prompt. Uses launchd (Mac), systemd (Linux), Windows Task Scheduler, or cron fallback when needed.",
          args: {
           name: tool.schema.string().describe("A short name for the job (e.g. 'standing desk search')"),
           schedule: tool.schema
             .string()
             .describe("Cron expression: '0 9 * * *' (daily 9am), '0 */6 * * *' (every 6h), '30 8 * * 1' (Monday 8:30am)"),
            prompt: tool.schema.string().optional().describe("The prompt message to send to the agent (e.g. 'Search for standing desk deals and notify me')."),
            slashCommand: tool.schema.string().optional().describe("Optional: an opencode slash command to run instead of a prompt (e.g. 'test', 'build'). This is NOT a shell command."),
            slashCommandArgs: tool.schema.string().optional().describe("Optional: arguments to pass to the slash command specified in slashCommand."),
           files: tool.schema
             .string()
             .optional()
             .describe("Optional: comma-separated list of files/dirs to attach (maps to repeated --file)"),
           agent: tool.schema.string().optional().describe("Optional: agent to use (maps to --agent)"),
           model: tool.schema.string().optional().describe("Optional: model to use (maps to --model)"),
           variant: tool.schema.string().optional().describe("Optional: model variant (maps to --variant)"),
           title: tool.schema.string().optional().describe("Optional: session title (maps to --title)"),
           share: tool.schema.boolean().optional().describe("Optional: share session (maps to --share)"),
           continue: tool.schema.boolean().optional().describe("Optional: continue last session (maps to --continue)"),
           session: tool.schema.string().optional().describe("Optional: session id (maps to --session)"),
           runFormat: tool.schema
             .string()
             .optional()
             .describe("Optional: run output format (maps to opencode --format: default|json)"),
           port: tool.schema.number().optional().describe("Optional: server port for local server (maps to --port)"),
           source: tool.schema.string().optional().describe("Optional: source app (e.g. 'marketplace') - used for filtering"),
            scopeRoot: tool.schema
              .string()
              .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
            attachUrl: tool.schema
              .string()
              .optional()
              .describe("Optional: attach URL for opencode run (e.g. http://localhost:4096)."),
            timeoutSeconds: tool.schema
              .number()
              .optional()
              .describe("Optional: max runtime in seconds (0 disables)."),
            format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
          },

          async execute(args) {
            const format = normalizeFormat(args.format)
            const slug = args.source ? `${args.source}-${slugify(args.name)}` : slugify(args.name)

            const workdir = normalizeWorkdirPath(args.scopeRoot || process.cwd())
            const scopeId = deriveScopeId(workdir)

            if (loadScopedJob(scopeId, slug)) {
              return errorResult(
                format,
                `Job "${slug}" already exists in this workspace scope (${scopeId}). Delete it first or use a different name.`
              )
            }

            if (loadLegacyJob(slug)) {
              return errorResult(
                format,
                `Job "${slug}" already exists (legacy scheduler storage). Delete it first or use a different name.`
              )
            }

           const parseFiles = (raw?: unknown): string[] | undefined => {
             if (raw === undefined) return undefined
             if (typeof raw !== "string") return undefined
             const items = raw
               .split(",")
               .map((item) => item.trim())
               .filter(Boolean)
             return items.length ? items : undefined
           }

           let runFormat: OpencodeRunFormat | undefined
           try {
             runFormat = parseRunFormatInput(args.runFormat)
           } catch (error) {
             const msg = error instanceof Error ? error.message : String(error)
             return errorResult(format, msg)
           }

            const run: JobRunSpec = {
              prompt: args.prompt,
              slashCommand: args.slashCommand,
              slashCommandArgs: args.slashCommandArgs,
             files: parseFiles(args.files),
             agent: args.agent,
             model: args.model,
             variant: args.variant,
             title: args.title,
             share: args.share,
             continue: args.continue,
             session: args.session,
             runFormat,
             attachUrl: args.attachUrl,
             port: args.port,
           }

           try {
             validateRunSpecForHost(normalizeRunSpec(run))
           } catch (error) {
             const msg = error instanceof Error ? error.message : String(error)
             return errorResult(format, `Invalid run spec: ${msg}`)
           }

           let attachUrl: string | undefined
           try {
             attachUrl = normalizeAttachUrl(args.attachUrl)
           } catch (error) {
             const msg = error instanceof Error ? error.message : String(error)
             return errorResult(format, msg)
           }

           try {
             validateCronExpression(args.schedule)
           } catch (error) {
             const msg = error instanceof Error ? error.message : String(error)
             return errorResult(format, `Invalid cron schedule: ${msg}`)
           }

            const job: Job = {
              scopeId,
              slug,
              name: args.name,
              schedule: args.schedule,
              run: normalizeRunSpec(run),
              // keep legacy fields as well for backwards-compat / readability
              prompt: args.prompt,
              source: args.source,
              workdir,
              attachUrl,
              timeoutSeconds: args.timeoutSeconds,
              createdAt: new Date().toISOString(),
            }

            // Snapshot invocation for supervised scheduled runs.
            try {
              job.invocation = buildOpencodeArgs(job)
            } catch (error) {
              const msg = error instanceof Error ? error.message : String(error)
              return errorResult(format, `Failed to build invocation: ${msg}`)
            }


           try {
             saveJob(job)
             const backend = installJob(job)

             const platformName = backend
             const reliabilityLine = backend === "schtasks"
               ? "Windows note: scheduled runs use Task Scheduler directly. For advanced reliability guarantees, prefer simple cron schedules or split complex jobs."
               : backend === "cron"
                 ? "Cron note: missed runs during sleep are not replayed. For catch-up behavior, use launchd or systemd when available."
                 : "The job will run at the scheduled time. If your computer was asleep, it will catch up when it wakes."
              const primaryLine = run.slashCommand
                ? `Slash command: ${run.slashCommand}${run.slashCommandArgs ? ` ${run.slashCommandArgs}` : ""}`
                : `Prompt: ${(run.prompt ?? "").slice(0, 100)}${(run.prompt ?? "").length > 100 ? "..." : ""}`

            const attachLine = run.attachUrl ? `Attach URL: ${run.attachUrl}
` : ""

            return okResult(
              format,
              `Scheduled "${args.name}"

Schedule: ${args.schedule} (${describeCron(args.schedule)})
Platform: ${platformName}
Working Directory: ${workdir}
${attachLine}${primaryLine}

${reliabilityLine}

Commands:
- "run ${args.name} now" - run immediately
- "show my jobs" - list all
- "delete job ${args.name}" - remove`,
              { job }
            )

          } catch (error) {
            deleteJobFile(job)
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Failed to schedule job: ${msg}`)
          }
        },
      }),

      list_jobs: tool({
        description: "List all scheduled jobs. Optionally filter by source app.",
        args: {
          source: tool.schema.string().optional().describe("Filter by source app (e.g. 'marketplace')"),
          allScopes: tool.schema.boolean().optional().describe("List jobs across all scopes."),
          includeLegacy: tool.schema.boolean().optional().describe("Include legacy jobs, read from ~/.config/opencode/jobs"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },

        async execute(args) {
          const format = normalizeFormat(args.format)

          const scopeId = args.allScopes
            ? undefined
            : deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))

          let jobs = args.allScopes ? loadAllJobsAcrossScopes() : loadAllScopedJobs(scopeId!)

          if (args.includeLegacy) {
            jobs = [...jobs, ...loadAllLegacyJobs()]
          }

          if (args.source) {
            jobs = jobs.filter((j) => j.source === args.source || j.slug.startsWith(`${args.source}-`))
          }

          const warning = stateWarningLine()
          const withWarning = (text: string) => (warning ? `${text}\n\n${warning}` : text)

          if (jobs.length === 0) {
            const message = args.source
              ? `No jobs found for "${args.source}".`
              : 'No scheduled jobs yet.\n\nTry: "Schedule a daily job at 9am to search for standing desks"'
            return okResult(format, withWarning(message), { jobs: [], warning })
          }

          const lines = jobs.map((j, i) => {
            const run = (() => {
              try {
                return normalizeRunSpec(getJobRun(j))
              } catch {
                return undefined
              }
            })()

            const preview = run?.slashCommand
              ? `${run.slashCommand}${run.slashCommandArgs ? ` ${run.slashCommandArgs}` : ""}`
              : run?.prompt ?? j.prompt ?? "(missing prompt)"

            const trimmed = preview.trim()
            const snippet = trimmed.slice(0, 50) + (trimmed.length > 50 ? "..." : "")

            return `${i + 1}. ${j.name} (${j.slug})
   ${describeCron(j.schedule)}
   ${snippet}`
          })


          return okResult(format, withWarning(`Scheduled Jobs\n\n${lines.join("\n\n")}`), { jobs, warning })
        },
      }),

      get_version: tool({
        description: "Show the scheduler plugin version and opencode binary info.",
        args: {
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const packageInfo = loadPackageInfo()
          const opencodePath = findOpencode()
          const opencodeVersion = getOpencodeVersion(opencodePath)
          const lines = [
            `Scheduler Plugin: ${packageInfo.name}@${packageInfo.version}`,
            `Opencode Binary: ${opencodePath}`,
            `Opencode Version: ${opencodeVersion ?? "unknown"}`,
          ]

          return okResult(format, lines.join("\n"), {
            plugin: packageInfo,
            opencode: { path: opencodePath, version: opencodeVersion },
            platform: hostPlatform(),
          })
        },
      }),

      get_skill: tool({
        description: "Get built-in skill templates to copy into your project.",
        args: {
          name: tool.schema
            .string()
            .optional()
            .describe("Skill name (default: scheduled-job-best-practices)"),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const skill = getBuiltinSkill(args.name)

          if (!skill) {
            const available = listBuiltinSkills()
              .map((s) => s.name)
              .join(", ")
            const requested = (args.name ?? "").trim()
            const label = requested ? `"${requested}"` : "that name"
            return errorResult(format, `No built-in skill found for ${label}. Available: ${available || "(none)"}`)
          }

          const renderedFiles = Object.entries(skill.files)
            .map(([filename, content]) => `--- ${filename} ---\n${content.trim()}\n`)
            .join("\n")

          const output = [
            `Skill: ${skill.name}`,
            `Description: ${skill.description}`,
            `Suggested path: ${skill.suggestedPath}`,
            "",
            "Copy the file(s) below into your repo:",
            "",
            renderedFiles,
          ].join("\n")

          return okResult(format, output, { skill })
        },
      }),

      install_skill: tool({
        description: "Install a built-in skill into your repo's .opencode/skill directory.",
        args: {
          name: tool.schema
            .string()
            .optional()
            .describe("Skill name (default: scheduled-job-best-practices)"),
          directory: tool.schema
            .string()
            .optional()
            .describe("Repo root directory to install into. Always provide this to ensure correct targeting — the server default may not match the active project."),
          overwrite: tool.schema.boolean().optional().describe("Overwrite existing files (default false)."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const skill = getBuiltinSkill(args.name)

          if (!skill) {
            const available = listBuiltinSkills()
              .map((s) => s.name)
              .join(", ")
            const requested = (args.name ?? "").trim()
            const label = requested ? `"${requested}"` : "that name"
            return errorResult(format, `No built-in skill found for ${label}. Available: ${available || "(none)"}`)
          }

          const directory = args.directory ?? process.cwd()
          const overwrite = args.overwrite === true

          try {
            const installed = installBuiltinSkill(skill, directory, overwrite)
            const files = installed.files.map((file) => `- ${file}`).join("\n")

            const output = [
              `Installed skill: ${skill.name}`,
              `Directory: ${installed.directory}`,
              "",
              "Files:",
              files,
              "",
              `Next: add @${skill.name} to the top of scheduled job prompts.`,
            ].join("\n")

            return okResult(format, output, { skill, installed })
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Failed to install skill: ${msg}`)
          }
        },
      }),

      get_job: tool({

        description: "Get details for a scheduled job",
        args: {
          name: tool.schema.string().describe("The job name or slug"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const scopeId = deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))
          const job = findJobByName(args.name, { scopeId })

          if (!job) {
            return errorResult(format, `Job "${args.name}" not found.`)
          }

          return okResult(format, formatJobDetails(job), { job })
        },
      }),

      update_job: tool({
        description: "Update a scheduled job",
        args: {
          name: tool.schema.string().describe("The job name or slug"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          schedule: tool.schema.string().optional().describe("Updated cron expression"),

          prompt: tool.schema.string().optional().describe("Updated prompt message to send to the agent."),

          slashCommand: tool.schema.string().optional().describe("Updated opencode slash command (e.g. 'test', 'build'). This is NOT a shell command."),
          slashCommandArgs: tool.schema.string().optional().describe("Updated arguments for the slash command."),
          files: tool.schema
            .string()
            .optional()
            .describe("Updated comma-separated list of files/dirs to attach"),
          agent: tool.schema.string().optional().describe("Updated agent (maps to --agent)"),
          model: tool.schema.string().optional().describe("Updated model (maps to --model)"),
          variant: tool.schema.string().optional().describe("Updated model variant (maps to --variant)"),
          title: tool.schema.string().optional().describe("Updated session title (maps to --title)"),
          share: tool.schema.boolean().optional().describe("Updated share flag (maps to --share)"),
          continue: tool.schema.boolean().optional().describe("Updated continue flag (maps to --continue)"),
          session: tool.schema.string().optional().describe("Updated session id (maps to --session)"),
          runFormat: tool.schema
            .string()
            .optional()
            .describe("Updated run output format (default|json)"),
          port: tool.schema.number().optional().describe("Updated port (maps to --port)"),

          timeoutSeconds: tool.schema.number().optional().describe("Updated timeout in seconds (0 disables)"),

          workdir: tool.schema.string().optional().describe("Updated working directory"),
          attachUrl: tool.schema.string().optional().describe("Updated attach URL (set to empty to clear)"),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const scopeId = deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))
          const job = findJobByName(args.name, { scopeId })

          if (!job) {
            return errorResult(format, `Job "${args.name}" not found.`)
          }

          const updates: Partial<Job> = {}

          const parseFiles = (raw?: unknown): string[] | undefined => {
            if (raw === undefined) return undefined
            if (typeof raw !== "string") return undefined
            const items = raw
              .split(",")
              .map((item) => item.trim())
              .filter(Boolean)
            return items.length ? items : undefined
          }

          // Start with existing run spec (or legacy prompt) and apply updates.
          const currentRun = (() => {
            try {
              return normalizeRunSpec(getJobRun(job))
            } catch {
              return {}
            }
          })()

          const nextRunCandidate: JobRunSpec = {
            ...currentRun,
            prompt: args.prompt !== undefined ? args.prompt : currentRun.prompt,
            slashCommand: args.slashCommand !== undefined ? args.slashCommand : currentRun.slashCommand,
            slashCommandArgs: args.slashCommandArgs !== undefined ? args.slashCommandArgs : currentRun.slashCommandArgs,
            files: args.files !== undefined ? parseFiles(args.files) : currentRun.files,
            agent: args.agent !== undefined ? args.agent : currentRun.agent,
            model: args.model !== undefined ? args.model : currentRun.model,
            variant: args.variant !== undefined ? args.variant : currentRun.variant,
            title: args.title !== undefined ? args.title : currentRun.title,
            share: args.share !== undefined ? args.share : currentRun.share,
            continue: args.continue !== undefined ? args.continue : currentRun.continue,
            session: args.session !== undefined ? args.session : currentRun.session,
            runFormat: args.runFormat !== undefined ? parseRunFormatInput(args.runFormat) : currentRun.runFormat,
            attachUrl: args.attachUrl !== undefined ? args.attachUrl : currentRun.attachUrl,
            port: args.port !== undefined ? args.port : currentRun.port,
          }

          try {
            updates.run = normalizeRunSpec(nextRunCandidate)
            validateRunSpecForHost(updates.run)
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Invalid run spec: ${msg}`)
          }

          if (args.schedule !== undefined) {
            if (!args.schedule.trim()) {
              return errorResult(format, "Schedule cannot be empty.")
            }
            try {
              validateCronExpression(args.schedule)
            } catch (error) {
              const msg = error instanceof Error ? error.message : String(error)
              return errorResult(format, `Invalid cron schedule: ${msg}`)
            }
            updates.schedule = args.schedule
          }

          if (args.prompt !== undefined) {
            if (!args.prompt.trim()) {
              return errorResult(format, "Prompt cannot be empty.")
            }
            // Keep legacy prompt field in sync if provided.
            updates.prompt = args.prompt
          }

          if (args.workdir !== undefined) {
            if (!args.workdir.trim()) {
              return errorResult(format, "Working directory cannot be empty.")
            }
            const normalizedWorkdir = normalizeWorkdirPath(args.workdir)
            updates.workdir = normalizedWorkdir
            updates.scopeId = deriveScopeId(normalizedWorkdir)
          }

          if (args.attachUrl !== undefined) {
            try {
              updates.attachUrl = normalizeAttachUrl(args.attachUrl)
            } catch (error) {
              const msg = error instanceof Error ? error.message : String(error)
              return errorResult(format, msg)
            }
          }

          if (args.timeoutSeconds !== undefined) {
            updates.timeoutSeconds = args.timeoutSeconds
          }

          if (Object.keys(updates).length === 0) {
            return errorResult(format, "No updates provided.")
          }

          const updatedJob: Job = {
            ...job,
            ...updates,
            updatedAt: new Date().toISOString(),
          }

          // Keep scheduled invocation snapshot up-to-date.
          try {
            updatedJob.invocation = buildOpencodeArgs(updatedJob)
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Failed to build invocation: ${msg}`)
          }

          try {
            const oldScopeId = job.scopeId || deriveScopeId(job.workdir || homedir())
            const nextScopeId = updatedJob.scopeId || deriveScopeId(updatedJob.workdir || homedir())
            const scopeChanged = oldScopeId !== nextScopeId

            if (scopeChanged) {
              // Uninstall old schedule before installing the new one, to avoid overlapping runs.
              uninstallJob(job)
            }

            saveJob(updatedJob)
            installJob(updatedJob)

            if (scopeChanged) {
              // Remove the old job file if it exists.
              const oldPath = jobFilePath(oldScopeId, job.slug)
              if (existsSync(oldPath)) {
                try {
                  unlinkSync(oldPath)
                } catch {}
              }
            }
            return okResult(format, `Updated job "${updatedJob.name}"`, { job: updatedJob })
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            // Best-effort rollback: restore original job and schedule.
            try {
              saveJob(job)
              installJob(job)
            } catch {}
            return errorResult(format, `Failed to update job: ${msg}`)
          }
        },
      }),

      delete_job: tool({
        description:
          "Delete a scheduled job. Stops a run that is in progress, and moves the job's run history and log aside so a new job with the same name starts clean.",
        args: {
          name: tool.schema.string().describe("The job name or slug to delete"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const scopeId = deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))
          const job = findJobByName(args.name, { scopeId })

          if (!job) {
            return errorResult(format, `Job "${args.name}" not found.`)
          }

          // Unschedule first so no new run starts, then stop the current one;
          // it records its result before the job file goes away.
          uninstallJob(job)
          const stoppedRuns = await stopJobRuns(job)
          deleteJobFile(job)

          // A legacy definition of the same slug lives in the config folder,
          // which the scheduler does not write to.
          const legacyPath = join(LEGACY_JOBS_DIR, `${job.slug}.json`)
          const legacyLeft = existsSync(legacyPath) ? legacyPath : undefined

          const archived = archiveJobHistory(job)

          const lines = [`Deleted job "${job.name}"`]
          if (stoppedRuns.length > 0) lines.push(`Stopped: ${stoppedRuns.join(", ")}`)
          if (archived.length > 0) lines.push(`Archived history:\n${archived.map((path) => `- ${path}`).join("\n")}`)
          if (legacyLeft) lines.push(`Legacy definition left in place (remove it by hand): ${legacyLeft}`)
          return okResult(format, lines.join("\n"), { job, stoppedRuns, archived, legacyLeft })
        },
      }),

      cleanup_global: tool({
        description:
          "Clean up scheduler artifacts globally across all scopes. Removes job definitions everywhere (legacy definitions in the OpenCode config folder are listed, not removed); optionally remove logs and run history.",
        args: {
          includeHistory: tool.schema
            .boolean()
            .optional()
            .describe("Also remove run history and logs across all scopes (default false)."),
          confirm: tool.schema
            .boolean()
            .optional()
            .describe("Set true to execute deletion. Default is dry run with no destructive changes."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const includeHistory = args.includeHistory === true
          const dryRun = args.confirm !== true

          const plan = buildGlobalCleanupPlan(includeHistory)
          const execution = executeGlobalCleanup(plan, { dryRun, includeHistory })
          const output = formatGlobalCleanupOutput(execution)

          return okResult(format, output, {
            dryRun: execution.dryRun,
            includeHistory: execution.includeHistory,
            removed: execution.removed,
            leftInPlace: execution.leftInPlace,
            errors: execution.errors,
            scopeIds: plan.scopeIds,
            jobsConsidered: plan.jobsToUninstall.length,
          })
        },
      }),

      run_job: tool({
        description: "Run a scheduled job immediately",
        args: {
          name: tool.schema.string().describe("The job name or slug"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          // Optional overrides for a one-off run
          prompt: tool.schema.string().optional().describe("Override prompt message for this run."),
          slashCommand: tool.schema.string().optional().describe("Override opencode slash command for this run. This is NOT a shell command."),
          slashCommandArgs: tool.schema.string().optional().describe("Override arguments for the slash command."),
          files: tool.schema.string().optional().describe("Override comma-separated files/dirs to attach"),
          agent: tool.schema.string().optional().describe("Override agent"),
          model: tool.schema.string().optional().describe("Override model"),
          variant: tool.schema.string().optional().describe("Override variant"),
          title: tool.schema.string().optional().describe("Override title"),
          share: tool.schema.boolean().optional().describe("Override share flag"),
          continue: tool.schema.boolean().optional().describe("Override continue flag"),
          session: tool.schema.string().optional().describe("Override session id"),
          runFormat: tool.schema.string().optional().describe("Override run output format (default|json)"),
          port: tool.schema.number().optional().describe("Override port"),
          attachUrl: tool.schema.string().optional().describe("Override attach URL"),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const scopeId = deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))
          const job = findJobByName(args.name, { scopeId })

          if (!job) {
            return errorResult(format, `Job "${args.name}" not found. Use list_jobs to see available jobs.`)
          }

          const parseFiles = (raw?: unknown): string[] | undefined => {
            if (raw === undefined) return undefined
            if (typeof raw !== "string") return undefined
            const items = raw
              .split(",")
              .map((item) => item.trim())
              .filter(Boolean)
            return items.length ? items : undefined
          }

          const baseRun = (() => {
            try {
              return normalizeRunSpec(getJobRun(job))
            } catch {
              return {}
            }
          })()

          const overrideCandidate: JobRunSpec = {
            ...baseRun,
            prompt: args.prompt !== undefined ? args.prompt : baseRun.prompt,
            slashCommand: args.slashCommand !== undefined ? args.slashCommand : baseRun.slashCommand,
            slashCommandArgs: args.slashCommandArgs !== undefined ? args.slashCommandArgs : baseRun.slashCommandArgs,
            files: args.files !== undefined ? parseFiles(args.files) : baseRun.files,
            agent: args.agent !== undefined ? args.agent : baseRun.agent,
            model: args.model !== undefined ? args.model : baseRun.model,
            variant: args.variant !== undefined ? args.variant : baseRun.variant,
            title: args.title !== undefined ? args.title : baseRun.title,
            share: args.share !== undefined ? args.share : baseRun.share,
            continue: args.continue !== undefined ? args.continue : baseRun.continue,
            session: args.session !== undefined ? args.session : baseRun.session,
            runFormat: args.runFormat !== undefined ? parseRunFormatInput(args.runFormat) : baseRun.runFormat,
            port: args.port !== undefined ? args.port : baseRun.port,
            attachUrl: args.attachUrl !== undefined ? args.attachUrl : baseRun.attachUrl,
          }

          let runOverride: JobRunSpec
          try {
            runOverride = normalizeRunSpec(overrideCandidate)
            validateRunSpecForHost(runOverride)
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Invalid run override: ${msg}`)
          }

          const runJob: Job = {
            ...job,
            run: runOverride,
          }

          let runResult
          try {
            runResult = runJobNow(runJob)
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error)
            return errorResult(format, `Failed to start job "${job.name}": ${msg}`)
          }

          const logs = getJobLogs(runJob)
          const attachHint = runOverride.attachUrl ? `\nAttach: opencode attach ${runOverride.attachUrl}` : ""
          const logSection = logs ? `\nLatest logs:\n${logs}` : "\nNo logs yet. Check again soon."

          return okResult(
            format,
            `Triggered "${job.name}" (fire-and-forget).\nLogs: ${runResult.logPath}${attachHint}${logSection}`,
            {
              job: runResult.job ?? job,
              startedAt: runResult.startedAt,
              logPath: runResult.logPath,
              pid: runResult.pid,
            }
          )
        },
      }),

      job_logs: tool({
        description: "View the latest logs from a scheduled job",
        args: {
          name: tool.schema.string().describe("The job name or slug"),
          scopeRoot: tool.schema
            .string()
            .describe("The project root directory for scoping. Always provide this to ensure correct project scoping — the server default may not match the active project."),
          lines: tool.schema
            .number()
            .optional()
            .describe("Number of lines from the end of the log (default 200)."),
          format: tool.schema.string().optional().describe("Optional: output format ('text' or 'json')."),
        },
        async execute(args) {
          const format = normalizeFormat(args.format)
          const scopeId = deriveScopeId(normalizeWorkdirPath(args.scopeRoot || process.cwd()))
          const job = findJobByName(args.name, { scopeId })

          if (!job) {
            return errorResult(format, `Job "${args.name}" not found.`)
          }

          const tailLines = typeof args.lines === "number" && Number.isFinite(args.lines) ? args.lines : 200
          const logs = getJobLogs(job, { tailLines, maxChars: 20000 })
          const logPath = getLogPath(job)

          if (!logs) {
            return okResult(format, `No logs found for "${job.name}". The job may not have run yet.`, {
              job,
              logPath,
              logs: "",
            })
          }

          return okResult(format, `Logs for ${job.name}\n\n${logs}`, { job, logPath, logs })
        },
      }),
}

// Until the state migration allows it, a tool returns the migration's error
// instead of touching storage.
for (const [name, definition] of Object.entries(TOOLS)) {
  const execute = definition.execute.bind(definition) as (args: unknown, context: unknown) => Promise<string>
  definition.execute = (async (args: unknown, context: unknown) => {
    const blocked = stateGateMessage(name)
    if (blocked) return errorResult(normalizeFormat((args as { format?: string } | undefined)?.format), blocked)
    return execute(args, context)
  }) as typeof definition.execute
}

// Plugin start, in both entry points: the state migration first, before
// anything else touches storage.
function startPlugin(): void {
  runStateMigration()
  refreshSupervisorScript()
}

// OpenCode 1: returns the tool map.
const SchedulerPlugin: Plugin = async () => {
  HOST_GENERATION = 1
  startPlugin()
  return { tool: TOOLS }
}

// OpenCode 2: registers the same tools through a tool transform. Input is
// validated with the same zod schema OpenCode 1 uses, so execute() sees
// identical args on both hosts.
async function setupV2(ctx: PluginV2Context): Promise<() => Promise<void>> {
  HOST_GENERATION = 2
  startPlugin()
  // OpenCode 2's `--` rewrite, on the migrated state.
  migrateStoredInvocations()
  const definitions = Object.entries(TOOLS).map(([name, definition]) => {
    const schema = tool.schema.object(definition.args)
    const { $schema: _ignored, ...input } = tool.schema.toJSONSchema(schema) as Record<string, unknown>
    return { name, definition, schema, input }
  })
  await ctx.tool.transform((editor) => {
    for (const { name, definition, schema, input } of definitions) {
      editor.add({
        name,
        description: definition.description,
        input,
        execute: async (raw: unknown) => {
          const parsed = schema.safeParse(raw ?? {})
          if (!parsed.success) {
            return { content: `Invalid arguments for ${name}: ${parsed.error.message}` }
          }
          const output = await definition.execute(parsed.data as never, undefined as never)
          return { content: typeof output === "string" ? output : JSON.stringify(output) }
        },
      })
    }
  })
  return startJobFeed(ctx)
}

// Serves the TUI sidebar (src/tui.tsx): `list` returns this location's jobs,
// and `changed` fires when a job file or run lock in its scopes changes,
// including runs the OS scheduler starts outside OpenCode.
async function startJobFeed(ctx: PluginV2Context): Promise<() => Promise<void>> {
  // No scopes while the state may not be created: watching them would.
  const scopeIds = stateBlocked()
    ? []
    : uniqueStrings(
        [ctx.location.directory, ctx.location.project.directory].map((dir) => deriveScopeId(normalizeWorkdirPath(dir)))
      )

  let registration: Awaited<ReturnType<typeof ctx.rpc.register<typeof SchedulerRpc>>>
  try {
    registration = await ctx.rpc.register(SchedulerRpc, {
      list: async () => ({ scopeIds, jobs: listJobSummaries(scopeIds) }),
    })
  } catch (error) {
    console.error("[opencode-scheduler] sidebar RPC unavailable:", error)
    return async () => {}
  }

  const timers = new Map<string, ReturnType<typeof setTimeout>>()
  const notify = (scopeId: string) => {
    clearTimeout(timers.get(scopeId))
    timers.set(
      scopeId,
      setTimeout(() => {
        timers.delete(scopeId)
        registration.events.emit("changed", { scopeId }).catch(() => {})
      }, 250)
    )
  }

  const watchers: FSWatcher[] = []
  for (const scopeId of scopeIds) {
    ensureScopeStorage(scopeId)
    for (const dir of [scopeJobsDir(scopeId), scopeLocksDir(scopeId)]) {
      try {
        const watcher = watch(dir, () => notify(scopeId))
        watcher.on("error", () => watcher.close())
        watchers.push(watcher)
      } catch (error) {
        console.error(`[opencode-scheduler] cannot watch ${dir}:`, error)
      }
    }
  }

  return async () => {
    for (const watcher of watchers) watcher.close()
    for (const timer of timers.values()) clearTimeout(timer)
    timers.clear()
    await registration.dispose()
  }
}

function uniqueStrings(values: string[]): string[] {
  return Array.from(new Set(values))
}

// One package for both hosts: OpenCode 1 (>= 1.18.29) calls server(), OpenCode 2
// calls setup(). Only the default export, so OpenCode 1 registers it once.
export default {
  id: "opencode-scheduler",
  server: SchedulerPlugin,
  setup: setupV2,
}
