// The scheduler runs with the OpenCode config folder read-only: the one-time
// migration copies the old state out of it and retargets the installed timers
// in place, the tools do their work in the new state root, and the config
// folder is never written to again.
import { afterEach, describe, expect, test } from "bun:test"
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "fs"
import { dirname, join } from "path"
import {
  cleanupHomes,
  jobRecord,
  makeHome,
  newJobPath,
  newLogPath,
  newRunsPath,
  seedOldJob,
  seedOldSystemdUnit,
  snapshot,
  startPlugin,
} from "./fixtures/old-state"

afterEach(cleanupHomes)

// A read-only config folder needs a non-root user; root writes anywhere.
const readOnly = test.skipIf(process.getuid?.() === 0)

describe("read-only config folder", () => {
  readOnly("the tools run and leave the config folder untouched", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    const legacy = join(home.config, "jobs", "legacy.json")
    mkdirSync(join(home.config, "jobs"), { recursive: true })
    writeFileSync(legacy, JSON.stringify(jobRecord(home, "legacy")))

    expect(Bun.spawnSync(["chmod", "-R", "a-w", home.config]).exitCode).toBe(0)
    const before = snapshot(home.config)

    const result = await startPlugin(home, {
      calls: [
        ["list_jobs", { scopeRoot: home.workdir }],
        ["list_jobs", { scopeRoot: home.workdir, includeLegacy: true }],
        ["schedule_job", { name: "nightly", schedule: "0 9 * * *", prompt: "Run the report.", scopeRoot: home.workdir }],
        ["update_job", { name: "cycle", schedule: "30 9 * * *", scopeRoot: home.workdir }],
        ["run_job", { name: "cycle", scopeRoot: home.workdir }],
        ["delete_job", { name: "nightly", scopeRoot: home.workdir }],
        ["cleanup_global", { confirm: true }],
      ],
    })
    expect(result.code).toBe(0)
    expect(result.outputs).toHaveLength(7)
    const [listed, listedLegacy, scheduled, updated, ran, deleted, cleaned] = result.outputs
    for (const output of result.outputs) {
      expect(output).not.toContain("Failed")
      expect(output).not.toContain("not finished")
      expect(output).not.toContain("error")
    }
    // The legacy job is read from the config folder and listed.
    expect(listedLegacy).toContain("legacy (legacy)")
    expect(scheduled).toContain('Scheduled "nightly"')
    expect(updated).toContain('Updated job "cycle"')
    expect(ran).toContain('Triggered "cycle"')
    expect(deleted).toContain('Deleted job "nightly"')
    // cleanup_global lists the legacy definition instead of removing it.
    expect(cleaned).toContain("Legacy job definitions left in place: 1")
    expect(cleaned).toContain(legacy)

    // The migration copied the old state before anything else.
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(snapshot(home.config)).toEqual(before)
  }, 20_000)

  readOnly("the supervisor runs a migrated job and writes only under the root", async () => {
    const home = makeHome({ crontabAvailable: false })
    // A log without the marker: after the run it must hold it.
    seedOldJob(home, "cycle", { log: "previous log\n" })
    seedOldSystemdUnit(home, "cycle")
    expect(Bun.spawnSync(["chmod", "-R", "a-w", home.config]).exitCode).toBe(0)
    const before = snapshot(home.config)

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    // The migration only reads the config folder: not one byte changed.
    expect(snapshot(home.config)).toEqual(before)

    const runs = newRunsPath(home, "cycle")
    expect(readFileSync(runs, "utf-8").trim().split("\n")).toHaveLength(1)

    const proc = Bun.spawnSync(["perl", join(home.root, "supervisor.pl"), newJobPath(home, "cycle")], {
      env: { ...process.env, HOME: home.dir, XDG_STATE_HOME: "" },
    })
    expect(proc.exitCode).toBe(0)

    // The run gained a line in the history and a header in the log.
    const records = readFileSync(runs, "utf-8").trim().split("\n")
    expect(records).toHaveLength(2)
    const last = JSON.parse(records.at(-1)!)
    expect(last.status).toBe("success")
    expect(last.exitCode).toBe(0)
    const log = readFileSync(newLogPath(home, "cycle"), "utf-8")
    expect(log).toContain("previous log")
    expect(log).toContain("=== Scheduled run")
    expect(log).toContain("status=success")
    // The run wrote under the root only.
    expect(snapshot(home.config)).toEqual(before)
  }, 20_000)
})

describe("writable legacy fixture", () => {
  test("delete_job and cleanup_global leave the legacy definition in place", async () => {
    const home = makeHome()
    const legacy = join(home.config, "jobs", "cycle.json")
    mkdirSync(join(home.config, "jobs"), { recursive: true })
    writeFileSync(legacy, JSON.stringify(jobRecord(home, "cycle")))
    // The scoped job a migration (or an older start) would have left.
    const scoped = newJobPath(home, "cycle")
    mkdirSync(dirname(scoped), { recursive: true })
    writeFileSync(scoped, JSON.stringify(jobRecord(home, "cycle")))

    const result = await startPlugin(home, {
      calls: [
        ["delete_job", { name: "cycle", scopeRoot: home.workdir }],
        ["cleanup_global", { confirm: true }],
      ],
    })
    expect(result.code).toBe(0)
    const [deleted, cleaned] = result.outputs

    expect(deleted).toContain('Deleted job "cycle"')
    expect(deleted).toContain("Legacy definition left in place")
    expect(deleted).toContain(legacy)
    expect(existsSync(legacy)).toBe(true)

    expect(cleaned).toContain("Legacy job definitions left in place: 1")
    expect(cleaned).toContain(legacy)
    expect(existsSync(legacy)).toBe(true)
  }, 20_000)
})