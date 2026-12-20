import { afterEach, describe, expect, test } from "bun:test"
import { appendFileSync, chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from "fs"
import { dirname, join } from "path"
import { plistProgramArguments } from "./fixtures/backends"
import {
  backends,
  cleanupHomes,
  jobRecord,
  launchdLabel,
  makeHome,
  newJobPath,
  newLogPath,
  newRunsPath,
  oldCronBlock,
  oldJobPath,
  oldLogPath,
  oldRunsPath,
  plistPath,
  seedOldJob,
  seedOldPlist,
  seedOldSystemdUnit,
  setBackends,
  snapshot,
  startPlugin,
  systemdUnitPath,
  type Home,
} from "./fixtures/old-state"

afterEach(cleanupHomes)

const LOCK_CONTENDER = join(import.meta.dir, "fixtures", "lock-contender.ts")

// A pid no process holds, for a migration lock that has to be taken over.
function deadPid(): number {
  for (let pid = 999999; pid > 1; pid -= 1) {
    try {
      process.kill(pid, 0)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ESRCH") return pid
    }
  }
  throw new Error("no dead pid found")
}

// The state root's parent, where <root>.migrate.lock sits beside the root.
function lockPath(home: Home): string {
  return `${home.root}.migrate.lock`
}

function writeLock(home: Home, pid: number): void {
  mkdirSync(dirname(lockPath(home)), { recursive: true })
  writeFileSync(lockPath(home), `${pid}\n`)
}

// Spawns `sleep <seconds>` and returns the subprocess, for a lock or run that
// a live pid must hold.
function spawnSleep(seconds = 30) {
  return Bun.spawn(["sleep", String(seconds)])
}

async function killSleep(proc: ReturnType<typeof spawnSleep>): Promise<void> {
  proc.kill()
  await proc.exited
}

// One lock-contender process: prints "won" or "lost".
async function runContender(home: Home): Promise<string> {
  const proc = Bun.spawn(["bun", LOCK_CONTENDER, home.dir, home.root], {
    cwd: home.workdir,
    stdout: "pipe",
    stderr: "pipe",
  })
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ])
  if (code !== 0) throw new Error(`lock contender exited with ${code}: ${stderr}`)
  return stdout.trim()
}

describe("state migration: copy", () => {
  test("copies the old state with modes and timestamps plus owner write, retargets the timer, writes the marker", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    const stamp = new Date("2026-11-01T10:00:00.000Z")
    for (const path of [oldJobPath(home, "cycle"), oldRunsPath(home, "cycle"), oldLogPath(home, "cycle")]) {
      chmodSync(path, 0o444)
      utimesSync(path, stamp, stamp)
    }

    const first = await startPlugin(home)
    expect(first.code).toBe(0)

    for (const [from, to] of [
      [oldJobPath(home, "cycle"), newJobPath(home, "cycle")],
      [oldRunsPath(home, "cycle"), newRunsPath(home, "cycle")],
      [oldLogPath(home, "cycle"), newLogPath(home, "cycle")],
    ]) {
      expect(readFileSync(to, "utf-8")).toBe(readFileSync(from, "utf-8"))
      expect(statSync(to).mode & 0o777).toBe(0o644)
      expect(statSync(to).mtimeMs).toBe(stamp.getTime())
    }

    const service = readFileSync(unit, "utf-8")
    expect(service).toContain(`ExecStart="/usr/bin/perl" "${join(home.root, "supervisor.pl")}" "${newJobPath(home, "cycle")}"`)
    expect(service).toContain(`StandardOutput=append:${newLogPath(home, "cycle")}`)
    expect(service).not.toContain(home.oldScheduler)
    expect(backends(home).calls).toEqual([["systemctl", "--user", "daemon-reload"]])

    const marker = JSON.parse(readFileSync(join(home.root, "migrated.json"), "utf-8"))
    expect(marker.from).toBe(home.oldScheduler)
    expect(marker.strays).toEqual([])
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
    expect(existsSync(join(home.root, "supervisor.pl"))).toBe(true)

    const before = snapshot(home.dir).filter((line) => !line.startsWith(home.backends))
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(backends(home).calls).toEqual([["systemctl", "--user", "daemon-reload"]])
    expect(snapshot(home.dir).filter((line) => !line.startsWith(home.backends))).toEqual(before)
  }, 20_000)
})

// A managed crontab block plus user lines around it, blank lines and trailing
// whitespace included, so a retarget has to leave everything but the one
// command line untouched.
function mixedCrontab(home: Home, slug: string): string {
  return `MAILTO=x\n\n${oldCronBlock(home, slug)}\n# mine  \n\n0 1 * * * /bin/mine   \n`
}

describe("state migration: timers", () => {
  test("a systemd job and a cron job are both retargeted in place", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "a")
    seedOldJob(home, "b")
    const unit = seedOldSystemdUnit(home, "a")
    const crontabText = mixedCrontab(home, "b")
    setBackends(home, (state) => {
      state.crontab = crontabText
    })

    const result = await startPlugin(home)
    expect(result.code).toBe(0)

    // The systemd unit names the new supervisor and the job under the root.
    const service = readFileSync(unit, "utf-8")
    expect(service).toContain(`ExecStart="/usr/bin/perl" "${join(home.root, "supervisor.pl")}" "${newJobPath(home, "a")}"`)
    expect(service).not.toContain(home.oldSupervisor)

    // The cron command line names the new supervisor and the job under the root.
    const afterCrontab = backends(home).crontab ?? ""
    const beforeLines = crontabText.split("\n")
    const afterLines = afterCrontab.split("\n")
    expect(afterLines.length).toBe(beforeLines.length)
    const replaced = beforeLines.findIndex((line) => line.includes(home.oldSupervisor))
    expect(replaced).toBeGreaterThanOrEqual(0)
    expect(afterLines[replaced]).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(afterLines[replaced]).toContain(`"${newJobPath(home, "b")}"`)

    // Every other byte of the crontab is unchanged: blank lines, the user's
    // own line and its trailing whitespace included.
    const beforeRest = beforeLines.filter((_, i) => i !== replaced).join("\n")
    const afterRest = afterLines.filter((_, i) => i !== replaced).join("\n")
    expect(afterRest).toBe(beforeRest)

    // The timer is retargeted, never enabled or started, and the crontab is
    // written once.
    for (const call of backends(home).calls) {
      if (call[0] === "systemctl") expect(call[2]).toBe("daemon-reload")
    }
    expect(backends(home).calls.filter((call) => call[0] === "crontab" && call[1] === "-")).toHaveLength(1)

    // No unit is installed for the cron job, and no new block is added.
    expect(readdirSync(join(home.dir, ".config", "systemd", "user")).sort()).toEqual([
      `opencode-job-${home.scopeId}-a.service`,
      `opencode-job-${home.scopeId}-a.timer`,
    ])
    expect(afterCrontab.split("# BEGIN opencode-scheduler").length - 1).toBe(1)

    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("a disabled systemd timer is retargeted with only a daemon-reload", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(backends(home).calls).toEqual([["systemctl", "--user", "daemon-reload"]])
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("an unloaded launchd label is retargeted in the plist but never loaded", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const plist = seedOldPlist(home, "cycle")

    const result = await startPlugin(home, { platform: "darwin" })
    expect(result.code).toBe(0)
    expect(plistProgramArguments(readFileSync(plist, "utf-8"))).toEqual([
      "/usr/bin/perl",
      join(home.root, "supervisor.pl"),
      newJobPath(home, "cycle"),
    ])
    expect(backends(home).loaded).toEqual({})
    expect(backends(home).calls.filter((call) => call[0] === "launchctl" && call[1] === "load")).toHaveLength(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("a loaded launchd label ends loaded on the new supervisor", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldPlist(home, "cycle", { loaded: true })

    const result = await startPlugin(home, { platform: "darwin" })
    expect(result.code).toBe(0)
    const label = launchdLabel(home, "cycle")
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))

    const calls = backends(home).calls
    const unload = calls.findIndex((call) => call[0] === "launchctl" && call[1] === "unload")
    const load = calls.findIndex((call) => call[0] === "launchctl" && call[1] === "load")
    expect(unload).toBeGreaterThanOrEqual(0)
    expect(load).toBeGreaterThan(unload)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("stray timers are left as they are, warned about and listed in the marker", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    // A unit whose job path is outside the old scopes, and one whose job file
    // does not exist: both run the old supervisor for a job that is not here.
    const ghost = seedOldSystemdUnit(home, "ghost", home.scopeId, "/elsewhere/ghost.json")
    const nojob = seedOldSystemdUnit(home, "nojob")

    const result = await startPlugin(home)
    expect(result.code).toBe(0)

    expect(readFileSync(ghost, "utf-8")).toContain(home.oldSupervisor)
    expect(readFileSync(ghost, "utf-8")).toContain("/elsewhere/ghost.json")
    expect(readFileSync(nojob, "utf-8")).toContain(home.oldSupervisor)
    expect(readFileSync(nojob, "utf-8")).toContain(oldJobPath(home, "nojob"))

    const warnings = result.stderr.split("\n").filter((line) => line.includes("left as it is"))
    expect(warnings).toHaveLength(2)
    expect(warnings.some((line) => line.includes("/elsewhere/ghost.json"))).toBe(true)
    expect(warnings.some((line) => line.includes(oldJobPath(home, "nojob")))).toBe(true)

    const marker = JSON.parse(readFileSync(join(home.root, "migrated.json"), "utf-8"))
    expect(marker.strays).toHaveLength(2)
    expect(marker.strays.map((stray: { jobPath: string }) => stray.jobPath)).toContain("/elsewhere/ghost.json")
    expect(marker.strays.map((stray: { jobPath: string }) => stray.jobPath)).toContain(oldJobPath(home, "nojob"))
  }, 20_000)

  test("a job with no old log folder gets its logs folder on the retarget", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle", { log: null })
    seedOldSystemdUnit(home, "cycle")

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "logs", home.scopeId))).toBe(true)
  }, 20_000)

  test("on non-Linux POSIX the crontab block is retargeted and the systemd unit is not", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    setBackends(home, (state) => {
      state.crontab = oldCronBlock(home, "cycle")
    })

    const result = await startPlugin(home, { platform: "freebsd" })
    expect(result.code).toBe(0)
    const crontab = backends(home).crontab ?? ""
    expect(crontab).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(crontab).toContain(`"${newJobPath(home, "cycle")}"`)
    expect(readFileSync(unit, "utf-8")).toContain(home.oldSupervisor)
    expect(readFileSync(unit, "utf-8")).not.toContain(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("on Windows the state is copied and marked without touching any timer", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    const crontabText = oldCronBlock(home, "cycle")
    setBackends(home, (state) => {
      state.crontab = crontabText
    })

    const result = await startPlugin(home, { platform: "win32" })
    expect(result.code).toBe(0)
    expect(backends(home).calls).toEqual([])
    expect(existsSync(newJobPath(home, "cycle"))).toBe(true)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(readFileSync(unit, "utf-8")).toContain(home.oldSupervisor)
    expect(backends(home).crontab).toBe(crontabText)
  }, 20_000)
})

// A read-only or unreadable tree needs a non-root user; root writes anywhere.
const notRoot = test.skipIf(process.getuid?.() === 0)

describe("state migration: failures retry at the next start", () => {
  test("a failed crontab write leaves the cron block for the next start", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "a")
    seedOldJob(home, "b")
    const unit = seedOldSystemdUnit(home, "a")
    const crontabText = mixedCrontab(home, "b")
    setBackends(home, (state) => {
      state.crontab = crontabText
      state.fail = [{ match: "crontab -" }]
    })

    const first = await startPlugin(home, { calls: [["list_jobs", { scopeRoot: home.workdir }]] })
    expect(first.code).toBe(0)
    // The systemd unit is retargeted; the crontab write failed, so it is old.
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    expect(backends(home).crontab).toBe(crontabText)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)
    // list_jobs works and carries the migration note.
    expect(first.outputs[0]).toContain("Note: the scheduler state migration")
    expect(first.outputs[0]).toContain("timer(s) still use the old supervisor")

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    const afterCrontab = backends(home).crontab ?? ""
    expect(afterCrontab).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(afterCrontab).toContain(`"${newJobPath(home, "b")}"`)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("a failing daemon-reload keeps the systemd entry for the next start", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    setBackends(home, (state) => {
      state.fail = [{ match: "systemctl --user daemon-reload" }]
    })

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // The unit file is already new, but the entry is kept because the reload
    // did not succeed.
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.entries).toHaveLength(1)
    expect(pending.entries[0].backend).toBe("systemd")
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(backends(home).calls).toContainEqual(["systemctl", "--user", "daemon-reload"])
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
  }, 30_000)

  test("a failing launchctl load puts the label back on the old supervisor for the retry", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const plist = seedOldPlist(home, "cycle", { loaded: true })
    const previousPlist = readFileSync(plist, "utf-8")
    setBackends(home, (state) => {
      state.fail = [{ match: "launchctl load", times: 1 }]
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(0)
    // Back on the old state: the plist is the previous content and the label
    // is loaded on the old supervisor; the entry is kept.
    expect(readFileSync(plist, "utf-8")).toBe(previousPlist)
    const label = launchdLabel(home, "cycle")
    expect(backends(home).loaded[label][1]).toBe(home.oldSupervisor)
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.entries).toHaveLength(1)
    expect(pending.entries[0].backend).toBe("launchd")
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  notRoot("a copy that fails mid-way leaves no root and retries cleanly", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    chmodSync(oldRunsPath(home, "cycle"), 0o000)

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // The copy failed part-way, so nothing was created and no backend ran.
    expect(existsSync(home.root)).toBe(false)
    expect(readFileSync(unit, "utf-8")).toContain(home.oldSupervisor)
    expect(backends(home).calls).toEqual([])

    chmodSync(oldRunsPath(home, "cycle"), 0o644)
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("a copy left by a dead process is removed and a live one is kept", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    const dead = `${home.root}.tmp-${deadPid()}`
    mkdirSync(join(dead, "scopes"), { recursive: true })
    const sleep = spawnSleep(30)
    const live = `${home.root}.tmp-${sleep.pid}`
    mkdirSync(live, { recursive: true })

    const result = await startPlugin(home)
    await killSleep(sleep)
    expect(result.code).toBe(0)
    expect(existsSync(dead)).toBe(false)
    expect(existsSync(live)).toBe(true)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("a root that already holds the copy is not copied a second time", async () => {
    const home = makeHome({ crontabAvailable: false })
    // An extra old scope with no timer, which must not be copied again.
    seedOldJob(home, "other", { scopeId: "other-000000000000" })
    mkdirSync(join(home.root, "scopes", home.scopeId, "jobs"), { recursive: true })
    writeFileSync(
      join(home.root, "migration-pending.json"),
      JSON.stringify({ from: "x", version: "x", createdAt: "x", entries: [] })
    )
    writeFileSync(newJobPath(home, "cycle"), JSON.stringify(jobRecord(home, "cycle")))

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(existsSync(join(home.root, "scopes", "other-000000000000"))).toBe(false)
  }, 20_000)

  test("a bare empty root is replaced by the copy", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    mkdirSync(home.root, { recursive: true })

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(newJobPath(home, "cycle"))).toBe(true)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("a non-empty root with neither file blocks the copy", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    mkdirSync(home.root, { recursive: true })
    writeFileSync(join(home.root, "stray.txt"), "stray")

    const result = await startPlugin(home, { calls: [["list_jobs", { scopeRoot: home.workdir }]] })
    const blocked = result.stderr.split("\n").filter((line) => line.includes("exists but holds neither"))
    expect(blocked).toHaveLength(1)
    expect(blocked[0]).toContain(home.root)
    expect(blocked[0]).toContain("[opencode-scheduler]")
    // Nothing was copied and the timer is untouched.
    expect(existsSync(join(home.root, "scopes"))).toBe(false)
    expect(readFileSync(unit, "utf-8")).toContain(home.oldSupervisor)
    // The gate refuses writes until the root is moved aside.
    expect(result.outputs[0]).toContain("has not finished")
  }, 20_000)
})

// A crash mid-retarget leaves the launchd label wherever it was; the next
// start picks the entry up and finishes the job.
describe("state migration: launchd recovery after a crash", () => {
  test("a crash between the plist write and unload retries cleanly", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const plist = seedOldPlist(home, "cycle", { loaded: true })
    setBackends(home, (state) => {
      state.exitOn = { match: "launchctl unload" }
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(99)
    // The plist is new, but the unload never ran: the label is still on the
    // old supervisor.
    expect(plistProgramArguments(readFileSync(plist, "utf-8"))[1]).toBe(join(home.root, "supervisor.pl"))
    const label = launchdLabel(home, "cycle")
    expect(backends(home).loaded[label][1]).toBe(home.oldSupervisor)

    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("a crash between unload and load leaves the label unloaded and retries cleanly", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldPlist(home, "cycle", { loaded: true })
    setBackends(home, (state) => {
      state.exitOn = { match: "launchctl load" }
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(99)
    // The unload ran, the load did not: the label is not loaded.
    const label = launchdLabel(home, "cycle")
    expect(backends(home).loaded[label]).toBeUndefined()

    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("a crash after the load but before the entry was removed retries cleanly", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldPlist(home, "cycle", { loaded: true })
    setBackends(home, (state) => {
      state.exitOn = { match: "launchctl load", after: true }
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(99)
    // The load took effect: the label is on the new supervisor, but the entry
    // is still pending and there is no marker yet.
    const label = launchdLabel(home, "cycle")
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(true)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    expect(backends(home).loaded[label][1]).toBe(join(home.root, "supervisor.pl"))
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(false)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("an unloaded label stays unloaded through a crash", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldPlist(home, "cycle")
    setBackends(home, (state) => {
      state.exitOn = { match: "launchctl list", after: true }
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(99)

    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    // The label was never loaded and stays unloaded; no load was ever made.
    expect(backends(home).loaded).toEqual({})
    expect(backends(home).calls.filter((call) => call[0] === "launchctl" && call[1] === "load")).toHaveLength(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)
})

describe("state migration: re-copy and the mutation gate", () => {
  test("while a timer is unfinished mutations are refused, the old state is copied again, and the gate then opens", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    setBackends(home, (state) => {
      state.fail = [{ match: "systemctl --user daemon-reload" }]
    })

    const first = await startPlugin(home, {
      calls: [
        ["schedule_job", { name: "extra", schedule: "0 9 * * *", scopeRoot: home.workdir }],
        ["update_job", { name: "cycle", schedule: "30 8 * * *", scopeRoot: home.workdir }],
        ["delete_job", { name: "cycle", scopeRoot: home.workdir }],
        ["run_job", { name: "cycle", scopeRoot: home.workdir }],
        ["cleanup_global", { confirm: true }],
        ["list_jobs", { scopeRoot: home.workdir }],
        ["get_job", { name: "cycle", scopeRoot: home.workdir }],
        ["job_logs", { name: "cycle", scopeRoot: home.workdir }],
      ],
    })
    expect(first.code).toBe(0)
    // The five mutating tools are refused with the migration message.
    for (const output of first.outputs.slice(0, 5)) {
      expect(output).toContain("Jobs cannot be changed yet")
      expect(output).toContain("not finished")
    }
    // The read tools work; list_jobs carries the note.
    expect(first.outputs[5]).toContain("Note: the scheduler state migration")
    expect(first.outputs[5]).toContain("timer(s) still use the old supervisor")
    expect(first.outputs[6]).toContain("Job: cycle")
    expect(first.outputs[7]).toContain("Logs for cycle")
    // The retarget is unfinished: the unit is already new, the entry is kept.
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.entries).toHaveLength(1)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    // As the old timer would: the old state moves on after the copy.
    const oldJob = JSON.parse(readFileSync(oldJobPath(home, "cycle"), "utf-8"))
    oldJob.lastRunAt = "2026-12-01T09:00:00.000Z"
    oldJob.lastRunStatus = "success"
    writeFileSync(oldJobPath(home, "cycle"), JSON.stringify(oldJob))
    appendFileSync(oldRunsPath(home, "cycle"), '{"runId":"2","status":"success"}\n')
    appendFileSync(oldLogPath(home, "cycle"), "=== Scheduled run 2 ===\n")

    // The next start finishes the retarget: the job is copied again right
    // before the timer goes live, so the new state is the old one, byte for
    // byte.
    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    for (const [from, to] of [
      [oldJobPath(home, "cycle"), newJobPath(home, "cycle")],
      [oldRunsPath(home, "cycle"), newRunsPath(home, "cycle")],
      [oldLogPath(home, "cycle"), newLogPath(home, "cycle")],
    ]) {
      expect(readFileSync(to, "utf-8")).toBe(readFileSync(from, "utf-8"))
    }
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)

    // A start after the migration changes nothing.
    const before = snapshot(home.root)
    const third = await startPlugin(home)
    expect(third.code).toBe(0)
    expect(snapshot(home.root)).toEqual(before)

    // The gate is open: mutations work again.
    const result = await startPlugin(home, {
      calls: [["update_job", { name: "cycle", schedule: "30 9 * * *", scopeRoot: home.workdir }]],
    })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Updated job "cycle"')
  }, 30_000)
})

describe("state migration: the lock and the gates", () => {
  test("two contenders on a lock naming a dead pid: exactly one wins, ten times over", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    for (let round = 0; round < 10; round += 1) {
      writeLock(home, deadPid())
      const outputs = await Promise.all([runContender(home), runContender(home)])
      expect(outputs.filter((output) => output === "won")).toHaveLength(1)
      expect(outputs.filter((output) => output === "lost")).toHaveLength(1)
    }
  }, 30_000)

  test("a live run in the old state blocks the copy until it ends", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    const sleep = spawnSleep(30)
    writeFileSync(join(home.oldScheduler, "scopes", home.scopeId, "locks", "cycle.json"), JSON.stringify({ pid: sleep.pid }))

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // Nothing was copied, the timer is untouched, no backend ran.
    expect(existsSync(home.root)).toBe(false)
    expect(readFileSync(unit, "utf-8")).toContain(home.oldSupervisor)
    expect(backends(home).calls).toEqual([])

    await killSleep(sleep)
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  test("list_jobs refuses while the copy has not happened and does not create the root", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const sleep = spawnSleep(30)
    writeFileSync(join(home.oldScheduler, "scopes", home.scopeId, "locks", "cycle.json"), JSON.stringify({ pid: sleep.pid }))

    const result = await startPlugin(home, { calls: [["list_jobs", { scopeRoot: home.workdir }]] })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain("has not finished")
    expect(existsSync(home.root)).toBe(false)

    await killSleep(sleep)
  }, 20_000)

  test("a live pid holding the migration lock blocks storage before and after the migration", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    const sleep = spawnSleep(30)
    writeLock(home, sleep.pid)

    const first = await startPlugin(home, {
      calls: [
        ["list_jobs", { scopeRoot: home.workdir }],
        ["schedule_job", { name: "extra", schedule: "0 9 * * *", scopeRoot: home.workdir }],
      ],
    })
    expect(first.code).toBe(0)
    // The migration was skipped: nothing was copied.
    expect(existsSync(home.root)).toBe(false)
    expect(first.outputs[0]).toContain("State migration in progress")
    expect(first.outputs[1]).toContain("State migration in progress")

    // Once the migration is done, a lock held by another live pid still
    // blocks storage.
    await killSleep(sleep)
    rmSync(lockPath(home), { force: true })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)

    const holder = spawnSleep(30)
    writeLock(home, holder.pid)
    const third = await startPlugin(home, {
      calls: [
        ["list_jobs", { scopeRoot: home.workdir }],
        ["schedule_job", { name: "extra", schedule: "0 9 * * *", scopeRoot: home.workdir }],
      ],
    })
    expect(third.code).toBe(0)
    expect(third.outputs[0]).toContain("State migration in progress")
    expect(third.outputs[1]).toContain("State migration in progress")

    await killSleep(holder)
  }, 30_000)
})
