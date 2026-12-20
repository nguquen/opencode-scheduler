import { afterEach, describe, expect, test } from "bun:test"
import {
  appendFileSync,
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from "fs"
import { dirname, join } from "path"
import { countUnfinishedTimers, migrationPaths } from "../src/state-dir"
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
  return deadPids(1)[0]
}

// `count` pids no process holds, highest first.
function deadPids(count: number): number[] {
  const pids: number[] = []
  for (let pid = 999999; pid > 1 && pids.length < count; pid -= 1) {
    try {
      process.kill(pid, 0)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ESRCH") pids.push(pid)
    }
  }
  if (pids.length < count) throw new Error("not enough dead pids found")
  return pids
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

// One lock-contender process: prints "won" or "lost". `barrier` is an empty
// folder both contenders wait in before a takeover, so both see the dead lock.
async function runContender(home: Home, barrier?: string): Promise<string> {
  const proc = Bun.spawn(["bun", LOCK_CONTENDER, home.dir, home.root, ...(barrier ? [barrier] : [])], {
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

  test("a symbolic link in the old state is copied as what it points to, a dangling one is left out", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const target = join(home.config, "elsewhere.json")
    writeFileSync(target, JSON.stringify(jobRecord(home, "linked")))
    symlinkSync(target, oldJobPath(home, "linked"))
    symlinkSync(join(home.dir, "nope.json"), oldJobPath(home, "gone"))

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)

    // The link is copied as the file it names, not as a link.
    const linked = newJobPath(home, "linked")
    expect(lstatSync(linked).isSymbolicLink()).toBe(false)
    expect(readFileSync(linked, "utf-8")).toBe(readFileSync(target, "utf-8"))

    // The dangling link is left out entirely.
    const gone = newJobPath(home, "gone")
    expect(existsSync(gone)).toBe(false)
    expect(() => lstatSync(gone)).toThrow()
  }, 20_000)

  test("the OpenCode 1 entry point migrates too", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")

    const result = await startPlugin(home, { entry: "v1" })
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
  }, 20_000)

  test("the migrated root is private", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(statSync(home.root).mode & 0o777).toBe(0o700)
  }, 20_000)
})

// A managed crontab block plus user lines around it, blank lines and trailing
// whitespace included, so a retarget has to leave everything but the one
// command line untouched.
function mixedCrontab(home: Home, slug: string): string {
  return `MAILTO=x\n\n${oldCronBlock(home, slug)}\n# mine  \n\n0 1 * * * /bin/mine   \n`
}

describe("state migration: timers", () => {
  test("crontab bytes that are not UTF-8 are written back unchanged", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "b")
    // Read as bytes, each one a character: 0xff 0xfe in a user comment.
    const crontabText = `# caf\u00ff\u00fe\n${oldCronBlock(home, "b")}\n`
    setBackends(home, (state) => {
      state.crontab = crontabText
    })

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    const after = backends(home).crontab ?? ""
    expect(after.split("\n")[0]).toBe("# caf\u00ff\u00fe")
    expect(after).toContain(`"${newJobPath(home, "b")}"`)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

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

  test("a loaded label is read from launchctl list output that is not quoted", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldPlist(home, "cycle", { loaded: true })
    setBackends(home, (state) => {
      state.launchctlUnquoted = true
    })

    const result = await startPlugin(home, { platform: "darwin" })
    expect(result.code).toBe(0)
    expect(backends(home).loaded[launchdLabel(home, "cycle")][1]).toBe(join(home.root, "supervisor.pl"))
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

    // The v1 entry point has no job feed, so only the retarget can create the
    // logs folder.
    const result = await startPlugin(home, { entry: "v1" })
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

  test("a commented-out cron line is retargeted and stays commented", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "b")
    const block = oldCronBlock(home, "b").split("\n")
    const index = block.findIndex((line) => line.includes(home.oldSupervisor))
    expect(index).toBeGreaterThanOrEqual(0)
    block[index] = `# ${block[index]}`
    const crontabText = block.join("\n")
    setBackends(home, (state) => {
      state.crontab = crontabText
    })

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)

    const beforeLines = crontabText.split("\n")
    const afterLines = (backends(home).crontab ?? "").split("\n")
    expect(afterLines.length).toBe(beforeLines.length)
    // The same line, still commented out, names the new supervisor and job.
    expect(afterLines[index]).toMatch(/^# /)
    expect(afterLines[index]).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(afterLines[index]).toContain(`"${newJobPath(home, "b")}"`)
    // Every other line is byte-identical.
    const beforeRest = beforeLines.filter((_, i) => i !== index)
    const afterRest = afterLines.filter((_, i) => i !== index)
    expect(afterRest).toEqual(beforeRest)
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
    // The reload of the first start (which failed) and the retry of this one.
    expect(backends(home).calls.filter((call) => call[0] === "systemctl" && call[2] === "daemon-reload")).toHaveLength(2)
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

  test("folders beside the root that look like copies are left alone", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    // None of these is the copy folder of this process: a dead pid's, an
    // empty suffix and a date, none of them touched.
    const folders = [`${home.root}.tmp-${deadPid()}`, `${home.root}.tmp-`, `${home.root}.tmp-20261220`]
    for (const folder of folders) {
      mkdirSync(join(folder, "scopes"), { recursive: true })
      writeFileSync(join(folder, "marker.txt"), `${folder}\n`)
    }

    const result = await startPlugin(home)
    expect(result.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    for (const folder of folders) {
      expect(existsSync(folder)).toBe(true)
      expect(readFileSync(join(folder, "marker.txt"), "utf-8")).toBe(`${folder}\n`)
    }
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

  notRoot("a job whose copy fails at activation gets its previous unit back", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "a")
    seedOldJob(home, "b")
    const unitA = seedOldSystemdUnit(home, "a")
    const unitB = seedOldSystemdUnit(home, "b")
    const bBefore = readFileSync(unitB, "utf-8")
    setBackends(home, (state) => {
      state.fail = [{ match: "systemctl --user daemon-reload" }]
    })

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // Both units are rewritten, but the reload failed: both entries are kept.
    expect(readFileSync(unitA, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    expect(readFileSync(unitB, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.entries).toHaveLength(2)

    // b's job cannot be copied again at activation: its runs file is unreadable.
    chmodSync(oldRunsPath(home, "b"), 0o000)
    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    // a went live; b is back on its previous unit until its copy succeeds.
    expect(readFileSync(unitA, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    expect(readFileSync(unitB, "utf-8")).toBe(bBefore)
    const kept = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(kept.entries).toHaveLength(1)
    expect(kept.entries[0].id).toBe(unitB)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)
    // The failed reload of the first start plus the reload that took a live.
    expect(backends(home).calls.filter((call) => call[0] === "systemctl" && call[2] === "daemon-reload")).toHaveLength(2)

    chmodSync(oldRunsPath(home, "b"), 0o644)
    const third = await startPlugin(home)
    expect(third.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(readFileSync(unitB, "utf-8")).toContain(join(home.root, "supervisor.pl"))
  }, 30_000)

  test("a job with a systemd unit and a cron block keeps the runs its live timer recorded", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    const crontabText = mixedCrontab(home, "cycle")
    setBackends(home, (state) => {
      state.crontab = crontabText
      state.fail = [{ match: "crontab -" }]
    })

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // The systemd unit went live, the cron write failed: the job is not
    // copied over the runs a live timer of it records.
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
    expect(backends(home).crontab).toBe(crontabText)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.live).toEqual([`${home.scopeId}/cycle`])

    // As the live systemd timer would: a run under the root.
    appendFileSync(newRunsPath(home, "cycle"), '{"runId":"new","status":"success"}\n')

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    const afterCrontab = backends(home).crontab ?? ""
    expect(afterCrontab).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(afterCrontab).toContain(`"${newJobPath(home, "cycle")}"`)
    // The run the live timer recorded is still there.
    expect(readFileSync(newRunsPath(home, "cycle"), "utf-8")).toContain('{"runId":"new","status":"success"}\n')
  }, 30_000)
})

// A timer the migration cannot see keeps it from finishing: nothing is marked
// done until every timer could be found.
describe("state migration: discovery failures", () => {
  test("a crontab that cannot be read keeps the migration unfinished", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "a")
    seedOldJob(home, "b")
    const unit = seedOldSystemdUnit(home, "a")
    const crontabText = mixedCrontab(home, "b")
    setBackends(home, (state) => {
      state.crontab = crontabText
      state.fail = [{ match: "crontab -l" }]
    })

    const first = await startPlugin(home, {
      calls: [
        ["schedule_job", { name: "extra", schedule: "0 9 * * *", scopeRoot: home.workdir }],
        ["list_jobs", { scopeRoot: home.workdir }],
      ],
    })
    expect(first.code).toBe(0)
    // The systemd unit is retargeted, but the cron block cannot be seen, so
    // nothing is marked done.
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)
    expect(first.outputs[0]).toContain("Jobs cannot be changed yet")
    expect(first.outputs[1]).toContain("Note: the scheduler state migration")
    expect(backends(home).crontab).toBe(crontabText)
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    const afterCrontab = backends(home).crontab ?? ""
    expect(afterCrontab).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(afterCrontab).toContain(`"${newJobPath(home, "b")}"`)
  }, 30_000)

  notRoot("an unreadable systemd folder keeps the migration unfinished", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const unit = seedOldSystemdUnit(home, "cycle")
    const systemdDir = join(home.dir, ".config", "systemd", "user")
    chmodSync(systemdDir, 0o000)

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // The copy happened, but a timer folder that cannot be read keeps the
    // migration from finishing.
    expect(existsSync(join(home.root, "migration-pending.json"))).toBe(true)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    chmodSync(systemdDir, 0o755)
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(readFileSync(unit, "utf-8")).toContain(join(home.root, "supervisor.pl"))
  }, 30_000)

  test("a crontab read that fails once leaves the marker for the next start, which names the stray", async () => {
    const home = makeHome({ crontabAvailable: true })
    seedOldJob(home, "cycle")
    // A cron block for a job that is not in the old state: a stray the marker
    // must name.
    setBackends(home, (state) => {
      state.crontab = oldCronBlock(home, "ghost")
      state.fail = [{ match: "crontab -l", times: 1 }]
    })

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // The crontab could not be read, so a start that may have missed a stray
    // is not marked done, even though nothing is unfinished.
    expect(existsSync(join(home.root, "migrated.json"))).toBe(false)

    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    const marker = JSON.parse(readFileSync(join(home.root, "migrated.json"), "utf-8"))
    expect(marker.strays).toHaveLength(1)
    expect(marker.strays[0].backend).toBe("cron")
  }, 30_000)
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
    const plist = seedOldPlist(home, "cycle")
    const previousPlist = readFileSync(plist, "utf-8")
    setBackends(home, (state) => {
      state.exitOn = { match: "launchctl list", after: true }
    })

    const first = await startPlugin(home, { platform: "darwin" })
    expect(first.code).toBe(99)
    // The crash landed right after the wasLoaded probe, before the entry was
    // added: the copy is there, the journal holds nothing.
    const pendingPath = join(home.root, "migration-pending.json")
    expect(existsSync(pendingPath)).toBe(true)
    expect(JSON.parse(readFileSync(pendingPath, "utf-8")).entries).toEqual([])

    // What the crashed start would have left in the journal.
    const pending = JSON.parse(readFileSync(pendingPath, "utf-8"))
    pending.entries.push({
      backend: "launchd",
      id: plist,
      label: launchdLabel(home, "cycle"),
      scopeId: home.scopeId,
      slug: "cycle",
      previous: previousPlist,
      wasLoaded: false,
    })
    writeFileSync(pendingPath, JSON.stringify(pending, null, 2))

    const second = await startPlugin(home, { platform: "darwin" })
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    expect(plistProgramArguments(readFileSync(plist, "utf-8"))).toEqual([
      "/usr/bin/perl",
      join(home.root, "supervisor.pl"),
      newJobPath(home, "cycle"),
    ])
    // The label was never loaded and stays unloaded; no load was ever made.
    expect(backends(home).loaded).toEqual({})
    expect(backends(home).calls.filter((call) => call[0] === "launchctl" && call[1] === "load")).toHaveLength(0)
    expect(existsSync(pendingPath)).toBe(false)
  }, 30_000)
})

// A crash after a successful daemon-reload leaves the entry pending while
// systemd already runs the unit on the new supervisor; the next start must
// not copy the old state over the runs it recorded.
describe("state migration: systemd recovery after a crash", () => {
  test("a crash after a successful daemon-reload keeps the runs the new supervisor recorded", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    setBackends(home, (state) => {
      state.exitOn = { match: "systemctl --user daemon-reload", after: true }
    })

    const first = await startPlugin(home)
    expect(first.code).toBe(99)
    // The reload took effect, but the process ended before the entry was
    // removed.
    const pending = JSON.parse(readFileSync(join(home.root, "migration-pending.json"), "utf-8"))
    expect(pending.entries).toHaveLength(1)
    expect(pending.entries[0].backend).toBe("systemd")

    // As the new supervisor would: a run recorded under the root.
    appendFileSync(newRunsPath(home, "cycle"), '{"runId":"new","status":"success"}\n')
    appendFileSync(newLogPath(home, "cycle"), "=== Scheduled run new ===\n")

    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
    // systemd already runs the unit on the new supervisor: the entry is
    // replayed away without a copy, and the runs stand.
    expect(readFileSync(newRunsPath(home, "cycle"), "utf-8")).toContain('{"runId":"new","status":"success"}\n')
    expect(readFileSync(newLogPath(home, "cycle"), "utf-8")).toContain("=== Scheduled run new ===\n")
    expect(backends(home).calls.filter((call) => call[0] === "systemctl" && call[2] === "daemon-reload")).toHaveLength(1)
    expect(
      backends(home).calls.some(
        (call) => call[0] === "systemctl" && call[2] === "show" && call[6] === `opencode-job-${home.scopeId}-cycle.service`
      )
    ).toBe(true)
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
      // A fresh barrier per round: both contenders read the dead lock before
      // either takes it over.
      const barrier = join(home.dir, `barrier-${round}`)
      mkdirSync(barrier)
      const outputs = await Promise.all([runContender(home, barrier), runContender(home, barrier)])
      expect(outputs.filter((output) => output === "won")).toHaveLength(1)
      expect(outputs.filter((output) => output === "lost")).toHaveLength(1)
    }
  }, 30_000)

  test("two contenders on a dead lock and a dead takeover claim: exactly one wins, ten times over", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    for (let round = 0; round < 10; round += 1) {
      // The lock names dead pid A and a claim left by dead pid B names dead
      // pid B: the takeover goes one level down.
      const [a, b] = deadPids(2)
      writeLock(home, a)
      const claim = `${lockPath(home)}.takeover-${a}`
      writeFileSync(claim, `${b}\n`)
      const barrier = join(home.dir, `barrier-${round}`)
      mkdirSync(barrier)
      const outputs = await Promise.all([runContender(home, barrier), runContender(home, barrier)])
      expect(outputs.filter((output) => output === "won")).toHaveLength(1)
      expect(outputs.filter((output) => output === "lost")).toHaveLength(1)
      // The claim was taken over: it no longer holds the dead pid B, or it
      // is gone.
      if (existsSync(claim)) {
        expect(readFileSync(claim, "utf-8")).not.toBe(`${b}\n`)
      }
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

    const result = await startPlugin(home, {
      calls: [["list_jobs", { scopeRoot: home.workdir }], ["get_version", {}]],
    })
    expect(result.code).toBe(0)
    // Every tool waits for the copy, get_version included.
    expect(result.outputs[0]).toContain("has not finished")
    expect(result.outputs[1]).toContain("has not finished")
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

  test("pending entries that name no managed timer are ignored", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    seedOldSystemdUnit(home, "cycle")
    setBackends(home, (state) => {
      state.fail = [{ match: "systemctl --user daemon-reload" }]
    })
    const first = await startPlugin(home)
    expect(first.code).toBe(0)

    // Two entries that name no managed timer: one file outside the systemd
    // folder, one whose scopeId is not a single path part.
    const pendingPath = join(home.root, "migration-pending.json")
    expect(existsSync(pendingPath)).toBe(true)
    const pending = JSON.parse(readFileSync(pendingPath, "utf-8"))
    pending.entries.push(
      { backend: "systemd", id: join(home.dir, "evil.service"), scopeId: home.scopeId, slug: "cycle", previous: "x" },
      { backend: "systemd", id: systemdUnitPath(home, "cycle"), scopeId: "..", slug: "cycle", previous: "x" }
    )
    writeFileSync(pendingPath, JSON.stringify(pending, null, 2))

    setBackends(home, (state) => {
      state.fail = []
    })
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    // Neither entry was acted on, both were warned about, the migration
    // finished.
    expect(existsSync(join(home.dir, "evil.service"))).toBe(false)
    expect(second.stderr).toContain("name no managed timer")
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 30_000)

  notRoot("an unreadable locks folder in the old state defers the migration", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const locks = join(home.oldScheduler, "scopes", home.scopeId, "locks")
    chmodSync(locks, 0o000)

    const first = await startPlugin(home)
    expect(first.code).toBe(0)
    // A locks folder that cannot be read may hold a live run: the migration
    // waits and nothing is copied.
    expect(existsSync(home.root)).toBe(false)
    expect(first.stderr + first.stdout).toContain("skipped")

    chmodSync(locks, 0o755)
    const second = await startPlugin(home)
    expect(second.code).toBe(0)
    expect(existsSync(join(home.root, "migrated.json"))).toBe(true)
  }, 20_000)

  test("a claim older than 60 s is taken over even if its pid is alive, a fresh one is not", async () => {
    const home = makeHome({ crontabAvailable: false })
    seedOldJob(home, "cycle")
    const [a] = deadPids(1)
    const holder = spawnSleep(30)
    try {
      writeLock(home, a)
      const claim = `${lockPath(home)}.takeover-${a}`
      writeFileSync(claim, `${holder.pid}\n`)

      // The claim names a live pid and is fresh: it is left alone.
      expect(await runContender(home)).toBe("lost")

      // The same claim, older than 60 s: its pid was reused, so it is taken
      // over one level down.
      const past = new Date(Date.now() - 120_000)
      utimesSync(claim, past, past)
      expect(await runContender(home)).toBe("won")
    } finally {
      await killSleep(holder)
    }
  }, 20_000)

  notRoot("an unreadable journal counts as unfinished", () => {
    const home = makeHome({ crontabAvailable: false })
    const paths = migrationPaths(home.dir, home.root)
    mkdirSync(home.root, { recursive: true })
    const pendingPath = join(home.root, "migration-pending.json")
    writeFileSync(pendingPath, JSON.stringify({ entries: [] }))
    chmodSync(pendingPath, 0o000)

    // A journal that exists but cannot be read may hold unfinished entries.
    expect(countUnfinishedTimers(paths, "linux", () => false)).toBe(1)

    chmodSync(pendingPath, 0o644)
    // Readable and empty, with no old timers: nothing is unfinished.
    expect(countUnfinishedTimers(paths, "linux", () => false)).toBe(0)
  }, 20_000)
})
