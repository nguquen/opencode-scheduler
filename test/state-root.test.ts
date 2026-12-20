// The state root ($XDG_STATE_HOME/opencode-scheduler, else
// ~/.local/state/opencode-scheduler): what resolveStateRoot picks, and the
// timers (systemd, cron, launchd) that name the new supervisor and the job
// under it, including a root with a space, an & and a %.
import { afterEach, describe, expect, test } from "bun:test"
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "fs"
import { dirname, join } from "path"
import { resolveStateRoot } from "../src/state-dir"
import { plistProgramArguments } from "./fixtures/backends"
import {
  backends,
  cleanupHomes,
  jobRecord,
  makeHome,
  newJobPath,
  newLogPath,
  plistPath,
  snapshot,
  startPlugin,
  systemdUnitPath,
  type Home,
} from "./fixtures/old-state"

afterEach(cleanupHomes)

// The PATH every installed timer sets (getEnhancedPath of src/index.ts).
const TIMER_PATH = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

const scheduleCall = (home: Home): [string, Record<string, unknown>] => [
  "schedule_job",
  { name: "nightly", schedule: "0 9 * * *", prompt: "Run the report.", scopeRoot: home.workdir },
]

describe("resolveStateRoot", () => {
  const home = "/tmp/opencode/state-root-test-home"
  const fallback = join(home, ".local", "state", "opencode-scheduler")

  test("unset, empty or relative XDG_STATE_HOME falls back to ~/.local/state", () => {
    for (const env of [{}, { XDG_STATE_HOME: "" }, { XDG_STATE_HOME: "state" }, { XDG_STATE_HOME: "./state" }]) {
      const result = resolveStateRoot(env, home)
      expect(result.root).toBe(fallback)
      expect(result.xdgStateHome).toBeUndefined()
      expect(result.warning).toBeUndefined()
    }
  })

  test("an absolute XDG_STATE_HOME names the root and is carried", () => {
    const result = resolveStateRoot({ XDG_STATE_HOME: "/var/lib/xdg state" }, home)
    expect(result.root).toBe(join("/var/lib/xdg state", "opencode-scheduler"))
    expect(result.xdgStateHome).toBe("/var/lib/xdg state")
    expect(result.warning).toBeUndefined()
  })

  test("a control character in XDG_STATE_HOME falls back with a warning", () => {
    // A newline would end a unit or crontab line early; a tab and DEL are no
    // better. None of them may reach an installed timer.
    for (const xdg of ["/tmp/a\nExecStartPre=/bin/false", "/tmp/a\tb", "/tmp/a\x7fb"]) {
      const result = resolveStateRoot({ XDG_STATE_HOME: xdg }, home)
      expect(result.root).toBe(fallback)
      expect(result.xdgStateHome).toBeUndefined()
      expect(result.warning).toBeDefined()
      expect(result.warning!.startsWith("[opencode-scheduler]")).toBe(true)
    }
  })

  test("an XDG_STATE_HOME that links into the config folder falls back with a warning", () => {
    // Containment is checked with the existing prefix resolved through the
    // symbolic links, so a link into the config folder cannot smuggle the
    // state root in under a path that does not look like it.
    mkdirSync("/tmp/opencode", { recursive: true })
    const dir = mkdtempSync("/tmp/opencode/state-root-link-")
    try {
      const config = join(dir, ".config", "opencode")
      mkdirSync(join(config, "state"), { recursive: true })
      // A link straight into a folder inside the config folder.
      symlinkSync(join(config, "state"), join(dir, "xdg"))
      const linked = resolveStateRoot({ XDG_STATE_HOME: join(dir, "xdg") }, dir)
      expect(linked.root).toBe(join(dir, ".local", "state", "opencode-scheduler"))
      expect(linked.xdgStateHome).toBeUndefined()
      expect(linked.warning).toBeDefined()
      expect(linked.warning!.startsWith("[opencode-scheduler]")).toBe(true)

      // A link to the config folder's parent, with a path through folders that
      // do not exist yet: the existing prefix still resolves into the config
      // folder.
      symlinkSync(config, join(dir, "cfg"))
      const through = resolveStateRoot({ XDG_STATE_HOME: join(dir, "cfg", "deeper", "not-yet-created") }, dir)
      expect(through.root).toBe(join(dir, ".local", "state", "opencode-scheduler"))
      expect(through.xdgStateHome).toBeUndefined()
      expect(through.warning).toBeDefined()
      expect(through.warning!.startsWith("[opencode-scheduler]")).toBe(true)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("XDG_STATE_HOME inside the config folder warns and falls back", () => {
    for (const xdg of [join(home, ".config", "opencode", "state"), join(home, ".config", "opencode")]) {
      const result = resolveStateRoot({ XDG_STATE_HOME: xdg }, home)
      expect(result.root).toBe(fallback)
      expect(result.xdgStateHome).toBeUndefined()
      expect(result.warning).toBeDefined()
      expect(result.warning!.startsWith("[opencode-scheduler]")).toBe(true)
    }
  })

  test("a default root that links into the config folder is unusable", () => {
    mkdirSync("/tmp/opencode", { recursive: true })
    const dir = mkdtempSync("/tmp/opencode/state-root-link-")
    try {
      const config = join(dir, ".config", "opencode")
      mkdirSync(join(config, "state"), { recursive: true })
      mkdirSync(join(dir, ".local"))
      symlinkSync(join(config, "state"), join(dir, ".local", "state"))
      for (const env of [{}, { XDG_STATE_HOME: join(config, "x") }]) {
        const result = resolveStateRoot(env, dir)
        expect(result.root).toBe(join(dir, ".local", "state", "opencode-scheduler"))
        expect(result.unusable).toBeDefined()
        expect(result.unusable!.startsWith("[opencode-scheduler]")).toBe(true)
      }
      // An XDG root outside the config folder is still used.
      expect(resolveStateRoot({ XDG_STATE_HOME: join(dir, "xdg") }, dir).unusable).toBeUndefined()
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("the parent of the config folder is not inside it", () => {
    const result = resolveStateRoot({ XDG_STATE_HOME: join(home, ".config") }, home)
    expect(result.root).toBe(join(home, ".config", "opencode-scheduler"))
    expect(result.xdgStateHome).toBe(join(home, ".config"))
    expect(result.warning).toBeUndefined()
  })
})

describe("an unusable state root", () => {
  test("every tool refuses and nothing is written under the config folder", async () => {
    const home = makeHome({ crontabAvailable: false })
    mkdirSync(join(home.config, "state"), { recursive: true })
    mkdirSync(join(home.dir, ".local"))
    symlinkSync(join(home.config, "state"), join(home.dir, ".local", "state"))
    const before = snapshot(home.config)
    const result = await startPlugin(home, { calls: [scheduleCall(home), ["list_jobs", { scopeRoot: home.workdir }], ["get_version", {}]] })
    expect(result.code).toBe(0)
    for (const output of result.outputs) expect(output).toContain("lies inside")
    expect(result.stderr).toContain("lies inside")
    expect(snapshot(home.config)).toEqual(before)
  }, 20_000)
})

describe("schedule_job names the default state root", () => {
  test("systemd: unit and timer name the root's supervisor and job", async () => {
    const home = makeHome()
    const result = await startPlugin(home, { calls: [scheduleCall(home)] })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const service = systemdUnitPath(home, "nightly")
    expect(existsSync(service)).toBe(true)
    expect(existsSync(service.replace(/\.service$/, ".timer"))).toBe(true)
    const unit = readFileSync(service, "utf-8")
    expect(unit).toContain(`ExecStart="/usr/bin/perl" "${join(home.root, "supervisor.pl")}" "${newJobPath(home, "nightly")}"`)
    expect(unit).toContain(`StandardOutput=append:${newLogPath(home, "nightly")}`)
    expect(unit).not.toContain("XDG_STATE_HOME")

    expect(existsSync(newJobPath(home, "nightly"))).toBe(true)
    expect(existsSync(join(home.root, "supervisor.pl"))).toBe(true)
    // The scheduler created the root: private, as the XDG spec says.
    expect(statSync(home.root).mode & 0o777).toBe(0o700)

    const calls = backends(home).calls
    expect(calls).toContainEqual(["systemctl", "--user", "daemon-reload"])
    expect(calls).toContainEqual(["systemctl", "--user", "enable", `opencode-job-${home.scopeId}-nightly.timer`])
    expect(calls).toContainEqual(["systemctl", "--user", "start", `opencode-job-${home.scopeId}-nightly.timer`])
  }, 20_000)

  test("cron fallback: the managed block names the root's supervisor and job", async () => {
    const home = makeHome({ systemdAvailable: false })
    const result = await startPlugin(home, { calls: [scheduleCall(home)] })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const crontab = backends(home).crontab ?? ""
    expect(crontab).toContain(`# BEGIN opencode-scheduler ${home.scopeId}:nightly`)
    expect(crontab).toContain(`# END opencode-scheduler ${home.scopeId}:nightly`)
    const line = crontab
      .split("\n")
      .find((entry) => entry.includes("supervisor.pl"))
      ?.trim()
    expect(line).toContain(`"${join(home.root, "supervisor.pl")}"`)
    expect(line).toContain(`"${newJobPath(home, "nightly")}"`)
    expect(crontab).not.toContain("XDG_STATE_HOME")

    expect(existsSync(newJobPath(home, "nightly"))).toBe(true)
    expect(existsSync(join(home.root, "supervisor.pl"))).toBe(true)
  }, 20_000)

  test("launchd: the plist names the root's supervisor and job", async () => {
    const home = makeHome()
    const result = await startPlugin(home, { platform: "darwin", calls: [scheduleCall(home)] })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const path = plistPath(home, "nightly")
    expect(existsSync(path)).toBe(true)
    expect(plistProgramArguments(readFileSync(path, "utf-8"))).toEqual([
      "/usr/bin/perl",
      join(home.root, "supervisor.pl"),
      newJobPath(home, "nightly"),
    ])
    expect(readFileSync(path, "utf-8")).not.toContain("XDG_STATE_HOME")
    expect(backends(home).calls).toContainEqual(["launchctl", "load", path])

    expect(existsSync(newJobPath(home, "nightly"))).toBe(true)
    expect(existsSync(join(home.root, "supervisor.pl"))).toBe(true)
  }, 20_000)
})

describe("timers escape a state root with a space, an & and a %", () => {
  // XDG_STATE_HOME with a space, an & and a %, so the root has all three.
  function escaping(home: Home) {
    const xdg = join(home.dir, "state dir & 100%")
    const root = join(xdg, "opencode-scheduler")
    return {
      xdg,
      root,
      supervisor: join(root, "supervisor.pl"),
      job: newJobPath(home, "nightly", root),
      log: newLogPath(home, "nightly", root),
    }
  }

  test("systemd: % as %% in ExecStart, Environment and StandardOutput", async () => {
    const home = makeHome()
    const { xdg, supervisor, job, log } = escaping(home)
    const result = await startPlugin(home, { calls: [scheduleCall(home)], env: { XDG_STATE_HOME: xdg } })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const unit = readFileSync(systemdUnitPath(home, "nightly"), "utf-8")
    const lines = unit.split("\n")
    const percent = (value: string) => value.replaceAll("%", "%%")

    const execStart = lines.find((line) => line.startsWith("ExecStart=")) ?? ""
    expect(execStart).toBe(`ExecStart="/usr/bin/perl" "${percent(supervisor)}" "${percent(job)}"`)

    const pathLine = lines.find((line) => line.startsWith("Environment=") && line.includes("PATH=")) ?? ""
    expect(pathLine).toBe(`Environment="PATH=${TIMER_PATH}"`)
    const xdgLine = lines.find((line) => line.startsWith("Environment=") && line.includes("XDG_STATE_HOME")) ?? ""
    expect(xdgLine).toBe(`Environment="XDG_STATE_HOME=${percent(xdg)}"`)
    // Beside the PATH line, so the timer's environment is complete.
    expect(lines.indexOf(xdgLine) - lines.indexOf(pathLine)).toBe(1)

    const standardOut = lines.find((line) => line.startsWith("StandardOutput=")) ?? ""
    expect(standardOut).toBe(`StandardOutput=append:${percent(log)}`)
    const standardError = lines.find((line) => line.startsWith("StandardError=")) ?? ""
    expect(standardError).toBe(`StandardError=append:${percent(log)}`)

    // No single unescaped % in any of those lines.
    for (const line of [execStart, pathLine, xdgLine, standardOut, standardError]) {
      expect(line.replaceAll("%%", "")).not.toContain("%")
    }

    expect(existsSync(job)).toBe(true)
    expect(existsSync(supervisor)).toBe(true)
  }, 20_000)

  test("cron: every % is escaped and XDG_STATE_HOME names the root", async () => {
    const home = makeHome({ systemdAvailable: false })
    const { xdg, supervisor, job, log } = escaping(home)
    const result = await startPlugin(home, { calls: [scheduleCall(home)], env: { XDG_STATE_HOME: xdg } })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const crontab = backends(home).crontab ?? ""
    const line = crontab
      .split("\n")
      .find((entry) => entry.includes("/usr/bin/perl"))
      ?.trim()
    expect(line).not.toBe("")

    // cron turns an unescaped % into a newline: every % in the line is escaped.
    for (let index = 0; index < line!.length; index += 1) {
      if (line![index] === "%") expect(line![index - 1]).toBe("\\")
    }

    expect(line).toContain(`XDG_STATE_HOME="${xdg.replaceAll("%", "\\%")}"`)
    expect(line!.indexOf("XDG_STATE_HOME=")).toBeLessThan(line!.indexOf("/usr/bin/perl"))

    // Undoing \% -> % and taking the double-quoted words gives the exact paths.
    const words = Array.from(line!.matchAll(/"((?:[^"\\]|\\.)*)"/g), (match) => match[1].replaceAll("\\%", "%"))
    expect(words).toEqual([TIMER_PATH, xdg, supervisor, job, log])

    expect(existsSync(job)).toBe(true)
    expect(existsSync(supervisor)).toBe(true)
  }, 20_000)

  test("launchd: & as &amp; everywhere, parsed back to the exact paths", async () => {
    const home = makeHome()
    const { xdg, supervisor, job, log } = escaping(home)
    const result = await startPlugin(home, { platform: "darwin", calls: [scheduleCall(home)], env: { XDG_STATE_HOME: xdg } })
    expect(result.code).toBe(0)
    expect(result.outputs[0]).toContain('Scheduled "nightly"')

    const path = plistPath(home, "nightly")
    expect(existsSync(path)).toBe(true)
    const content = readFileSync(path, "utf-8")
    const amp = (value: string) => value.replaceAll("&", "&amp;")

    // ProgramArguments parses back to the exact, unescaped paths.
    expect(plistProgramArguments(content)).toEqual(["/usr/bin/perl", supervisor, job])

    // & is written &amp; in the ProgramArguments, the log paths and the
    // EnvironmentVariables: nothing else carries a bare &.
    expect(content).toContain(`<string>${amp(supervisor)}</string>`)
    expect(content).toContain(`<string>${amp(job)}</string>`)
    const rawValue = (key: string) => content.match(new RegExp(`<key>${key}</key>\\s*<string>([\\s\\S]*?)</string>`))?.[1] ?? ""
    expect(rawValue("StandardOutPath")).toBe(amp(log))
    expect(rawValue("StandardErrorPath")).toBe(amp(log))
    expect(rawValue("XDG_STATE_HOME")).toBe(amp(xdg))
    expect(content.replaceAll("&amp;", "")).not.toContain("&")

    expect(existsSync(job)).toBe(true)
    expect(existsSync(supervisor)).toBe(true)
    expect(backends(home).calls).toContainEqual(["launchctl", "load", path])
  }, 20_000)
})

describe("the sidebar RPC list", () => {
  test("the sidebar starts its scopes once the migration lock is released", async () => {
    // No old state, so the only thing that can hold the gate is the migration
    // lock: a live pid in <root>.migrate.lock. The new-layout job is seeded
    // before the start, so there is something to list once the gate opens;
    // creating it creates the root, which is fine here.
    const home = makeHome({ crontabAvailable: false })
    const sleep = Bun.spawn(["sleep", "30"])
    try {
      const lock = `${home.root}.migrate.lock`
      mkdirSync(join(home.dir, ".local", "state"), { recursive: true })
      writeFileSync(lock, `${sleep.pid}\n`)
      const job = newJobPath(home, "cycle")
      mkdirSync(dirname(job), { recursive: true })
      writeFileSync(job, JSON.stringify(jobRecord(home, "cycle")))

      const result = await startPlugin(home, {
        calls: [["rpc:list", {}], ["rm", { path: lock }], ["rpc:list", {}]],
      })
      expect(result.code).toBe(0)

      // While the lock is held, the feed has no scopes and lists nothing.
      const blocked = JSON.parse(result.outputs[0]) as { scopeIds: string[] }
      expect(blocked.scopeIds).toEqual([])

      // The next call re-checks: the gate is open, so the location's scopes
      // start and come back with their jobs.
      const opened = JSON.parse(result.outputs[2]) as { scopeIds: string[]; jobs: { slug: string; name: string }[] }
      expect(opened.scopeIds).toContain(home.scopeId)
      expect(opened.jobs.map((listed) => listed.slug)).toContain("cycle")
      expect(opened.jobs.map((listed) => listed.name)).toContain("cycle")
    } finally {
      sleep.kill()
      await sleep.exited
    }
  }, 20_000)
})