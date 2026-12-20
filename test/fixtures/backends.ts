// A fake systemctl, launchctl, crontab and schtasks for the plugin's command
// runner (src/host.ts), so tests never reach the backends of the machine they
// run on. Its state lives in a JSON file, written after every call, so it
// survives a fixture process that exits mid-migration (a simulated crash).
import { existsSync, readFileSync, writeFileSync } from "fs"
import type { CommandRunner } from "../../src/host"

export interface BackendState {
  // Every call, as [command, ...args]; crontab writes as ["crontab", "-", <input>].
  calls: string[][]
  // The user's crontab; null means "no crontab for user".
  crontab: string | null
  // launchd labels loaded, with the ProgramArguments of the plist loaded.
  loaded: Record<string, string[]>
  systemdAvailable: boolean
  crontabAvailable: boolean
  // A call whose joined command line is `match`, or starts with `match` and a
  // space, fails, `times` times (default: always). "crontab -" matches the
  // write, not "crontab -l".
  fail: { match: string; times?: number }[]
  // The process exits (status 99) at the first call matching `match` (as
  // above): before it takes effect, or after it with `after: true`.
  exitOn?: { match: string; after?: boolean }
}

export function initialBackendState(overrides: Partial<BackendState> = {}): BackendState {
  return {
    calls: [],
    crontab: null,
    loaded: {},
    systemdAvailable: true,
    crontabAvailable: true,
    fail: [],
    ...overrides,
  }
}

export function readBackendState(path: string): BackendState {
  return existsSync(path) ? (JSON.parse(readFileSync(path, "utf-8")) as BackendState) : initialBackendState()
}

export function writeBackendState(path: string, state: BackendState): void {
  writeFileSync(path, JSON.stringify(state, null, 2))
}

function unescapeXml(value: string): string {
  return value.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&")
}

export function plistLabel(content: string): string {
  const match = content.match(/<key>Label<\/key>\s*<string>([\s\S]*?)<\/string>/)
  if (!match) throw new Error("plist without Label")
  return unescapeXml(match[1])
}

export function plistProgramArguments(content: string): string[] {
  const block = content.match(/<key>ProgramArguments<\/key>\s*<array>([\s\S]*?)<\/array>/)
  if (!block) return []
  return Array.from(block[1].matchAll(/<string>([\s\S]*?)<\/string>/g), (m) => unescapeXml(m[1]))
}

function launchctlList(label: string, args: string[]): string {
  const quoted = args.map((arg) => `\t\t"${arg.replace(/(["\\])/g, "\\$1")}";`).join("\n")
  return `{\n\t"Label" = "${label}";\n\t"LastExitStatus" = 0;\n\t"ProgramArguments" = (\n${quoted}\n\t);\n};\n`
}

function matches(line: string, match: string): boolean {
  return line === match || line.startsWith(`${match} `)
}

function failure(message: string, status = 1): Error {
  return Object.assign(new Error(message), { status, stderr: message })
}

export function backendRunner(statePath: string): CommandRunner {
  const apply = (state: BackendState, command: string, args: string[], input?: string): string => {
    if (command === "systemctl") {
      if (!state.systemdAvailable) throw failure("Failed to connect to bus")
      return ""
    }
    if (command === "launchctl") {
      const [action, target] = args
      if (action === "list") {
        const loaded = state.loaded[target]
        if (!loaded) throw failure(`Could not find service "${target}" in domain for port`, 113)
        return launchctlList(target, loaded)
      }
      const content = readFileSync(target, "utf-8")
      const label = plistLabel(content)
      if (action === "load") {
        if (state.loaded[label]) throw failure(`${target}: service already loaded`)
        state.loaded[label] = plistProgramArguments(content)
      } else if (action === "unload") {
        if (!state.loaded[label]) throw failure("Could not find specified service")
        delete state.loaded[label]
      }
      return ""
    }
    if (command === "crontab") {
      if (args[0] === "-l") {
        if (state.crontab === null) throw failure("no crontab for user")
        return state.crontab
      }
      if (args[0] === "-") {
        state.crontab = input ?? ""
        return ""
      }
    }
    if (command === "schtasks") return ""
    throw failure(`${command}: not stubbed`, 127)
  }

  return {
    run(command, args, options = {}) {
      const state = readBackendState(statePath)
      const line = [command, ...args].join(" ")
      state.calls.push(command === "crontab" && args[0] === "-" ? [command, ...args, options.input ?? ""] : [command, ...args])
      const exit = state.exitOn && matches(line, state.exitOn.match) ? state.exitOn : undefined
      if (exit && !exit.after) {
        delete state.exitOn
        writeBackendState(statePath, state)
        process.exit(99)
      }
      const rule = state.fail.find((f) => matches(line, f.match) && (f.times === undefined || f.times > 0))
      if (rule) {
        if (rule.times !== undefined) rule.times -= 1
        writeBackendState(statePath, state)
        throw failure(`${line}: failed (stub)`)
      }
      try {
        return apply(state, command, args, options.input)
      } finally {
        if (exit) delete state.exitOn
        writeBackendState(statePath, state)
        if (exit) process.exit(99)
      }
    },
    exists(command) {
      const state = readBackendState(statePath)
      if (command === "systemctl") return state.systemdAvailable
      if (command === "crontab") return state.crontabAvailable
      return false
    },
  }
}
