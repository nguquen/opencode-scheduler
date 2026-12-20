// The host the scheduler drives: its platform and the commands of its
// scheduler backends (systemctl, launchctl, crontab, schtasks). Both can be
// replaced, so tests never reach the real backends of the machine they run on.
import { execFileSync } from "child_process"
import { platform } from "os"

export interface CommandOptions {
  input?: string
  env?: NodeJS.ProcessEnv
  timeout?: number
  // "latin1" maps every byte of stdout and input to one character and back,
  // for text that must keep bytes that are not UTF-8. Default "utf-8".
  encoding?: "utf-8" | "latin1"
}

export interface CommandRunner {
  // Returns stdout. Throws like execFileSync on a non-zero exit, with
  // `status` and `stderr` on the error.
  run(command: string, args: string[], options?: CommandOptions): string
  // Whether `command` is found on PATH (`command -v`).
  exists(command: string, options?: { env?: NodeJS.ProcessEnv }): boolean
}

export const defaultCommandRunner: CommandRunner = {
  run(command, args, options = {}) {
    const encoding = options.encoding ?? "utf-8"
    return execFileSync(command, args, {
      encoding,
      input: options.input === undefined ? undefined : Buffer.from(options.input, encoding),
      env: options.env,
      timeout: options.timeout,
      stdio: ["pipe", "pipe", "pipe"],
    })
  },
  exists(command, options = {}) {
    try {
      execFileSync("/bin/sh", ["-c", 'command -v "$1"', "sh", command], { stdio: "ignore", env: options.env })
      return true
    } catch {
      return false
    }
  },
}

let runner: CommandRunner = defaultCommandRunner
let platformOverride: NodeJS.Platform | undefined

export function commandRunner(): CommandRunner {
  return runner
}

export function setCommandRunner(next?: CommandRunner): void {
  runner = next ?? defaultCommandRunner
}

export function hostPlatform(): NodeJS.Platform {
  return platformOverride ?? platform()
}

export function setHostPlatform(next?: NodeJS.Platform): void {
  platformOverride = next
}
