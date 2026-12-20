# opencode-scheduler

Run AI agents on a schedule. Set up recurring tasks that execute autonomously—even when you're away.

```
Schedule a daily job at 9am to search Facebook Marketplace for posters under $100 and send the top 5 deals to my Telegram
```

This is an [OpenCode](https://opencode.ai) plugin that uses your OS's native scheduler (launchd on macOS, systemd on Linux, Task Scheduler on Windows), with cron fallback where native backends are unavailable.

As of `v1.2.0`, jobs are scoped by `workdir` (so different projects don't collide), and scheduled runs are supervised (no overlap + optional timeout).

## Install

Add to your `opencode.json`:

```json
{
  "plugin": ["opencode-scheduler"]
}
```

On OpenCode 2, the key is `plugins` (in `opencode.jsonc`). One package serves both:
OpenCode 1 (>= 1.18.29) loads its `server()` entry, OpenCode 2 its `setup()` entry.

### OpenCode 2 differences

OpenCode 2's `opencode run` dropped several flags, so on OpenCode 2:

- `slashCommand`, `port` and `share` are rejected when a job is created or updated.
  Put a slash command's instructions in `prompt` instead.
- `variant` is joined onto the model as `provider/model#variant` and needs `model`.
- `attachUrl` maps to `--server`. Without it, runs use the background service
  (`opencode serve --service`) when one is registered, or a private server.
- The job directory reaches `run` through the working directory and `PWD`, not `--dir`.
- Runs never wait for input: `run` cancels questions and rejects permission requests
  with feedback, and the model carries on. `OPENCODE_PERMISSION` is not read.
- `prompt` is sent as one line: newlines and runs of whitespace become single spaces.
- No word of `prompt` may start with `-` followed by more characters (`-c`, `--`,
  `--continue`, `-5`): `run` would read it as a flag, so `schedule_job`, `update_job`
  and `run_job` refuse it. Reword it ("minus 5", or put it after a letter). A lone `-`
  is fine. The prompt goes to `run` as separate words without a `--` separator,
  because `run` sends the words after `--` twice.

Jobs created on OpenCode 2 before 1.6.4 stored the `--` form. The plugin rewrites them
when it loads, so they need no update; a job whose prompt has a word like the above
keeps its old invocation and logs a warning until the prompt is reworded.

Jobs store the invocation built for the host that created them, so keep OpenCode 1 and
OpenCode 2 job storage (the state root, see [Storage](#storage)) and scheduler units apart if
both run on one machine.

### Sidebar (OpenCode 2)

On OpenCode 2 the session sidebar lists the jobs of the session's project: status
(`●` running, `✓` succeeded, `✗` failed, `!` interrupted, `○` never run), next run and
last run. It updates when a job file or run lock changes, including runs the OS
scheduler starts, and refreshes every 30 seconds. The section is hidden when the
project has no jobs. It is read-only; manage jobs through the tools.

Click the `▼ Scheduled jobs` header, or run **Scheduler: Toggle sidebar jobs** from the
command palette, to collapse the section. Collapsed, the header keeps the job count and
the number of running, failed and interrupted jobs. The choice is remembered across
restarts.

The TUI reads jobs from the server plugin over RPC, so it also works when attached to
a remote OpenCode service.

## Examples

**Daily deal hunting:**
```
Schedule a daily job at 9am to search for standing desks under $300
```

**Weekly reports:**
```
Schedule a job every Monday at 8am to summarize my GitHub notifications
```

**Recurring reminders:**
```
Schedule a job every 6 hours to check if my website is up and alert me on Slack if it's down
```

## Commands

| Command | Example |
|---------|---------|
| Schedule a job | `Schedule a daily job at 9am to...` |
| List jobs | `Show my scheduled jobs` |
| Get version | `Show scheduler version` |
| Install skill template | `Install the scheduled job best practices skill` |
| Get job | `Show details for standing-desk` |
| Update job | `Update standing-desk to run at 10am` |
| Run immediately | `Run the standing-desk job now` |
| View logs | `Show logs for standing-desk` |
| Delete | `Delete the standing-desk job` |
| Global cleanup (dry run) | `Run scheduler global cleanup` |

## How It Works

1. You describe what you want scheduled in natural language
2. The plugin writes a job file (scoped by `workdir`) and installs a timer in your OS scheduler
3. At the scheduled time, the OS scheduler calls a small supervisor script
4. The supervisor runs the job, appends logs, and updates job metadata

You can also trigger a job immediately via `run_job`—it runs fire-and-forget and appends to the same log file.

Jobs run from the working directory where you created them, picking up your `opencode.json` and MCP configurations.

### Reliability Guarantees (Scheduled Runs)

- **No overlap**: if the previous run is still active, the next scheduled tick is skipped.
- **Non-interactive by default**: scheduled runs force `OPENCODE_PERMISSION` to deny "question" prompts, so jobs don't hang waiting for approvals.
- **Optional timeout**: set `timeoutSeconds` to hard-stop long runs (SIGTERM, then SIGKILL).
- **Edits survive a run**: a run records its result into the job as it is when the run ends, so `update_job` changes made during a run are kept, and a job deleted during a run stays deleted.

### Deleting a Job

`delete_job` unschedules the job, stops a run that is in progress (it is recorded as failed with error `stopped`), and removes the job. Its run history and log are renamed to `<slug>.deleted-<timestamp>.jsonl` / `.log` in the same folders, so a new job with the same name starts with a clean history while the old files stay on disk (`cleanup_global` with `includeHistory` removes them). On systemd it also removes the timer's last-run stamp, so a recreated job does not fire an immediate catch-up run.

### Platform Support

| Platform | Scheduler backend | Notes |
|------|------|------|
| macOS | `launchd` | Full support (supervised scheduled runs) |
| Linux (systemd available) | `systemd --user` | Full support (supervised scheduled runs) |
| Linux / POSIX (no systemd) | `cron` (`crontab`) | Fallback backend (no missed-run catch-up) |
| Windows | `schtasks` (Task Scheduler) | Supported with cron subset mapping (see limits below) |

Windows Task Scheduler limits:

- Cron expressions that use unsupported combinations (for example, month + weekday constraints, or month-only without explicit day-of-month) return a clear error with guidance.
- Complex cron schedules may be expanded into multiple Windows tasks under `\\OpenCode\\opencode-job-...`.
- Windows scheduled runs currently do **not** use the supervisor pipeline used on macOS/Linux, so no-overlap and timeout enforcement are not guaranteed by the OS integration itself.

---

## Reference

### Cron Syntax

Jobs use standard 5-field cron expressions:

```
┌───────────── minute (0-59)
│ ┌───────────── hour (0-23)
│ │ ┌───────────── day of month (1-31)
│ │ │ ┌───────────── month (1-12)
│ │ │ │ ┌───────────── day of week (0-6, Sunday=0)
│ │ │ │ │
* * * * *
```

| Expression | Meaning |
|------------|---------|
| `0 9 * * *` | Daily at 9:00 AM |
| `0 */6 * * *` | Every 6 hours |
| `30 8 * * 1` | Mondays at 8:30 AM |
| `0 9,17 * * *` | At 9 AM and 5 PM daily |

### Tools

| Tool | Description |
|------|-------------|
| `schedule_job` | Create a new scheduled job |
| `list_jobs` | List all scheduled jobs |
| `get_version` | Show scheduler and opencode versions |
| `get_skill` | Get built-in skill templates (best practices) |
| `install_skill` | Install a built-in skill into your repo |
| `get_job` | Fetch job details and metadata |
| `update_job` | Update an existing job |
| `delete_job` | Remove a scheduled job (stops a run in progress, archives its history) |
| `cleanup_global` | Remove scheduler artifacts across all scopes (dry-run by default) |
| `run_job` | Execute a job immediately (fire-and-forget) |
| `job_logs` | View the latest logs from a job |

`schedule_job` and `update_job` accept an optional `timeoutSeconds` (integer seconds). Use `0` (or omit) to disable.

Tools accept an optional `format: "json"` argument to return structured output with `success`, `output`, `shouldContinue`, and `data`.

### Global Cleanup

Use `cleanup_global` to clean scheduler artifacts across all scopes. It always starts in dry-run mode unless you pass `confirm: true`.

- Dry run (safe default):

```json
{ "confirm": false }
```

- Execute global cleanup of job definitions + lock files + scheduler units:

```json
{ "confirm": true }
```

- Also delete logs and run history:

```json
{ "confirm": true, "includeHistory": true }
```

The tool reports exactly how many artifacts were removed, grouped by location (jobs, locks, logs, runs, launchd/systemd units).

### Storage

The scheduler writes all its state under one state root: `$XDG_STATE_HOME/opencode-scheduler`
when `XDG_STATE_HOME` is set to an absolute path, else `~/.local/state/opencode-scheduler`, on
every platform. A relative `XDG_STATE_HOME` is ignored, as the XDG spec says, and so is one that
puts the root inside `~/.config/opencode`, even through a symbolic link, or that holds a control
character such as a newline, which no unit file or crontab line can hold (each with a warning).
If `~/.local/state` itself leads into `~/.config/opencode`, the scheduler writes nothing and every
tool says so until `XDG_STATE_HOME` points elsewhere. The scheduler creates the root private
(mode 0700). Installed timers carry `XDG_STATE_HOME` when the root came from it, so the runs they
start use the same root.

| What | Where |
|------|-------|
| Job configs (scoped) | `<root>/scopes/<scopeId>/jobs/*.json` |
| Run records (scoped) | `<root>/scopes/<scopeId>/runs/*.jsonl` |
| Locks (scoped) | `<root>/scopes/<scopeId>/locks/*.json` |
| Logs (scoped) | `<root>/logs/<scopeId>/*.log` |
| Supervisor script | `<root>/supervisor.pl` |
| launchd plists (Mac) | `~/Library/LaunchAgents/com.opencode.job.<scopeId>.*.plist` |
| systemd units (Linux) | `~/.config/systemd/user/opencode-job-<scopeId>-*.{service,timer}` |
| Task Scheduler entries (Windows) | `\\OpenCode\\opencode-job-<scopeId>-*` |

The OpenCode config folder `~/.config/opencode` is only read, so it can be read-only: the
scheduler reads its config file `~/.config/opencode/opencode-scheduler.json` there, and legacy
jobs from `~/.config/opencode/jobs/*.json` when that folder exists.

Legacy note: versions before 1.2.0 stored jobs in `~/.config/opencode/jobs/*.json` and used
unscoped unit names. `delete_job` and `cleanup_global` remove their timers but leave the legacy
job files in place; `cleanup_global` lists them, for you to remove by hand.

### Moving the State (1.7.0)

Versions before 1.7.0 kept their state in the config folder (`~/.config/opencode/scheduler/`
and `~/.config/opencode/logs/scheduler/`). On its first start, 1.7.0 copies that state to the
state root once, and retargets the timers that still run the old supervisor:

- **Copy.** Job files, run records and logs are copied (not moved: the old folder may be
  read-only) with their modes and timestamps, plus write permission for you. Locks are not
  copied. The copy goes to a temporary folder beside the root, renamed to the root when it is
  complete. The old folder is never changed or deleted.
- **Timers.** systemd units, launchd plists and the scheduler's crontab blocks whose command
  names `~/.config/opencode/scheduler/supervisor.pl` are rewritten in place to the new
  supervisor and job path, keeping their state: a disabled systemd timer stays disabled, an
  unloaded launchd job stays unloaded, and the crontab outside those command lines is kept as
  it is. Windows tasks run `opencode run` directly, so on Windows there is no timer step. A
  timer whose job is not in the copied state is left as it is, with a warning.
- **Not while a run is live.** If a scheduled run is in progress under the old supervisor, the
  migration waits for the next start. A run that starts in the seconds between that check and
  the timer step can overlap one started by the new supervisor.
- **Until it finishes.** While the old state is not copied yet, the job tools return an error
  saying the state migration has not finished. Once it is copied but some timer is not yet
  retargeted (for example `systemctl --user daemon-reload` failed), `list_jobs`, `get_job`,
  `job_logs` and the sidebar work, `list_jobs` notes how many timers still use the old
  supervisor, and the tools that change jobs or start runs return a "not finished" error. While
  another OpenCode process is migrating, the tools return "state migration in progress, try
  again". Every step that did not finish is retried at the next start.
- **Done.** `<root>/migrated.json` is written when every timer is retargeted. It lists the
  timers left as they were (`strays`). Once it exists and those timers are dealt with, you can
  remove `~/.config/opencode/scheduler/` and `~/.config/opencode/logs/scheduler/` by hand.

### Working Directory

Jobs run from a specific directory to pick up MCP configs:

```
Schedule a daily job at 9am from /path/to/project to run my-task
```

By default, jobs use the directory where you created them.

### Scopes

Scopes are derived from the job's `workdir` (normalized absolute path). This isolates job storage, logs, and OS scheduler unit names per project.

- `list_jobs` defaults to the **current scope** (your current working directory).
- Use `allScopes: true` to list jobs across all scopes.
- Use `includeLegacy: true` to include pre-`v1.2.0` jobs, read from `~/.config/opencode/jobs`.

### Attach URL (optional)

If you have an OpenCode backend running via `opencode serve` or `opencode web`, you can set `attachUrl` on a job so runs use that backend:

```
Update the standing-desk job to use attachUrl http://localhost:4096
```

## Project Philosophy

- This plugin is intentionally a thin wrapper: it schedules `opencode run` via launchd/systemd/schtasks, with cron fallback when native backends are unavailable.
- Logs are the source of truth for scheduled runs: `<root>/logs/<scopeId>/*.log` (see [Storage](#storage)).
- Resiliency/reporting roadmap (not implemented): `PRD-resilient-execution.md`.

### Built-in Skill Templates

To install the built-in skill into your project (no copy/paste), open OpenCode in your repo and run:

```
Install the scheduled job best practices skill
```

This calls the plugin’s `install_skill` tool and writes `.opencode/skill/scheduled-job-best-practices/SKILL.md`.

(If you prefer, you can also say: `Get skill from opencode-scheduler and add it to my skills`.)

Then add `@scheduled-job-best-practices` at the top of scheduled job prompts.

(Manual option: use `get_skill` to fetch `scheduled-job-best-practices` and copy it into `.opencode/skill/scheduled-job-best-practices/SKILL.md`.)

## Troubleshooting

**Jobs not running?**

1. Check if installed:
   - Mac: `launchctl list | grep opencode`
   - Linux: `systemctl --user list-timers | grep opencode`
   - Windows: `schtasks /Query /TN "\\OpenCode\\opencode-job-*"`

2. Check logs: `Show logs for my-job`

3. Verify the working directory has the right `opencode.json` with MCP configs

**MCP tools not available?**

Make sure the job's working directory contains an `opencode.json` with your MCP server configurations.

## License

MIT
