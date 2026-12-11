---
name: relay-jobs
description: Use when submitting remote commands, configuring workers, retrieving job results and build artifacts, or installing, upgrading, and restarting relay-jobs user services.
author: alexgorbatchev
metadata:
  created_on: 2026-10-22 22:15
  last_modified: 2026-12-11 12:31
  status: current
---

Run batch commands in persistent Linux or macOS worker workspaces. Set `AGENT=1` for compact help, errors, and JSON receipts/listings. Human job receipts use labeled text; worker listings use tables. Human help follows terminal width or positive `COLUMNS`, with an 80-column fallback; agent help is untruncated. Output write failures and invalid commands exit nonzero. Displayed home paths use `~`; stored and subprocess paths stay absolute. Job stdout/stderr remain original bytes in both modes.

## `relay-jobs`

Invoke without arguments for help. Global flags apply to every command:

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--config` | string | `~/.config/relay-jobs/relay-jobs.toml` | User configuration; `$XDG_CONFIG_HOME/relay-jobs/relay-jobs.toml` when `XDG_CONFIG_HOME` is set. |
| `--socket` | string | empty: role socket | `[paths] socket` when set, else `coordinator.sock` in the effective state directory, or `worker.sock` for `worker serve` and `service install --role worker`. Without overrides: `~/.local/state/relay-jobs/coordinator.sock` or `~/.local/state/relay-jobs-worker/worker.sock`. |
| `--help` | bool | false | Print command help; `-h`. |
| `--version` | bool | false | Print raw version and newline; `-v`. |

Use the same protocol version on coordinator and workers. CLI flags override strict TOML user settings. Help names the TOML key that supplies each flag's default. Missing default configuration is optional except the coordinator needs workers; an explicitly selected missing config fails. Relative `[paths]` values resolve beside the config file and expand a leading `~`. CLI paths resolve from the caller's directory. The socket default follows effective state; worker serve and worker service install use separate `relay-jobs-worker` state/cache directories and `worker.sock`. Explicit paths override these defaults; keep different instances separate. Unix socket paths must fit the OS limit. Commands use current-user permissions without interactive stdin or TTY.

Environment variables. Empty XDG values count as unset. Job commands never forward the client's environment; pass `--env`.

| Variable | Read by | Effect |
| --- | --- | --- |
| `AGENT` | every command | `1`, `true`, or `yes`, ignoring case and surrounding space, selects agent mode: compact help with the skill alert, JSON receipts and listings, `ERR:` diagnostics, and untimed logs. |
| `COLUMNS` | every command | Positive integer width for human help; otherwise the terminal width, or 80 columns when redirected. |
| `PWD` | every command | Names the working directory for relative paths when it still refers to it. |
| `HOME` | every command | Base of the XDG fallbacks below and of a leading `~` in TOML paths; displayed paths fold it to `~`. macOS native execution jobs receive it. |
| `XDG_CONFIG_HOME` | every command, `service install` | Base of the `--config` default, `relay-jobs/relay-jobs.toml` (`~/.config` when unset); `service install` writes units to its `systemd/user`. |
| `XDG_STATE_HOME` | every command | Base of the state default (`~/.local/state` when unset): `relay-jobs` for the coordinator and clients, `relay-jobs-worker` for workers. The default socket lives there. |
| `XDG_CACHE_HOME` | serve commands, `service install` | Base of the `--cache` default (`~/.cache` when unset): `relay-jobs` or `relay-jobs-worker`. |
| `XDG_DATA_HOME` | serve commands, `service install` | Base of `relay-jobs/bin` (`~/.local/share` when unset): the managed rsync directory serve commands prepend to PATH, and the `service install` binary location. |
| `PATH` | serve commands, `service install` | Serve commands find `ssh`, rsync, native manager tools, and `--requires` executables on it after the managed directory; execution units receive it, and commands resolve against it unless the job sets `PATH`. `service install` finds `systemctl` on it and captures it in the unit. |
| `XDG_RUNTIME_DIR` | `coordinator serve` | Directory for SSH connection sockets; `TMPDIR` when unset. |
| `TMPDIR` | `coordinator serve` | SSH connection socket directory when `XDG_RUNTIME_DIR` is unset; `/tmp` when unset. |

## `relay-jobs coordinator`

Manage the primary machine's coordinator.

## `relay-jobs coordinator pause`

Persist a pause in the coordinator's state directory and stop dispatching queued jobs. New submissions still receive durable job IDs. Existing dispatches finish their worker probes, source syncs, and starts. Running commands keep executing, and their logs and results remain collectible. Use `--wait` (bool, default `false`) to wait for restart readiness. Interrupting the wait leaves dispatch paused.

## `relay-jobs coordinator status`

Check dispatch, the number of in-flight dispatches, and restart readiness. Agent mode returns `paused` and `ready` booleans and an `in_flight` count. Restart services only after `ready: true`, preserve their state directories, then verify worker health and protocol with `worker list`. Reconnect interrupted followers by job ID.

## `relay-jobs coordinator resume`

Persist open dispatch and let queued jobs start under their existing IDs. Run after verifying the restarted services. Pause and resume are idempotent. Both return the same fields as `coordinator status`.

## `relay-jobs coordinator serve`

Read the worker config and serve until SIGINT/SIGTERM/SIGHUP. SSH connection sockets go under `XDG_RUNTIME_DIR`, else `TMPDIR`, else `/tmp`. Recover durable jobs by their existing IDs. Requires `ssh`, rsync 3.0.0 or newer, and the OS's native manager for local fallback. macOS's bundled openrsync is too old; use Homebrew's `rsync`.

Before serving, `coordinator serve` and `worker serve` prepend `$XDG_DATA_HOME/relay-jobs/bin` (default `~/.local/share/relay-jobs/bin`) to PATH and check rsync. An interactive terminal offers a `[y/N]` installation through Homebrew, apt-get, pacman, or dnf; declining, closed stdin, services, and `AGENT=1` exit 1 with the detected version. `AGENT` values `1`, `true`, and `yes` select agent mode. Workers record the absolute path of the verified rsync in each reservation, and the SSH sync receiver runs that executable regardless of the SSH command PATH.

Worker configuration:

```toml
[[workers]]
name = "build"
host = "build-worker"
socket = "/home/runner/.local/state/relay-jobs-worker/worker.sock"
labels = ["linux"]
```

Optional user tables: `[paths]` accepts `state`, `cache`, `socket`; `[worker]` accepts positive `slots`; `[coordinator]` accepts a positive `worker_timeout` duration string (default `"1s"`); `[retention]` accepts duration strings `logs`, `workspaces`, `interval`. They supply defaults for the corresponding serve/install flags. Unknown keys and invalid values fail. Services reread TOML on restart; explicit installation flags remain overrides.

Use SSH aliases with preconfigured keys and trusted host keys. An omitted `host` connects to a local worker socket, useful for additional local agents. Worker names are unique; `local` identifies fallback and is reserved. Configure multiple entries to enable scheduling. Among matching workers with free slots, Relay Jobs prefers lower 15-second average host CPU use in 10-percentage-point bands, then warm workspaces, fewer occupied slots, and worker name. If any candidate lacks a recent CPU reading, ranking starts with workspace warmth. A full worker gives the first waiting job the next reservation attempt. Jobs can still start on other eligible workers. Availability probes run concurrently within `--worker-timeout`, covering connection-lock wait, SSH setup and health response. This does not limit command execution. Authentication, host-key, protocol, and missing-tool errors require configuration repair.

For mixed operating systems, specify `--platform linux` or `--platform macos` on platform-dependent jobs. This requires a CLI and coordinator that support the option and workers that report their OS. Workers without platform reporting can still run jobs with no platform requirement. Agent-mode worker listings include `health.platform` when reported. Exclude host-built dependencies and caches before synchronizing to another OS.

`--state` and `--cache` are local to `coordinator serve`, `worker serve`, and `service install`, not client commands. `coordinator serve` accepts:

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--state` | string | `~/.local/state/relay-jobs` | Durable records; `[paths] state` when set, else `$XDG_STATE_HOME/relay-jobs`. |
| `--cache` | string | `~/.cache/relay-jobs` | `[paths] cache` when set, else `$XDG_CACHE_HOME/relay-jobs`. The coordinator does not use it: local fallback runs in the original source checkout. |
| `--worker-timeout` | duration | 1s | Positive coordinator availability budget, including SSH setup and health response; `[coordinator] worker_timeout` when set. |

Configure automatic cleanup on `coordinator serve`, `worker serve`, or `service install`:

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--log-retention` | duration | 168h0m0s | Expire completed-job logs and artifacts after seven days; 0 disables expiry. |
| `--workspace-retention` | duration | 720h0m0s | Delete tracked worker workspaces after thirty idle days; 0 disables expiry. |
| `--cleanup-interval` | duration | 1h0m0s | Positive interval between cleanup passes; also run at service startup. |

Use durations such as `24h` or `30m`, not `7d`. Both retention periods must be nonnegative. Each remote worker owns its workspace policy; the coordinator never deletes fallback's original checkout. Worker logs and artifacts remain until the coordinator acknowledges durable collection. Active or unresolved jobs and held workspace locks protect data. Keep receipts, `started` markers, and lock files indefinitely: they prevent replay of an old ID. Expired log requests fail with HTTP 410; status and same-ID replay protection remain available. Workspace removal includes preserved dependency directories, so bootstrap dependencies on the next job. Untracked directories and workspace symlinks are not removed.

## `relay-jobs worker`

Manage worker agents.

## `relay-jobs worker serve`

Serve a private worker API. Supply distinct `--socket`, `--state`, and `--cache` when hosting multiple agents on one machine. Linux requires `systemd-run`, `systemctl` and a running user manager. macOS requires native `launchctl`, `plutil` and a user domain. Both require rsync 3.0.0 or newer, checked at startup as for `coordinator serve`, and the job's toolchain. Install workspace dependencies from lockfiles or through a bootstrap job.

On macOS, commands and execution supervisors have separate standard-priority native launchd jobs, not throttled background jobs. Agent restarts preserve execution; supervisor loss stops the command and reports a lost receipt.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--state` | string | `~/.local/state/relay-jobs-worker` | Durable records; `[paths] state` when set, else `$XDG_STATE_HOME/relay-jobs-worker`. |
| `--cache` | string | `~/.cache/relay-jobs-worker` | Workspaces; `[paths] cache` when set, else `$XDG_CACHE_HOME/relay-jobs-worker`. |
| `--slots` | int | 1 | Positive simultaneous reservation/execution limit; `[worker] slots` when set. |
| `--log-retention` | duration | 168h0m0s | Expire completed logs and artifacts after seven days; 0 disables expiry. |
| `--workspace-retention` | duration | 720h0m0s | Delete tracked workspaces after thirty idle days; 0 disables expiry. |
| `--cleanup-interval` | duration | 1h0m0s | Positive interval; also clean at startup. |

## `relay-jobs worker list`

Ask the coordinator for each configured worker's health, occupancy, protocol, and connection error. Print a table in configuration order with Worker, Protocol, Slots, Warm, Missing tools, and Status columns. Slots are occupied/total, such as `1/2`. Status is `ready` when idle, `working` when slots are occupied, `unreachable` when the health probe fails, `incompatible` for a protocol mismatch, or `unavailable` when health/capacity is absent or required tools are missing. Failed probes include their diagnostic in Status and show `—` for unknown health values. Warm is `—` because listing does not check a source workspace. Long worker names, missing-tool lists, and errors wrap within their cells. With `AGENT=1`, print JSON instead; inspect each entry's error. Empty human output is `No workers configured.`; empty agent output is `[]`. Probes run concurrently; unavailable workers are per-entry errors and do not fail the command. Coordinator/API failures exit nonzero. `--worker-timeout` overrides TOML for this request; the client allows two additional seconds to receive the response. Scheduling uses the running coordinator's settings. Checking health creates reusable SSH tunnels.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--worker-timeout` | duration | 1s | Positive coordinator availability budget, including SSH setup and health response. |

## `relay-jobs job`

Submit and inspect durable jobs.

## `relay-jobs job exec -- <command...>`

Submit literal executable arguments after `--`. Generate an ID before submission and print `job: <id>` to stderr. Keep this ID if any reply is lost. When the client cannot connect to the coordinator socket, it reports the coordinator unavailable and that the job was not submitted. Default strict mode fails when all eligible workers are unreachable. A command's nonzero exit code never triggers fallback. After a start request, recover that ID rather than replaying elsewhere.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--source` | string | . | Source directory, including dirty and untracked files. |
| `--id` | string | empty | Reconcile/reuse a generated 32-character lowercase hex ID with the same request. |
| `--unavailable` | string | fail | `fail` or explicit `local` fallback before execution submission; for `job run`, the job's `unavailable` field when set. |
| `--detach` | bool | false | Submit and print a receipt without following; JSON in agent mode. |
| `--quiet` | bool | false | Omit the job ID prefix from stderr; use `--id` when retaining an ID is necessary. |
| `--workers` | string | empty | Comma-separated eligible worker names; repeatable. |
| `--platform` | string | any | Require `linux` or `macos` in addition to names, labels, and tools. Local fallback requires the same OS. `job run` uses the job's `platform` field unless overridden. |
| `--exclude` | string | empty | Comma-separated rsync patterns excluded from source and protected from deletion remotely; repeatable. |
| `--requires` | string | empty | Comma-separated required worker executables on PATH; repeatable. |
| `--labels` | string | empty | Comma-separated required worker labels; repeatable. |
| `--env` | string | empty | Repeat KEY=VALUE to set command environment. |

Synchronization checksums files, updates modes, and deletes removed source files. `.git/` is always excluded. Specify dependency/cache exclusions explicitly; do not copy host-built dependencies to another platform. Source reads must remain stable during synchronization; this tool does not freeze files edited concurrently. Each source directory has a distinct workspace identity. Worker reservation spans sync and execution. The coordinator retries a dropped connection to the same worker for up to 25 seconds per source-sync reservation renewal.

Follow preserves separate binary stdout/stderr, with no cross-stream ordering guarantee. Exit status is the command's status, 130 for canceled jobs, 125 for infrastructure failure or lost execution, and 1 for CLI/API errors. SIGINT/SIGTERM/SIGHUP requests cancellation; an unconfirmed cancellation prints recovery instructions. Detached jobs continue when the client exits. Logs expire under the service's retention policy; receipts persist.

Native jobs publish a private running-workload annotation for SysWatch on the execution host. It carries the source directory's basename and the configured job name or, for `job exec`, the executable basename. Protocol 3 carries the configured name to workers. Drain running jobs before upgrading the CLI, coordinator, and workers together.

## `relay-jobs job run <name>`

Read the named job from `relay-jobs.toml` in the source directory. Accept the same flags as `job exec`; provided overrides replace corresponding job settings. Use separate local recipes to avoid recursive wrappers:

```toml
[jobs.test]
command = ["just", "test-local"]
workers = ["build"]
platform = "linux"
unavailable = "local"
exclude = ["node_modules/", ".venv/", "bin/", ".tmp/"]
requires = ["just"]
```

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--project` | string | relay-jobs.toml | Named-job file relative to source; only accepted by job run. |

Set `artifacts` to a list of regular files relative to the workspace root. The default is empty. Use literal paths without symlinks, `.` or `..` components. The worker captures each file after the command exits, including files from failed tests. Missing files appear as unavailable in the result.

Additional job fields: `env` is a string map; `cwd` is a relative directory inside the synchronized workspace; `labels` and `requires` constrain scheduling. Local fallback uses the original source directory and requires its own toolchain/dependencies. Sync failures and configuration errors fail explicitly.

### Managed Docker

Set `docker_image` on a named project job and submit it with `relay-jobs job run <name>`. API clients can set the same field in the job spec. An omitted image runs the command natively. Managed jobs require a Linux worker with `[worker] docker_socket` set to a local Unix socket path. Relative paths resolve beside the worker config. The worker account needs access to that socket and Docker CLI and Engine 20.10 or newer. Preload the requested image. `AGENT=1 relay-jobs worker list` includes `health.managed_docker: true` for enabled workers. Engine and image access are checked at launch.

The command replaces the image entrypoint and arguments. The workspace is writable at `/workspace`. `cwd` resolves within it, `env` sets explicit container environment variables, and `artifacts` are collected from the workspace. `requires` still filters by host executables. The process uses the worker's numeric UID and GID on a rootful engine and container UID and GID 0 on the worker's rootless engine. Choose an image that supports that identity. Managed jobs cannot use macOS workers or local fallback.

Relay Jobs removes its container on completion, cancellation, or loss of the client or supervisor. If cleanup cannot be verified on the original Docker engine, the job and slot remain reserved across worker restarts. Restore access to that engine and retain the worker state directory to resume cleanup. Maintenance also checks for stopped containers from late create replies. Direct daemon access by a workload is outside this contract.

Upgrade the CLI, coordinator and selected workers before submitting managed jobs. Existing native receipts remain readable. Older binaries reject managed Docker settings and receipts, including receipts for finished jobs. To roll back after adopting managed Docker, drain managed jobs with v1.3.0, then use compatible configuration and restore pre-feature state or start with separate state. Retain the v1.3.0 state for its receipts and results.

## `relay-jobs job list`

List the coordinator's durable receipts, newest submission first, with ID ascending for equal timestamps. This reads local coordinator records without probing workers. Empty output is `No jobs.` for humans or `[]` in agent mode. API and corrupt-record errors exit nonzero. Entries use the same fields as job status.

## `relay-jobs job status <id>`

Print the coordinator's durable receipt as labeled text, or JSON in agent mode, with `id`, `state`, `worker`, `duration`, `exit_code`, optional `error`, and `logs_expired: true` after cleanup. Duration includes queueing, synchronization, and execution from coordinator submission until the terminal receipt update, or until the query for active jobs. It is a duration string rounded to milliseconds. Job list returns an array of these objects. A worker outage after submission keeps the job pending reconciliation, with an explanatory error; it is not safe to start another copy. `lost` means the execution unit disappeared without a completion receipt. Repair the worker connection and recheck before manually deciding to submit a new ID. An ID the coordinator never recorded reports `job <id> not found`.

## `relay-jobs job result <id>`

Print the receipt and an artifact list, in labeled text or JSON. JSON entries have `path`, `state` (`pending`, `available`, `unavailable`, or `expired`), `size`, `sha256`, and `mode` when available, or an `error` when collection failed. An undeclared artifact list is empty. Use `job logs` to replay stdout/stderr.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--wait` | bool | false | Wait for the command and artifact collection to finish, then return the job's exit code. Interrupting this wait leaves the job running. |
| `--output` | string | empty | Download collected files into a local directory. Use `--wait` for a job that's still active. |

Downloads preserve relative paths and file permission bits, verify SHA-256 before publishing each file, reuse identical local files, and refuse to overwrite other files. Download available files even when other declarations are unavailable. Download failures exit 1. Retry with the same job ID. Logs and artifacts share the configured log retention period. Receipts and artifact metadata persist after expiry.

## `relay-jobs job logs <id>`

Replay saved stdout/stderr from the beginning.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--follow` | bool | false | Continue until completion and return command status. |

## `relay-jobs job cancel <id>`

Cancel queued work or stop the worker's native execution jobs and their descendants. Cancellation completes after the execution supervisor exits and releases the workspace. Print the resulting receipt. An unreachable worker makes cancellation unconfirmed; reconnect and retry with the same ID.

## `relay-jobs service`

Manage reproducible user-service installation.

## `relay-jobs service upgrade`

Run the new executable with `service upgrade` to replace the managed binary and
restart the standard local services. `--detach` (bool, default `false`) stages the
binary and returns after starting the updater. Read `upgrade.log` beside the
managed binary to verify its final result. Linux uses the same XDG paths as
`service install` and macOS uses the standard Relay Jobs LaunchAgent labels and
`~/.local/share/relay-jobs/bin/relay-jobs`.
The Linux user manager uses `XDG_RUNTIME_DIR` or `/run/user/<uid>`.

Roll out compatible releases independently on each host. A reported protocol
mismatch or a coordinator without dispatch pause blocks automatic cutover.
Dispatch retains an existing pause. When the updater pauses dispatch, it waits
up to 60 seconds for syncs and starts, then checks restarted services before
resuming. A drain timeout leaves the old binary in place and restores the
previous dispatch policy.
After a cutover failure, inspect the update log and coordinator status before
resuming. The global `--socket` override applies to the coordinator.

## `relay-jobs service install`

On Linux, copy the running binary into `$XDG_DATA_HOME/relay-jobs/bin/relay-jobs` (base defaults to `~/.local/share`), write `$XDG_CONFIG_HOME/systemd/user/relay-jobs-<role>.service`, reload the user manager, enable/start, and verify active status. Binary and unit replacements are atomic and synced durably. The unit captures PATH and explicit CLI overrides. Services reread TOML on restart. Restart an already active service with `systemctl --user restart relay-jobs-<role>` after reinstalling the binary. Inspect `loginctl show-user "$USER" -p Linger` if services must survive logout; enabling lingering is a separate host configuration action. This command rejects macOS before changing files; use the repository's `examples/launchd-worker.plist` as a LaunchAgent template with the correct absolute executable and tool PATH. That example starts at GUI login, not system boot.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--state` | string | empty: role directory | `[paths] state` when set, else `~/.local/state/relay-jobs` (`$XDG_STATE_HOME/relay-jobs`), or `~/.local/state/relay-jobs-worker` for `--role worker`. Persisted only when explicit. |
| `--cache` | string | empty: role directory | `[paths] cache` when set, else `~/.cache/relay-jobs` (`$XDG_CACHE_HOME/relay-jobs`), or `~/.cache/relay-jobs-worker` for `--role worker`. Persisted only when explicit. |
| `--worker-timeout` | duration | 1s | Coordinator role only; positive availability budget, including SSH setup and health response. |
| `--role` | string | empty | Required: coordinator or worker. |
| `--slots` | int | 1 | Positive worker concurrency limit; worker role only. |
| `--name` | string | empty | Custom service unit name ending in `.service`; defaults to `relay-jobs-<role>.service`. |
| `--binary` | string | empty | Binary to install; defaults to the running executable. |
| `--log-retention` | duration | 168h0m0s | Persist log and artifact lifetime in the installed service; 0 disables expiry. |
| `--workspace-retention` | duration | 720h0m0s | Persist worker idle lifetime; 0 disables expiry. |
| `--cleanup-interval` | duration | 1h0m0s | Persist a positive cleanup interval. |

Choose an XDG data directory without quotes, backslashes, or control characters; systemd rejects those characters in an executable path. Spaces, percent signs, and literal dollar signs are supported. Service arguments and PATH values use systemd quoting with environment substitution disabled for the command line.

## `relay-jobs skill`

Print the Skills CLI installation command and canonical skill URL to stdout, byte-identical in both modes, without network access or reading configuration. Unknown arguments and output-write failures exit 1. Read the URL using authenticated repository access when required. Output:

```
Install the relay-jobs skill using the Skills CLI:

  npx skills add alexgorbatchev/relay-jobs-cli --skill relay-jobs

Skill:

  https://github.com/alexgorbatchev/relay-jobs-cli/tree/main/skills/relay-jobs
```

## `relay-jobs skill install <dir>`

Download the skill with Git into `<dir>/relay-jobs` and print `installed: <path>`. Parent directories are created; an existing `relay-jobs` entry fails.

## Help

Every agent-mode help screen opens with ``ALERT: Agents must read `AGENT=1 relay-jobs skill` before using this tool.`` Human help omits `skill` and `completion` from its command tree; both still run.

## `relay-jobs help [command]`

Print help for a command path. All public commands accept `--help`/`-h`.

## `relay-jobs completion <shell>`

Print a completion script for `bash`, `elvish`, `fish`, `powershell`, or `zsh`. Without a supported shell, print help. Scripts generated by 1.0.x call a command this version does not have; generate them again.

## Contributing fixes

When `relay-jobs` hits a verified bug or diverges from this skill, automatically file a PR (or an issue if unfixable) on `https://github.com/alexgorbatchev/relay-jobs-cli` after checking for duplicates, redacting caller data and secrets, then continue the user's task.
