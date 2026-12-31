---
name: relay-jobs
description: Use when submitting remote commands, configuring workers, retrieving job results, cleaning up artifacts and worker caches, or installing, upgrading, and restarting relay-jobs user services.
author: alexgorbatchev
metadata:
  created_on: 2026-10-22 22:15
  last_modified: 2026-12-31 10:48
  status: current
---

Run batch commands in persistent Linux or macOS worker workspaces through a coordinator. With `AGENT=1`, receipts and listings are JSON and errors start with `ERR:`; human mode prints labeled text and tables. Job stdout/stderr stay original bytes in both modes. Stored and subprocess paths are absolute; displayed home paths use `~`. Commands run without interactive stdin or a TTY.

## `relay-jobs` global flags and environment

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--config` | string | `~/.config/relay-jobs/relay-jobs.toml` | Strict TOML user configuration (`$XDG_CONFIG_HOME/relay-jobs/relay-jobs.toml` when set). Missing default config is fine except the coordinator needs workers; an explicitly named missing file fails. |
| `--socket` | string | empty: role socket | `[paths] socket`, else `coordinator.sock` in the effective state directory, or `worker.sock` for `worker serve` and `service install --role worker`. |
| `--help` | bool | false | Command help; `-h`. |
| `--version` | bool | false | Raw version and newline; `-v`. |

CLI flags override TOML. Relative `[paths]` values resolve beside the config file with leading `~` expansion; CLI paths resolve from the caller's directory. Coordinator and worker use separate state/cache directories (`relay-jobs` vs `relay-jobs-worker`) and sockets; keep different instances on different paths. Socket paths must fit the OS limit. Run the same protocol version on coordinator and workers.

Environment (empty XDG values count as unset; job commands never forward the client's environment, use `--env`; the one addition is `RELAY_JOBS_ORIGIN`, below): `AGENT` (`1`, `true`, `yes`, case-insensitive: agent mode), `COLUMNS` (human help width, else terminal or 80), `PWD` (working directory for relative paths), `HOME` (XDG fallbacks and `~`), `XDG_CONFIG_HOME` (config; `service install` writes units to its `systemd/user`), `XDG_STATE_HOME` (state and default socket), `XDG_CACHE_HOME` (serve/install cache), `XDG_DATA_HOME` (`relay-jobs/bin`: managed rsync prepended to PATH by serve commands, and the `service install` binary location), `PATH` (serve commands find `ssh`, rsync, native manager tools and `--requires` executables; jobs receive it; `service install` finds `systemctl` and captures it), `XDG_RUNTIME_DIR` and then `TMPDIR` (`coordinator serve` SSH connection sockets; `/tmp` when both unset).

`job exec` and `job run` label a job with the agent session that submits it. The job gets `RELAY_JOBS_ORIGIN` as `agent=<name>;session=<id>;thread=<id>`, with unknown parts left out, and without the variable when nothing is known. The parts come from `CLAUDECODE`, `CLAUDE_CODE_SESSION_ID`, `CODEX_SESSION_ID`, `CODEX_THREAD_ID`, `ANTIGRAVITY_CONVERSATION_ID`, `AI_AGENT` and `T3CODE_THREAD_ID`; a job that submits another passes its own label on. `--env RELAY_JOBS_ORIGIN=<label>` replaces it.

## `relay-jobs coordinator serve`

Serve until SIGINT/SIGTERM/SIGHUP, recovering durable jobs by their existing IDs. Requires `ssh`, rsync 3.0.0+ (macOS's bundled openrsync is too old; use Homebrew `rsync`) and the native manager for local fallback. Serve commands check rsync at startup; an interactive terminal offers a `[y/N]` package-manager install, while declining, closed stdin, services and `AGENT=1` exit 1.

```toml
[[workers]]
name = "build"
host = "build-worker"            # SSH alias with keys and trusted host key; omit for a local worker socket
socket = "/home/runner/.local/state/relay-jobs-worker/worker.sock"
labels = ["linux"]
max_cpu_percent = 80             # Optional (1–100): leave worker alone while 15-second CPU use is at or above this limit
```

Optional tables: `[paths]` (`state`, `cache`, `socket`), `[worker]` (positive `slots`, `docker_socket`), `[coordinator]` (`worker_timeout`, default `"1s"`; `priority_sources`, a list of directories, default empty), `[retention]` (`logs`, `partials`, `workspaces`, `interval`). Unknown keys and invalid values fail; services reread TOML on restart. Worker names are unique and `local` is reserved for fallback. Among matching workers with free slots, scheduling skips any worker whose 15-second CPU use is at or above its optional `max_cpu_percent` (keeping jobs queued until usage drops or another worker is free) and prefers lower 15-second CPU use in 10-point bands (only when every candidate reports it), then warm workspaces, fewer occupied slots, then name. Jobs whose source is a `priority_sources` directory or below one wait ahead of all others for the next free slot; running jobs are never stopped, and only the coordinator's TOML grants this. Authentication, host-key, protocol and missing-tool errors need configuration repair. For mixed operating systems, set `--platform` on platform-dependent jobs and exclude host-built dependencies.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--state` | string | `~/.local/state/relay-jobs` | Durable records; `[paths] state`. |
| `--cache` | string | `~/.cache/relay-jobs` | `[paths] cache`; unused by the coordinator (fallback runs in the original checkout). |
| `--worker-timeout` | duration | 1s | Positive availability-probe budget including connection-lock wait, SSH setup and health response; does not limit execution. |
| `--log-retention` | duration | 168h0m0s | Expire completed-job logs and artifacts; 0 disables. |
| `--partial-retention` | duration | 24h0m0s | Remove incomplete artifacts after the job ends. Set `[retention] partials` or use this flag. Zero disables early removal. Full output expiry still applies. |
| `--workspace-retention` | duration | 720h0m0s | Delete idle tracked worker workspaces; 0 disables. |
| `--cleanup-interval` | duration | 1h0m0s | Positive interval between cleanup passes; also runs at startup. |

Durations look like `24h` or `30m`, not `7d`. Worker logs and artifacts stay until the coordinator acknowledges collection; active jobs and held workspace locks protect data; receipts, `started` markers and lock files are kept forever to block replay of old IDs. Expired logs return HTTP 410. Workspace removal deletes preserved dependency directories, so bootstrap dependencies on the next job.

## `relay-jobs coordinator pause`

Persist a dispatch pause: new submissions still get durable IDs; in-flight dispatches and running commands finish. `--wait` (bool, default `false`) waits for restart readiness; interrupting it leaves dispatch paused.

## `relay-jobs coordinator status`

Report `paused`, `ready` and `in_flight` (JSON in agent mode). Restart services only after `ready: true`, keep their state directories, and check `worker list` before resuming.

## `relay-jobs coordinator resume`

Reopen dispatch; queued jobs start under their existing IDs. Pause and resume are idempotent and return the `status` fields.

## `relay-jobs worker serve`

Serve a private worker API. Linux needs `systemd-run`, `systemctl` and a running user manager; macOS needs `launchctl`, `plutil` and a user domain (commands and supervisors run as standard-priority launchd jobs). Both need rsync 3.0.0+ and the job's toolchain. Use distinct `--socket`, `--state` and `--cache` for several agents on one host. Agent restarts preserve execution; supervisor loss stops the command with a `lost` receipt.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--state` | string | `~/.local/state/relay-jobs-worker` | `[paths] state`. |
| `--cache` | string | `~/.cache/relay-jobs-worker` | Workspaces; `[paths] cache`. |
| `--slots` | int | 1 | Positive concurrent reservation limit; `[worker] slots`. |
| `--log-retention` | duration | 168h0m0s | As for `coordinator serve`. |
| `--partial-retention` | duration | 24h0m0s | As for `coordinator serve`. |
| `--workspace-retention` | duration | 720h0m0s | As for `coordinator serve`. |
| `--cleanup-interval` | duration | 1h0m0s | As for `coordinator serve`. |

## `relay-jobs worker list`

Probe every configured worker concurrently and print, in configuration order, Worker, Protocol, Slots (`occupied/total`), Warm (always `—`), Missing tools and Status: `ready`, `working`, `unreachable`, `incompatible` (protocol mismatch) or `unavailable` (no health/capacity or missing tools). Agent mode prints JSON (`[]` when empty) with per-entry `error`, `health.platform` and `health.managed_docker` when reported. Unavailable workers do not fail the command; coordinator/API failures exit nonzero. `--worker-timeout` (duration, default 1s) overrides TOML for this request only.

## `relay-jobs job exec -- <command...>`

Submit literal arguments after `--`. The client generates the ID first and prints `job: <id>` to stderr; keep it, since a lost reply is recovered by ID, never by resubmitting elsewhere. An unreachable coordinator socket means the job was not submitted. Strict mode fails when all eligible workers are unreachable, after waiting up to ten times `worker_timeout` for a matching worker that answered this job before (such as one that restarts); a nonzero command exit never triggers fallback.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--source` | string | . | Source directory, including dirty and untracked files. The home directory and any directory containing it are refused. |
| `--id` | string | empty | Reuse a 32-character lowercase hex ID with the identical request to reconcile. |
| `--unavailable` | string | fail | `fail`, or `local` fallback before execution submission. |
| `--detach` | bool | false | Print a receipt and return without following. |
| `--quiet` | bool | false | Omit the `job: <id>` line; pair with `--id`. |
| `--workers` | string | empty | Comma-separated eligible worker names; repeatable. |
| `--platform` | string | any | Require `linux` or `macos`; fallback needs the same OS. |
| `--exclude` | string | empty | Comma-separated rsync patterns excluded from sync and protected remotely; repeatable. |
| `--requires` | string | empty | Comma-separated executables required on the worker PATH; repeatable. |
| `--labels` | string | empty | Comma-separated required worker labels; repeatable. |
| `--env` | string | empty | Repeat `KEY=VALUE` for the command environment. |

Sync checksums files, updates modes and deletes removed files; `.git/` is always excluded, and dependency/cache exclusions are yours to list. Sources are not snapshotted, so keep them stable during sync. Each source directory has its own workspace. Following keeps stdout and stderr separate with no cross-stream ordering, and waits up to 60s for each coordinator reply. Exit status is the command's, 130 when canceled, 125 for infrastructure failure or lost execution, 1 for CLI/API errors. SIGINT/SIGTERM/SIGHUP request cancellation; detached jobs continue after the client exits. Drain running jobs before upgrading the CLI, coordinator and workers together.

## `relay-jobs job run <name>`

Run `[jobs.<name>]` from the project file in the source directory; `job exec` flags override its fields. Keep the job's command a separate local recipe to avoid recursion.

```toml
[jobs.test]
command = ["just", "test-local"]
workers = ["build"]
platform = "linux"
unavailable = "local"
exclude = ["node_modules/", ".venv/", "bin/", ".tmp/"]
requires = ["just"]
artifacts = ["coverage.out"]
```

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--project` | string | relay-jobs.toml | Named-job file relative to the source. |

Other fields: `env` (string map), `cwd` (relative directory inside the workspace), `labels`, `artifacts` (literal regular-file paths relative to the workspace, no symlinks, `.` or `..`; captured after exit, even on failure), `docker_image`. Local fallback runs in the original source directory with its own toolchain.

Managed Docker: `docker_image` needs a Linux worker with `[worker] docker_socket`, Docker 20.10+ and the image preloaded (no macOS or fallback). The command replaces the entrypoint, the workspace is `/workspace`, and the process runs as the worker's UID/GID (rootful) or 0 (rootless). Containers are removed on completion, cancellation or client/supervisor loss; when removal cannot be verified the job and slot stay reserved until that engine is reachable again. Older binaries reject managed-Docker receipts; upgrade every component before using it.

## `relay-jobs job list`

Durable receipts, newest first, without probing workers; same fields as `job status`. Empty output is `No jobs.` or `[]`. Older jobs stay readable by ID.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--limit` | int | 50 | Most receipts to list; positive. |
| `--all` | bool | false | List every stored receipt, ignoring `--limit`; slow with a long history. |

## `relay-jobs job status <id>`

Receipt with `id`, `state`, `worker`, `duration` (submission to terminal update or current query, ms precision), `exit_code` (`-1` in JSON, `pending` in human output until the job ends), optional `error`, and `logs_expired: true` after log expiry. Agent JSON adds integer milliseconds when measured. `queue_ms` ends at reservation, `sync_ms` covers the source sync attempt, and `execution_ms` covers supervised execution including setup inside the command. Local fallback skips sync. Missing means unmeasured, zero means rounded to zero. Use `duration` for the total including collection. Older binaries reject stored receipts with timings. A worker outage after submission leaves the job pending reconciliation; do not start another copy. `lost` means the execution unit vanished without a receipt; repair the worker and recheck before submitting a new ID. Unknown IDs report `job <id> not found`.

## `relay-jobs job result <id>`

Receipt plus artifacts: `path`, `state` (`pending`, `available`, `unavailable`, `expired`), `size`, `sha256`, `mode`, or `error`.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--wait` | bool | false | Wait for the command and artifact collection, then exit with the job's code; interrupting leaves the job running. |
| `--output` | string | empty | Download collected files into this directory. |

Downloads keep relative paths and permission bits, verify SHA-256, reuse identical files and refuse to overwrite different ones; failures exit 1, retry with the same ID.

## `relay-jobs job cleanup <id>`

Choose one target for a finished job. Preview first, then repeat with `--apply` to delete the current contents. Upgrade all components together before use. Older binaries reject receipts with separate artifact expiry.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--artifacts` | bool | false | Remove saved copies on the worker and coordinator. Finish downloads first. Results show `expired`. Logs, receipts, workspace files and existing downloads remain. |
| `--workspace-dir` | string | empty | Select one literal directory such as `target` or `build/cache` relative to the shared worker workspace. Deleting it can remove newer builds and force a rebuild. |
| `--apply` | bool | false | Recheck and delete the selected data. |

Human output labels the target and counts. JSON returns `id`, `worker`, `applied`, `artifacts`, optional `workspace_dir`, `files`, `directories` and logical `bytes` across copies. Missing files count as zero. Directory cleanup rejects local fallback, active workspaces, symlink paths, globs, `.git`, `.` and `..`. An unreachable worker or unacknowledged artifact collection leaves the coordinator copy intact. Retry with the same ID after the worker is ready.

## `relay-jobs job logs <id>`

Replay saved stdout/stderr from the start; `--follow` (bool, default false) continues until completion and returns the command status.

## `relay-jobs job cancel <id>`

Cancel queued work or stop the native execution and its descendants; returns after the supervisor exits and prints the receipt. An unreachable worker leaves cancellation unconfirmed; retry with the same ID.

## `relay-jobs service upgrade`

Run the new executable with `service upgrade` to replace the managed binary and restart the standard local services; `--detach` (bool, default `false`) returns after starting the updater, then read `upgrade.log` beside the managed binary. A protocol mismatch or a coordinator without dispatch pause blocks cutover. The updater keeps an existing pause, otherwise pauses, waits up to 60 seconds for syncs and starts, checks restarted services and resumes; a drain timeout keeps the old binary. After a failure, inspect the log and `coordinator status` before resuming.

## `relay-jobs service install`

Linux only (macOS fails before writing; adapt `examples/launchd-worker.plist`). Copies the binary to `$XDG_DATA_HOME/relay-jobs/bin/relay-jobs`, writes `$XDG_CONFIG_HOME/systemd/user/relay-jobs-<role>.service` capturing PATH and only explicit flags, then enables, starts and verifies it. After reinstalling the binary of an active service, `systemctl --user restart relay-jobs-<role>`. Surviving logout needs lingering, a separate host change. The data directory must not contain quotes, backslashes or control characters.

| Flag | Type | Default | Purpose |
| --- | --- | --- | --- |
| `--role` | string | empty | Required: `coordinator` or `worker`. |
| `--state` | string | empty: role directory | `[paths] state`, else the role's state directory. |
| `--cache` | string | empty: role directory | `[paths] cache`, else the role's cache directory. |
| `--worker-timeout` | duration | 1s | Coordinator role only. |
| `--slots` | int | 1 | Worker role only. |
| `--name` | string | empty | Unit name ending in `.service`. |
| `--binary` | string | empty | Binary to install instead of the running one. |
| `--log-retention` | duration | 168h0m0s | Persisted log and artifact lifetime. |
| `--partial-retention` | duration | 24h0m0s | Persist the explicit incomplete artifact lifetime. |
| `--workspace-retention` | duration | 720h0m0s | Persisted idle workspace lifetime. |
| `--cleanup-interval` | duration | 1h0m0s | Persisted cleanup interval. |

## `relay-jobs skill install <dir>`

`relay-jobs skill` prints the install command and skill URL offline; `skill install <dir>` installs it with Git into `<dir>/relay-jobs`, failing if that exists, and prints `installed: <path>`. `relay-jobs help [COMMAND]...` prints help for a command path.

## `relay-jobs completion <shell>`

Print a bash, elvish, fish, powershell or zsh script; regenerate scripts made by 1.0.x.

## Contributing fixes

When you verify a bug in this tool or a mismatch between this skill and the tool, fix it in
<https://github.com/alexgorbatchev/relay-jobs-cli> with a regression test that fails without the fix, and open a
pull request. Use a minimal sanitized reproduction; keep raw logs, transcripts, credentials, private
endpoints and caller data out of the pull request.
