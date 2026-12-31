`relay-jobs` runs tests, builds, and other batch commands on persistent Linux and macOS workers. It keeps dependencies and build caches warm, transfers changed source files, and gives callers durable job IDs, original output, and the command's exit status.

# What It Does

- **Retrieve build outputs:** Declare output files and download verified copies by job ID.
- **Reuse remote workspaces:** Synchronize dirty and untracked source, deletions, and file modes while preserving configured dependency directories.
- **Schedule across workers:** Match by operating system, worker name, labels, and required tools. Prefer lower CPU use among workers with free slots.
- **Recover execution:** Reconnect after a lost reply or daemon restart using the same worker and job ID.
- **Inspect jobs:** Compare queue, source sync and execution times with total duration, state, worker and exit status.
- **Configure with TOML:** Define workers and service settings in user configuration, and reusable commands in project configuration.
- **Clean up selectively** — Preview and remove saved artifacts or a build directory. Maintenance also clears abandoned transfers and expires old output and idle workspaces.

# How It Works

- Install the binary on the submitting machine and every worker.
- Start a worker agent on each execution machine, and a coordinator on the submitting machine.
- Add worker SSH aliases, absolute socket paths, and optional labels to the coordinator's TOML file.
- Run `relay-jobs job exec -- <command...>` or define named jobs in `relay-jobs.toml` and run `relay-jobs job run <name>`.
- Follow output to completion, or submit with `--detach` and reconnect later.

```mermaid
flowchart TB
  subgraph execution[Each job]
    direction LR
    CLI[Your command] --> C[Coordinator: save ID<br/>and choose worker]
    C --> S[Sync changed source<br/>Reuse dependencies]
    S --> W[Worker runs command<br/>systemd or launchd]
    W --> O[Stream logs and collect declared files<br/>Record exit status]
    O --> ACK[Acknowledge<br/>durable collection]
  end
  subgraph retention[Independent maintenance: startup and hourly]
    TIMER --> PARTS{Finished 24 hours ago?<br/>Locks free?<br/>Worker copy acknowledged?}
    PARTS -->|Yes| TRIM[Remove incomplete artifacts]
    TIMER[Cleanup timer] --> LOGS{Finished + 7 days old?<br/>Locks free?<br/>Worker copy acknowledged?}
    LOGS -->|Yes| EXPIRE[Expire logs and artifacts]
    LOGS -->|No| KEEP[Keep and retry later]
    TIMER --> CACHE{Workspace idle 30 days?<br/>All jobs terminal?<br/>No execution or sync lock?}
    CACHE -->|Yes| REMOVE[Rename, then delete cached workspace]
    CACHE -->|No| KEEP
  end
```

# How it Really Works

- The CLI is short-lived. Coordinator and worker agents remain running. The coordinator reaches private worker Unix sockets through reusable [OpenSSH](https://www.openssh.com/) connections; workers expose no TCP listener.
- A source is uploaded whole, so `job exec` and `job run` refuse the home directory and any directory containing it, including through a symlink.
- Each canonical source directory gets its own workspace. [Rsync](https://www.samba.org/ftp/rsync/rsync.1) checksums both copies and transfers changed data. Checksumming still reads unchanged files. `.git/` is excluded automatically; specify dependency/cache exclusions explicitly.
- Linux uses native systemd user execution units; macOS workers and local fallback on a macOS coordinator use standard-priority launchd jobs, so a busy Mac does not delay or throttle commands as background work. Agent or coordinator restarts preserve independent execution. During source synchronization, the coordinator retries a dropped connection to the same worker for up to 25 seconds per reservation renewal. An ambiguous start reply is reconciled on its assigned worker, without replaying elsewhere.
- Among eligible workers with free slots, the coordinator skips any worker whose 15-second average host CPU usage is at or above its optional `max_cpu_percent` limit (keeping matching jobs queued until load drops or another worker is free) and prefers the lowest 15-second average host CPU usage in 10-percentage-point bands, then warm workspaces, fewer occupied slots, and worker name. Workers refresh the average about once a second and use the history available at startup. If any candidate lacks a recent CPU reading, the coordinator starts with workspace warmth. When a full worker frees a slot, the first eligible job waiting for that worker gets the first chance to reserve it. Jobs from a directory in `[coordinator] priority_sources` wait ahead of the others. Jobs that match another available worker can still start there. With all eligible workers offline, the default is an explicit failure. A queued job that already reached a matching worker first waits for it to answer again, up to ten times `worker_timeout`, so restarting a worker does not fail the jobs waiting for it. `--unavailable local` opts into running the original checkout before remote submission. Configuration errors, source-sync failures, and command failures never trigger fallback.
- Command stdout/stderr stay separate original byte streams, with no cross-stream ordering guarantee. The generated job ID and CLI diagnostics go to stderr. `--quiet` omits the ID prefix. Human job receipts use labeled text and worker listings use tables; `AGENT=1` selects compact JSON receipts/listings and compact help and diagnostics. Command bytes remain unchanged. Displayed home paths use `~`; stored and subprocess paths stay absolute.
- Exit status matches the command. Cancellation returns 130; infrastructure failure or lost execution returns 125; CLI/API errors return 1. A missing execution unit without a completion receipt is reported as lost and is not replayed.
- Receipts, mirrored logs and artifact copies live under `$XDG_STATE_HOME/relay-jobs`; workspaces live under `$XDG_CACHE_HOME/relay-jobs`. Without overrides, worker agents use separate `relay-jobs-worker` directories. Bases default to `~/.local/state` and `~/.cache`.
- Maintenance runs at startup and hourly. By default, incomplete artifacts expire 24 hours after a job ends, completed output after seven days and tracked idle workspaces after thirty days. Workers wait for the coordinator to acknowledge durable collection before deleting output. Receipts, execution markers and lock files stay indefinitely. Requests for expired output return HTTP 410.
- Jobs execute with the worker account's permissions and explicitly configured job environment. They are trusted workloads, without a sandbox, TTY, or interactive stdin. Keep source files stable during sync; reads are not a filesystem snapshot.

# Installation

Download the versioned archive for your operating system and CPU from the [latest release](https://github.com/alexgorbatchev/relay-jobs-cli/releases/latest). For an Apple silicon Mac:

```sh
curl -fLO https://github.com/alexgorbatchev/relay-jobs-cli/releases/download/v1.1.0/relay-jobs_1.1.0_darwin_arm64.tar.gz
tar -xzf relay-jobs_1.1.0_darwin_arm64.tar.gz
mkdir -p "$HOME/.local/bin"
install -m 755 relay-jobs "$HOME/.local/bin/relay-jobs"
```

Add `~/.local/bin` to PATH. Releases include Linux and macOS archives for amd64 and arm64, example configurations, and `checksums.txt`.

# Setup

- Configure SSH aliases, existing authentication, and trusted host keys for remote workers. An omitted worker `host` selects a local Unix socket.
- Install [rsync](https://rsync.samba.org) 3.0.0 or newer on coordinators and workers. macOS bundles openrsync, which lacks the protected-argument and delayed-deletion options source synchronization uses; install Homebrew's `rsync` there. Install each job's runtime and dependencies on its workers; the CLI binary itself has no runtime dependencies. Linux release binaries are statically linked.
- `coordinator serve` and `worker serve` check rsync before serving and prepend `$XDG_DATA_HOME/relay-jobs/bin` (default `~/.local/share/relay-jobs/bin`) to their PATH. From an interactive terminal they offer to install a missing or outdated rsync with Homebrew, apt-get, pacman, or dnf; services and `AGENT=1` exit with the detected version instead. The worker records the absolute path of the rsync it verified, and SSH source synchronization runs that executable on the worker regardless of the SSH command PATH.
- Linux execution requires a running [systemd user manager](https://www.freedesktop.org/software/systemd/man/latest/systemd-run.html). Run `relay-jobs service install --role worker` on workers and `relay-jobs service install --role coordinator` on the submitting machine. The installer starts the service; restart an already active service after reinstalling its binary. Configure lingering separately when services must survive logout.
- macOS execution requires the native [launchd](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/CreatingLaunchdJobs.html) user domain and `plutil`. Run `relay-jobs worker serve`, or adapt [the LaunchAgent example](examples/launchd-worker.plist) with the absolute binary path and required tool PATH, save it as `~/Library/LaunchAgents/com.relay-jobs.worker.plist`, and load it with `launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.relay-jobs.worker.plist"`. This example starts at GUI login; it does not provision a system boot daemon. `service install` is Linux-only.
- Different daemon instances need distinct state, cache, and socket paths. For mixed operating systems, select a worker or OS label and exclude host-built dependencies before synchronization.

# Quick Start

On a worker, write `~/.config/relay-jobs/relay-jobs.toml`:

```toml
[worker]
slots = 2

[retention]
logs = "168h"
partials = "24h"
workspaces = "720h"
interval = "1h"
```

Start it with `relay-jobs worker serve`, or install the Linux worker service described above. Its default socket is `~/.local/state/relay-jobs-worker/worker.sock`.

On the submitting machine, write `~/.config/relay-jobs/relay-jobs.toml`, replacing the SSH alias and worker account's absolute socket path:

```toml
[[workers]]
name = "linux"
host = "build-worker"
socket = "/home/runner/.local/state/relay-jobs-worker/worker.sock"
labels = ["linux", "amd64"]
```

Start the coordinator in one terminal with `relay-jobs coordinator serve`, or install its Linux service. Then:

```sh
relay-jobs worker list
relay-jobs job exec --platform linux -- printf 'remote hello\n'
relay-jobs job list
```

Sample Output:

```text
job: 2124b1dc1116b9c466c94dee8c67560f
remote hello
```

Define a project `relay-jobs.toml`:

```toml
[jobs.test]
command = ["just", "test-local"]
platform = "linux"
requires = ["just"]
exclude = ["node_modules/", ".venv/", "bin/", ".tmp/"]
unavailable = "fail"

[jobs.test.env]
TEST_MODE = "integration"
```

Run `relay-jobs job run test`. The example uses a project's existing `just test-local` recipe; any executable and literal argument array is supported. Keep local commands separate from a remote wrapper to avoid recursion. Bootstrap excluded dependency directories from lockfiles with an ordinary remote job before testing.

To keep an executable, declare its workspace-relative path in the project's `relay-jobs.toml`. For a Rust project with a binary named `my-cli`:

```toml
[jobs.build]
command = ["cargo", "build", "--release"]
requires = ["cargo"]
exclude = ["target/"]
artifacts = ["target/release/my-cli"]
```

```sh
relay-jobs job run build --detach
relay-jobs job list
relay-jobs job result JOB_ID --wait --output ./release
```

Replace `JOB_ID` with the ID printed on submission. The executable lands at
`./release/target/release/my-cli` with its original permission bits. Results
remain downloadable by job ID until expiry, independent of workspace reuse.

`relay-jobs job result JOB_ID --wait` also works for a test job, returning its
exit code and an empty artifact list when it only writes to stdout/stderr.
Use `relay-jobs job logs JOB_ID` to read those streams after the job finishes.

To build an Apple Silicon executable on a macOS worker with the Rust target
installed, define a job like this:

```toml
[jobs.macos-release]
platform = "macos"
command = ["cargo", "build", "--release", "--target", "aarch64-apple-darwin"]
requires = ["cargo"]
exclude = ["target/"]
artifacts = ["target/aarch64-apple-darwin/release/my-cli"]
```

Run `relay-jobs job run macos-release --detach` and use the same result command
to download the binary. A release job can instead declare the signed package
its release script produces.

## Clean up a finished job

Use the job ID to preview either operation. Add `--apply` to the command you
want to run.

```sh
relay-jobs job cleanup JOB_ID --artifacts
relay-jobs job cleanup JOB_ID --workspace-dir target
```

`--artifacts` removes saved copies from the assigned worker and coordinator.
Download anything you need first. The result still lists the files as
`expired`. Logs, receipts, workspace files and existing downloads stay intact.
If the worker is unreachable, the coordinator keeps its copy. Retry with the
same job ID when the worker is available.

`--workspace-dir target` removes the current `target` tree in the worker's
shared workspace, including files from later builds. The next job may need
to rebuild. Choose a literal relative directory such as `build/cache`.
Cleanup refuses active or locked workspaces, paths through symlinks and
local fallback checkouts. Saved artifacts remain downloadable.

The preview counts files and logical bytes, including both copies of saved
artifacts. Applying cleanup checks the current contents again. A repeat
with nothing left reports zero.

Set `[retention] partials` on each service to change how long to keep
interrupted artifact copies after a job finishes. `"0"` disables this early
cleanup. Normal output expiry still removes the entire artifact store for
that job. Unfinished transfers can resume after a restart.

## Coordinator maintenance

```sh
relay-jobs coordinator pause --wait
# Restart services or replace their binaries using the same state directories.
relay-jobs coordinator status
relay-jobs worker list
relay-jobs coordinator resume
```

`pause --wait` returns when every in-flight source sync and job start has
settled. Running commands continue on their workers. Submissions while paused
receive job IDs and stay queued. The pause survives a coordinator restart, so
check that workers are reachable and run the expected protocol before resuming.
A following client waits up to 60s for each reply. Clients following output can reconnect by job ID after the coordinator is back.

Run `relay-jobs service upgrade` from the newly installed executable to update
standard Relay Jobs services on this host. Add `--detach` in package install
hooks. The command stages the executable before returning and writes completion
or failure to `upgrade.log` beside the managed service binary.

On Linux, the updater handles the default user units created by `service install`.
On macOS, it handles the standard LaunchAgent labels and the managed executable
under `~/.local/share/relay-jobs/bin/`. An existing package-managed LaunchAgent
running from `relay-jobs/current/relay-jobs` can migrate to that managed path.

Hosts can update independently while the worker protocol stays the same. The
upgrader checks live local workers and workers reachable from the local coordinator.
It preserves an existing operator pause and only resumes a pause it initiated
after verifying the restarted services. The dispatch wait is capped at 60 seconds.
If it expires, the existing executable stays in place and the updater reopens
dispatch if it paused dispatch itself.
Coordinators without dispatch pause need a one-time maintenance cutover before
using the automatic updater.

# Options & Flags

Global flags:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--config <path>` | — | `~/.config/relay-jobs/relay-jobs.toml` | Strict TOML user config; honors XDG_CONFIG_HOME |
| `--socket <path>` | — | `<effective-state>/coordinator.sock` | `[paths] socket` when set; worker default is `<effective-state>/worker.sock` |
| `--help` | `-h` | `false` | Command help |
| `--version` | `-v` | `false` | Raw version and newline |

Environment variables:

| Variable | Effect |
| :--- | :--- |
| `AGENT` | `1`, `true`, or `yes` selects agent mode |
| `COLUMNS` | Positive human help width; otherwise the terminal width, or 80 columns |
| `PWD` | Names the working directory for relative paths when it still refers to it |
| `HOME` | Base of XDG fallbacks and leading `~` in TOML paths; folded to `~` in output |
| `XDG_CONFIG_HOME` | Base of the default config (`~/.config`) and of `service install` units |
| `XDG_STATE_HOME` | Base of the default state directories and sockets (`~/.local/state`) |
| `XDG_CACHE_HOME` | Base of the default workspace caches (`~/.cache`) |
| `XDG_DATA_HOME` | Base of `relay-jobs/bin`, holding managed rsync and the installed service binary (`~/.local/share`) |
| `PATH` | Tools and commands for serve commands and execution units; captured by `service install` |
| `XDG_RUNTIME_DIR`, `TMPDIR` | Coordinator SSH connection sockets, falling back to `TMPDIR`, then `/tmp` |

Help lists each command's variables. Jobs never inherit the client's environment; pass `--env`. The one addition is `RELAY_JOBS_ORIGIN`, which names the coding-agent session that submitted the job, such as `agent=claude;session=<id>;thread=<id>`, so tools on a worker can tell whose work it is.

CLI flags override TOML, and help names the TOML key that supplies each default. Missing default configuration is optional for commands that do not need a worker list; an explicitly selected missing file fails. Unknown TOML keys fail. Relative TOML paths resolve from the configuration file and expand a leading `~`; CLI paths resolve from the caller's directory.

Upgrade the CLI, coordinator and workers together before using cleanup.
Existing receipts remain readable. Older binaries reject receipts that
record separate artifact expiry.

`relay-jobs worker serve`, `relay-jobs coordinator serve`, and `relay-jobs service install`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--state <path>` | — | `~/.local/state/relay-jobs` | Durable state; `[paths] state` when set; worker default is `~/.local/state/relay-jobs-worker` |
| `--cache <path>` | — | `~/.cache/relay-jobs` | Workspace cache; `[paths] cache` when set; worker default is `~/.cache/relay-jobs-worker` |

`worker serve` shows the worker directories as its defaults. `service install` chooses by `--role`, so its help names both.

`relay-jobs worker list`, `relay-jobs coordinator serve`, and `relay-jobs service install --role coordinator`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--worker-timeout <duration>` | — | `1s` | Positive availability budget per worker, including SSH setup and health response |

Set `[coordinator] worker_timeout = "1s"` in user TOML to configure the availability budget for scheduling and listing. `--worker-timeout` overrides it; explicit coordinator service installation flags persist across restarts. This budget covers waiting for a connection, SSH setup and the health response, rather than command execution. `worker list` probes concurrently, preserves configuration order and shows worker Status in human mode (`ready`, `working`, `unreachable`, `incompatible`, or `unavailable`) and probe failures in each entry's `error` field in agent mode. Human Slots show occupied/total (`1/2`); failed probes show `—` for unknown values and include their diagnostic in Status. Warm shows `—` because listing has no source workspace to assess. An offline worker does not fail the listing; coordinator/API failures still exit nonzero. The CLI allows two additional seconds for the coordinator response. A listing override applies to that request; scheduling uses the running coordinator's settings.

Set `[coordinator] priority_sources = ["~/deploy"]` to let the jobs of some source directories, and of the directories below them, go ahead of other waiting jobs. They get the next slot that becomes free on a matching worker, in their own order of submission, and never stop a running job. A priority job that a worker refuses, for example because another job still uses its workspace, leaves the slot to the others after a second and keeps trying in between. Only the coordinator's configuration grants priority; a submission cannot ask for it. Ordinary jobs wait for as long as priority jobs keep every matching slot busy, so list only sources that submit now and then.

Set `max_cpu_percent` (1 to 100) on a `[[workers]]` entry to treat that worker as busy while its 15-second average host CPU usage is at or above the limit. New jobs pick another free worker or stay queued until CPU usage drops below the limit; running jobs are never stopped, and a worker without a recent CPU reading is not held back.

`relay-jobs coordinator pause`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--wait` | — | `false` | Wait for in-flight dispatches to settle before returning |

`relay-jobs job exec -- <command...>` and `relay-jobs job run <name>`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--source <path>` | — | `.` | Source directory, including dirty and untracked files |
| `--id <id>` | — | empty | Reuse a generated ID with the identical request |
| `--unavailable <policy>` | — | `fail` | `fail` or explicit `local` before submission |
| `--detach` | — | `false` | Submit without following output |
| `--quiet` | — | `false` | Omit the generated ID prefix on stderr |
| `--workers <names>` | — | `[]` | Comma-separated eligible worker names |
| `--platform <os>` | — | Named job setting or any platform | Require `linux` or `macos`, including for local fallback |
| `--exclude <patterns>` | — | `[]` | Rsync exclusions protected from deletion |
| `--requires <tools>` | — | `[]` | Required worker executables |
| `--labels <labels>` | — | `[]` | Required worker labels |
| `--env <KEY=VALUE>` | — | `[]` | Repeat for explicit command environment |

`relay-jobs job run <name>` only:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--project <file>` | — | `relay-jobs.toml` | Named-job TOML relative to source |

Native runs publish a private workload annotation on the execution host so a
compatible SysWatch can show the source directory's basename and the job's
name. Ad hoc runs use the executable's basename for the name. Annotations
omit the arguments and environment and are removed when execution ends
normally. Managed Docker jobs appear under Docker in SysWatch.

Named jobs carry their name in protocol 3. Drain running jobs before upgrading
the CLI, coordinator, and workers together. The upgraded binaries can still
read existing receipts.

`relay-jobs job result <id>`

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--wait` | — | false | Wait for execution and collection and return the job's exit code |
| `--output <directory>` | — | — | Download declared files, preserve relative paths and permissions, and verify checksums |

If any requested artifact cannot be downloaded, `job result` exits 1 and the
receipt still shows the job's outcome. Existing files are reused when they
match and otherwise left in place. Interrupting `job result --wait` leaves the
job running. Build and test failures can still return declared files such as
JUnit reports. Use regular files within the workspace and use literal paths.

`relay-jobs job cleanup <id>` requires exactly one of `--artifacts` and `--workspace-dir`.

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--artifacts` | — | `false` | Select saved artifact copies and keep the logs |
| `--workspace-dir <dir>` | — | — | Select one directory relative to the shared worker workspace |
| `--apply` | — | `false` | Delete the selected data after checking the current contents |

`relay-jobs job logs <id>`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--follow` | — | `false` | Follow output and return command exit status |

`relay-jobs worker serve`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--slots <count>` | — | `1` | Positive simultaneous reservation/execution limit |

`relay-jobs worker serve`, `relay-jobs coordinator serve`, and `relay-jobs service install`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--log-retention <duration>` | — | `168h0m0s` | Completed log and artifact lifetime; `0` disables expiry |
| `--partial-retention <duration>` | — | `24h0m0s` | Incomplete artifact lifetime after completion. `0` disables early removal |
| `--workspace-retention <duration>` | — | `720h0m0s` | Idle workspace lifetime; `0` disables expiry |
| `--cleanup-interval <duration>` | — | `1h0m0s` | Positive maintenance interval |

`relay-jobs service install`:

| Flag | Short | Default | Description |
| :--- | :--- | :--- | :--- |
| `--role <role>` | — | empty | Required: `worker` or `coordinator` |
| `--slots <count>` | — | `1` | Positive worker concurrency limit; worker role only |
| `--name <unit.service>` | — | empty | Runtime default `relay-jobs-<role>.service` |
| `--binary <path>` | — | empty | Runtime default: the running executable |

The installer atomically replaces the binary in `$XDG_DATA_HOME/relay-jobs/bin/relay-jobs` and the unit file, syncing file contents and directory entries before starting the service, and captures PATH. On restart, services reread TOML; explicit installation flags remain overrides. User units go under `$XDG_CONFIG_HOME/systemd/user`. Bases default to `~/.local/share` and `~/.config`.

# TOML Configuration

The complete [user example](examples/relay-jobs-user.toml) configures workers, slots and retention. Optional local daemon paths:

```toml
[paths]
state = "state"
cache = "cache"
socket = "coordinator.sock"
```

Those relative paths resolve beside the config file. A custom state path also determines the default socket when `paths.socket` and `--socket` are absent. Use distinct files or overrides when hosting a worker and coordinator on the same machine.

Retention uses duration strings such as `24h`, `30m`, or `1h30m`, with the units `h`, `m`, `s`, `ms`, `us`, and `ns`; there is no day unit. Periods must be nonnegative; interval must be positive. Named project jobs support `command`, `cwd`, `env`, `exclude`, `requires`, `workers`, `labels`, `platform`, `unavailable`, `artifacts`, and `docker_image`. `cwd` must stay inside the source directory. CLI overrides replace the corresponding project settings.

For a platform-specific job, the coordinator considers only workers that report the requested OS and satisfy the other job filters. Workers without platform reporting remain eligible for unrestricted jobs. If no worker on the requested platform is reachable, `--unavailable local` can run the job only when the coordinator uses that platform. The CLI, coordinator, and eligible workers must support platform selection to use it. Agent-mode worker listings include `health.platform` when the worker reports it.

## Managed Docker on Linux

Set `docker_socket` in the Linux worker's user configuration and restart the worker:

```toml
[worker]
slots = 2
docker_socket = "/var/run/docker.sock"
```

The worker account must be able to connect to that local Unix socket. Use Docker CLI and Engine 20.10 or newer and preload the image on each eligible worker. Relay Jobs uses the configured socket regardless of the user's Docker context. `AGENT=1 relay-jobs worker list` reports `health.managed_docker: true` when enabled. This reports configuration and CLI support. The engine and image are checked when a managed job starts.

Select an image in the project's `relay-jobs.toml`, then submit the job with `relay-jobs job run container-test`:

```toml
[jobs.container-test]
docker_image = "debian:bookworm-slim"
command = ["/bin/pwd"]
```

The command replaces the image entrypoint and arguments. Relay Jobs binds the synchronized workspace at `/workspace`, applies the job's workspace-relative `cwd` and explicit `env`, and collects logs and declared workspace artifacts as for native jobs. With a rootful engine the command uses the worker's numeric UID and GID. With the worker account's rootless engine it uses container UID and GID 0, which map to that account. The image must support the resulting permissions and working directory. `requires` still checks executables on the worker host.

A managed job requires an enabled Linux worker and disallows local fallback. Relay Jobs removes its container on exit, cancellation, or loss of the client or supervisor. While the original engine cannot confirm removal, the job and its slot remain reserved, including after a worker restart. Restore access to the same engine and keep the worker's state directory intact so cleanup can resume. An interrupted create can leave a stopped container that worker maintenance removes if it appears after the initial check.

Upgrade the submitting CLI, coordinator, and target workers before enabling managed jobs. Native jobs and existing receipts remain compatible. Older binaries reject managed Docker settings and receipts, including receipts for finished jobs. To roll back after enabling this feature, first drain managed jobs with v1.3.0, then use compatible configuration and restore pre-feature state or start with separate state. Keep the v1.3.0 state if you need its receipts or results. Workloads with direct access to any Docker daemon can launch additional containers outside this lifecycle. Managed mode is for trusted jobs and images.

# Recovery

Run `relay-jobs job list` to list the 50 newest coordinator receipts, newest submission first (ties sort by ID). `--limit N` changes the number and `--all` lists the whole history, which is kept forever and takes longer to read. Older jobs stay readable by ID. Listing reads durable state without contacting workers. An empty list prints `No jobs.` in human mode or `[]` in agent mode. Receipt read errors fail the command.

Keep the printed job ID. Query `relay-jobs job result <id>` for the receipt and artifact list, query `relay-jobs job status <id>` for the receipt, replay `relay-jobs job logs <id>`, or reconnect with `relay-jobs job logs <id> --follow`. Cancel with `relay-jobs job cancel <id>`. SIGINT/SIGTERM/SIGHUP while following requests cancellation. An unreachable worker leaves cancellation pending until recovery; do not submit another copy merely because a reply was lost.

Receipts include ID, state, worker, duration, exit code, optional error and log-expiry status. Human output uses labeled fields. Agent output uses a JSON object for one receipt or an array for `job list`. Until the job ends, the exit code appears as `pending` in human output and `-1` in JSON.

| Human label | Agent field | What it measures |
| --- | --- | --- |
| Duration | `duration` | Total time on the coordinator from submission to the final update or current query, rounded to milliseconds (for example, `1.25s`). |
| Queue | `queue_ms` | Submission through a confirmed reservation, including dispatch pauses, worker probes and waits for a free slot. |
| Source sync | `sync_ms` | The coordinator's source sync attempt, including a failed transfer. Local fallback skips this step. |
| Execution | `execution_ms` | The worker's supervised run, including launch, dependency installs or waits inside the command, and backend cleanup. Excludes artifact capture and collection. |

The three optional measurements are whole milliseconds in JSON. Zero means a measurement rounded to zero. A missing field means no measurement, as on older receipts, unfinished stages or an interrupted command. Completed commands with nonzero exit codes still report execution time. Each machine measures its own work. Use `duration` for the total because it also covers handoffs, polling and output collection.

Upgrade the CLI, coordinator and workers together to see every measurement. The new version reads existing receipts. Older binaries reject stored receipts with timings. Before rolling back, drain jobs and preserve the new state separately. Use compatible state with the older version.

Invalid commands and output-write failures exit nonzero. Human help follows the terminal width or `COLUMNS`, falling back to 80 columns for redirected output; agent help stays untruncated.

The [agent usage skill](skills/relay-jobs/SKILL.md) covers the full command interface. `relay-jobs skill` prints its installation command and URL offline, and `relay-jobs skill install <dir>` downloads it. `relay-jobs completion <shell>` prints a completion script for `bash`, `elvish`, `fish`, `powershell`, or `zsh`.

# Development

The CLI is written in Rust. `just setup` prepares the toolchain, `just build` writes `bin/relay-jobs`, and `just check` runs formatting, Clippy, tests, and coverage. Tests need rsync 3.0.0 or newer and, for execution tests, the systemd user manager on Linux or launchd on macOS. The last Go revision is on the `go-legacy` branch; services, state, and configuration written by it keep working.

Run `just test --test cli` for one integration target or `just test-affected` for edits since the merge base with `origin/main`. Pass a different base as the first argument. The selector includes local edits and untracked files. Shared or unrecognized inputs run the full package. macOS pull requests use the same selection. Linux always checks the full package against the 90% line and function coverage thresholds.

# License

[MIT](LICENSE), copyright Alex Gorbatchev.
