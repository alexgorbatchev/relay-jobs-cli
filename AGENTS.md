# relay-jobs-cli

Generic Linux/macOS batch runner. Executable: `relay-jobs`.

Rust package with a library, `relay_jobs`, and the executable. The last Go revision is on the `go-legacy` branch.

## Shared policy

Load the `programming` skill before changing code, tests, recipes, CI, the usage skill, releases, or Git branches, and follow the references it selects:

- Testing and coverage: which checks to run, when to run them, coverage targets, and recorded durations.
- Rust conventions, justfile, testing and releases, and disk usage.
- CLI best practices and the Rust CLI guide: commands, help, output modes, and the usage skill.
- Git integration: landing and publishing commits.
- Release policy: notes, tags, and publication, within [Publication limits](#publication-limits).

Load `docs-writer` before changing README.md or this file, and `prompt-writer` as well for this file. The sections below add this repository's commands, contracts, and limits. If a skill is unavailable, follow these sections, suspend only decisions that need it, and report which one was missing.

## Commands

The CLI is the primary deliverable, so `run` and `run-ai` invoke it.

- `just setup`: prepare the Rust components and fetch dependencies. It does not install system packages. Development needs stable Rust, OpenSSH, rsync 3.0.0+, and just. On macOS install Homebrew `rsync`; the bundled openrsync lacks `--protect-args`.
- `just run <args>` and `just run-ai <args>`: run from source in human or agent mode.
- `just build`: write the optimized `bin/relay-jobs`.
- `just fmt`: format source. `just fmt-check` and `just lint` verify without rewriting.
- `just test`: run every test. `just coverage`: the same with at least 90% line and function coverage.
- `just check`: formatting, strict Clippy, tests, and coverage.

## Tests

- Run one test while developing: `cargo test --test worker <name>` or `cargo test --lib <name>`, with the file that covers the change.
- `tests/common/mod.rs` holds the fixtures. `tests/arguments.rs` compares argument handling with `tests/fixtures/arguments.json`, which was recorded from the Go implementation; change an entry only together with the documented interface. `tests/help.rs` reads `skills/relay-jobs/SKILL.md` and every source file. No test reads README.md, this file, `docs/`, or `examples/`.
- Use real temporary files, sockets, and native supervisors. Tests never reach the network, real services, or the user's home: run the executable through `Cli`, which clears the environment, and start supervisors through the fixtures' search path, whose `systemd-run` gives them a scratch home.
- Linux lifecycle tests require an active systemd user manager and skip without one. macOS tests in `tests/macos.rs` require the launchd user domain. Service installation is tested against a stand-in for systemctl, and SSH against a stand-in for ssh; never install a service into the real user manager.
- Permission tests skip when running as root.
- `cargo clippy --target aarch64-apple-darwin` checks the macOS code on Linux only with a C compiler for that target. Only macOS CI runs it.
- CI runs on `main`, pull requests, and for releases, on Linux and macOS. It verifies the Linux user manager before testing, and enforces the coverage minimum on Linux only.

## Architecture

- `src/cli.rs` and `src/cli/`: definitions, argument grammar, settings, output, and commands. Clap definitions describe the interface for help, completion, and skill checks; `args.rs` reads the command line with the stable grammar and errors.
- `src/job/`: model, store and locks, configuration, HTTP client and server, worker, coordinator, transport, synchronization, retention, and the native backends (`backend_linux.rs`, `backend_macos.rs`).
- `src/context.rs`: cancellation and deadlines. Network and process work runs as tasks of one shared Tokio runtime and is always bounded by a `Context`. Tasks never block: run disk work, locks and process starts through `blocking`, on threads of which services keep some ready.
- `src/job/monitor.rs`: one task per unfinished job. Waiting jobs cost no threads, and one job per polling interval asks a worker that was full. A failed step is repeated, so no job is left without its monitor; a monitor's bookkeeping is a drop guard.
- `src/job/coordinator.rs`: the job table's lock is never held across disk or network work. Submission and cancellation of one ID exclude each other with a claim. Errors of kind `Exhausted` mean only that this process could not create a connection; a full backlog is the peer's failure.
- `src/process.rs`: start every program with `process::spawn`, which restores the original file limit and default signals and never falls back to a shell. Create pipes and sockets through `process::creating`, or `poll_creating` in a task.
- `src/log.rs`: services write diagnostics on a thread of their own; a backlog nobody reads is dropped.
- `src/error.rs`: errors with the kind callers act on. Adding context drops the missing and already-exists kinds, which describe only the caller's own resource.
- `src/json.rs`: receipt, request, reply, and TOML decoding. Receipts, requests, and configuration are strict; replies accept unknown fields.

## Contracts

- Public configuration is strict TOML; durable receipts and Unix-socket APIs use JSON. Do not add JSON configuration compatibility layers.
- TOML paths resolve relative to the config file, with leading `~` expansion. CLI paths resolve from the caller's working directory. CLI flags override TOML. Service installation persists only explicit CLI overrides so TOML is reloaded on restart.
- Coordinator and worker defaults use separate state/cache directories and sockets. Never reuse daemon state for different instances.
- Probe worker availability concurrently within the positive `--worker-timeout` budget (default 1s, TOML `[coordinator] worker_timeout`), including connection-lock wait, SSH setup and health response. Listing preserves configuration order and returns per-worker errors; its client deadline must outlast the probe budget. Persist explicit timeout installation overrides and reread TOML on restart.
- Sample host CPU use every second and compute usage over a rolling 15-second window. Include the optional reading in scheduling probes and keep worker listings stable. Treat a worker whose reported CPU usage is at or above its configured `max_cpu_percent` (1 to 100) as full until usage drops below the limit. Rank eligible free-slot workers by CPU band only when all candidates report a valid reading, then by workspace warmth, occupied slots, and name.
- Each worker has one line of waiting jobs: those from `[coordinator] priority_sources` first, then the rest, each in order of arrival. A worker shows a free slot before it unlocks the finished job's workspace, so a refused priority job keeps its turn for a second. Then it leaves the line for a second, because at the head it would keep others from a slot it cannot use itself.
- A strict queued job waits up to ten times the worker timeout for a lost worker that already matched it, a managed Docker job without limit, and a job that allows local fallback not at all.
- Persist assignment before submission. Reconcile ambiguous replies on the same worker and ID; never replay elsewhere or fall back after start submission.
- Request equality is exhaustive, apart from `RELAY_JOBS_ORIGIN`: another session may repeat a submission. Absent and empty collections are equal.
- Reservations cover sync and execution; a native lock also covers rsync receivers. Preserve excluded dependency directories during checksum synchronization.
- Upgrade the client, coordinator, worker, and supervisor together when their protocol changes. Keep existing receipts readable without migration. Timestamps keep nanoseconds and the zero time `0001-01-01T00:00:00Z`.
- Keep file writes atomic and durable, original stdout/stderr bytes separate, collection batches bounded, and workspace release after process cleanup.
- Linux uses systemd execution units; macOS uses separate launchd supervisor and command jobs with `ProcessType` `Standard`; `Background` lets macOS delay and throttle user-requested commands on any busy Mac, including local fallback on the coordinator. Supervisor loss stops descendants and produces an explicit lost result.
- Stopping execution returns only after the supervisor exits. `launchctl bootout` returns early, so macOS waits for the supervisor's per-job `execution.lock`, held until its workspace lock and final receipt are released.
- Declare external executables and minimum versions in `src/deps.rs` with cli-deps, and use cli-deps for agent-mode detection. Serve commands call `deps::ensure` and pass the resulting search path to every process they start; the process environment itself is never changed. Workers record the verified absolute rsync in each reservation; the SSH sync receiver runs that path and never searches sshd's command PATH.
- Parse only direct job properties in native launchctl status dumps. Nested coalition/environment dictionaries reuse `state` and exit-status keys; their values must never override the job. Preserve annotated sysexits values such as `78: EX_CONFIG` as the numeric command status.
- Retention preserves receipts, execution markers and lock files indefinitely. Workers retain logs and captured artifacts until durable collection is acknowledged. Capture declared regular files under the workspace lock, and verify them on collection and download. Mark job output expired before deleting streams or artifact data; never delete active/locked workspaces or a local source checkout.
- Commands are trusted user workloads, without a sandbox, TTY, interactive stdin, or implicit environment forwarding. `RELAY_JOBS_ORIGIN` is the only variable added; it holds agent and session names, never other values. Source reads are not snapshots.

## CLI and documentation

- Define commands with Clap and cli-command-kit, and document environment variables in the catalog in `src/cli/definition.rs`. Human help falls back to 80 columns when the terminal width is unknown.
- Canonical usage skill: `skills/relay-jobs/SKILL.md`. `HelpOptions::skill` makes cli-command-kit add the `skill` command, which prints the GitHub installation command and URL identically in both modes, offline, and opens every agent help screen with the skill alert. Do not hand-roll the skill command or alert.
- Update the usage skill in the same change as any command, argument, flag, default, environment variable, TOML field, output, or side-effect change, update its `last_modified`, and verify it against the implementation and pinned dependencies; `skill_omissions` tests fail on undocumented commands, flags, types, and defaults. Update README, examples, and tests in the same change too.
- Help states effective defaults. Fixed-role commands register their role's `default_paths`; runtime-resolved values (`--socket`, `service install` paths) register no defaults and describe the resolution in usage, including the TOML key that supplies it. Declare every environment variable the CLI reads in the help catalog; tests scan sources for reads.
- Only config/socket are global; state/cache belong to serve/install commands and worker-timeout to coordinator serve, worker list, and coordinator installation. Reject irrelevant role-specific installation flags.
- Human job receipts use labeled text; worker listings use tables with Status and occupied/total Slots. Unknown health and unassessed workspace warmth display as `—`. Agent mode uses JSON. Job list reads coordinator receipts newest first, with ID tie-breaking, and opens only the ones it returns: the coordinator keeps the submission order in memory because receipts accumulate forever. Receipt duration includes queueing, synchronization, and execution through terminal update or the current query.
- Fold home directories in displayed paths through `paths::display`. Keep subprocess and stored paths absolute.

## Releases

- Set the version in `Cargo.toml` and write `docs/releases/v<version>.md` before tagging. The release workflow uses that file as the release notes and fails without it.
- Pushing a `v*` tag runs the CI workflow on both platforms, then builds static Linux and macOS binaries for amd64 and arm64 and publishes `relay-jobs_<version>_<os>_<arch>.tar.gz` archives with `checksums.txt`. The archives contain the executable, LICENSE, README.md, and `examples/`.
- Run the workflow manually (`workflow_dispatch`) to build and package every archive without publishing. Inspect the archives and confirm that the binary's `--version` matches before tagging.

## Publication limits

- Release without asking once a user-visible change is on `main` and its checks pass. An explicit limit such as "do not release", and review-only work, still apply.
- Keep binaries, caches, coverage, job state, credentials, and environment files out of Git.
- This repository is public. Never publish private internal domains, host identities, network addresses, or source history. Use generic examples and a fresh repository history.
