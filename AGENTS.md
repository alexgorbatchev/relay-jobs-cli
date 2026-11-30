# relay-jobs-cli

Generic Linux/macOS batch runner. Executable: `relay-jobs`.

## Shared policy

Load the `programming` skill before changing code, tests, recipes, CI, the usage skill, releases, or Git branches, and follow the references it selects:

- Testing and coverage: which checks to run, when to run them, coverage targets, and recorded durations.
- Go conventions, Go justfile, and task automation: code, recipes, and formatting.
- CLI best practices and the Go CLI guide: commands, help, output modes, and the usage skill.
- Git integration: landing and publishing commits.
- Release policy and Go CI and releases: notes, tags, and publication, within [Publication limits](#publication-limits).

Load `docs-writer` before changing README.md or this file, and `prompt-writer` as well for this file. The sections below add this repository's commands, contracts, and limits. If a skill is unavailable, follow these sections, suspend only decisions that need it, and report which one was missing.

## Commands

The CLI is the primary deliverable, so `run` and `run-ai` invoke it.

- `just setup`: download module dependencies. It does not install system packages. Development needs Go 1.27.3+, OpenSSH, rsync 3.0.0+, and just. On macOS install Homebrew `rsync`; the bundled openrsync lacks `--protect-args`.
- `just run <args>` and `just run-ai <args>`: run from source in human or agent mode.
- `just build`: write `bin/relay-jobs`. `just build-macos`: cross-compile the macOS amd64 binary and the `internal/job` test binary into `bin/`.
- `just fmt`: rewrite source with `go fmt`.
- `just lint` (alias `vet`): `go mod tidy -diff` and `go vet`.
- `just test`: run every package with the race detector.
- `just check`: run `lint`, then every package with the race detector, and require 90% statement coverage combined across all packages. It does not check formatting or measure each package's line and function coverage.

## Tests

- Run one test while developing: `GOWORK=off go test -count=1 -race ./internal/job -run '^TestName$'`, with the package and test that cover the change.
- Besides Go imports, select tests by these inputs: `cmd/relay-jobs` tests parse every non-test Go file in the repository and read `skills/relay-jobs/SKILL.md`; `internal/job` tests build and run `cmd/relay-jobs`. A non-test Go change therefore selects its own package, `cmd/relay-jobs`, and `internal/job`; a usage-skill change selects `cmd/relay-jobs`; a test-only change selects its own package. No test reads README.md, this file, `docs/`, or `examples/`.
- Use real temporary files, sockets, and native supervisors.
- Linux lifecycle tests require an active systemd user manager. macOS native tests require the launchd user domain. Gate backend-agnostic integration tests on the native manager (systemd on Linux, launchd on macOS), not on systemd alone. Keep platform-only code and tests in `_linux`/`_darwin` files so `just check` meets 90% coverage on both platforms. Permission tests skip when running as root.
- Real SSH tests use `RELAY_JOBS_SSH_TEST_HOST` and `RELAY_JOBS_SSH_TEST_SOCKET`; point them at an isolated matching worker. Cross-compiled tests accept `RELAY_JOBS_TEST_BINARY`.
- CI runs on `main`, pull requests, and version tags, on Linux and macOS. It verifies the Linux user manager before testing, and enforces the coverage minimum on Linux only.

## Contracts

- Public configuration is strict TOML; durable receipts and Unix-socket APIs use JSON. Do not add JSON configuration compatibility layers.
- TOML paths resolve relative to the config file, with leading `~` expansion. CLI paths resolve from the caller's working directory. CLI flags override TOML. Service installation persists only explicit CLI overrides so TOML is reloaded on restart.
- Coordinator and worker defaults use separate state/cache directories and sockets. Never reuse daemon state for different instances.
- Probe worker availability concurrently within the positive `--worker-timeout` budget (default 1s, TOML `[coordinator] worker_timeout`), including connection-lock wait, SSH setup and health response. Listing preserves configuration order and returns per-worker errors; its client deadline must outlast the probe budget. Persist explicit timeout installation overrides and reread TOML on restart.
- Persist assignment before submission. Reconcile ambiguous replies on the same worker and ID; never replay elsewhere or fall back after start submission.
- Request equality is exhaustive. Nil and empty collections compare equally after JSON omission.
- Reservations cover sync and execution; a native lock also covers rsync receivers. Preserve excluded dependency directories during checksum synchronization.
- Keep file writes atomic and durable, original stdout/stderr bytes separate, collection batches bounded, and workspace release after process cleanup.
- Linux uses systemd execution units; macOS uses separate launchd supervisor and command jobs with `ProcessType` `Standard`; `Background` lets macOS delay and throttle user-requested commands on any busy Mac, including local fallback on the coordinator. Supervisor loss stops descendants and produces an explicit lost result.
- Stopping execution returns only after the supervisor exits. `launchctl bootout` returns early, so macOS waits for the supervisor's per-job `execution.lock`, held until its workspace lock and final receipt are released.
- Declare external executables and minimum versions in `internal/deps` with godeps, and use godeps for agent-mode detection. Serve commands call godeps `Ensure`. Workers record the verified absolute rsync in each reservation; the SSH sync receiver runs that path and never searches sshd's command PATH.
- Parse only direct job properties in native launchctl status dumps. Nested coalition/environment dictionaries reuse `state` and exit-status keys; their values must never override the job. Preserve annotated sysexits values such as `78: EX_CONFIG` as the numeric command status.
- Retention preserves receipts, execution markers and lock files indefinitely. Worker logs require durable collection acknowledgment. Mark logs expired before deleting streams; never delete active/locked workspaces or a local source checkout.
- Commands are trusted user workloads, without a sandbox, TTY, interactive stdin, or implicit environment forwarding. Source reads are not snapshots.

## CLI and documentation

- Implement commands with Cobra and `github.com/alexgorbatchev/cobra-help-tree/v4`, and document positional arguments in `techCatalog`. Human help falls back to 80 columns when the terminal width is unknown.
- Canonical usage skill: `skills/relay-jobs/SKILL.md`. `HelpOptions.Skill` (`skillSource` in `cmd/relay-jobs/help.go`) makes cobra-help-tree add the `skill` command, which prints the GitHub installation command and URL identically in both modes, offline, and opens every agent help screen with the skill alert; cobra-help-tree detects agent mode for help screens itself. Do not hand-roll the skill command or alert.
- Update the usage skill in the same change as any command, argument, flag, default, environment variable, TOML field, output, or side-effect change, update its `last_modified`, and verify it against the implementation and pinned dependencies; `cobrahelptree.SkillOmissions` tests fail on undocumented commands, flags, types, and defaults. Update README, examples, and tests in the same change too.
- Help states effective defaults. Fixed-role commands register their role's `job.DefaultPaths`; runtime-resolved values (`--socket`, `service install` paths) register empty defaults and describe the resolution in usage, including the TOML key that supplies it. Declare every environment variable the CLI reads in `techCatalog` `Env`; tests compare help with `configure` and scan sources for reads.
- Only config/socket are global; state/cache belong to serve/install commands and worker-timeout to coordinator serve, worker list, and coordinator installation. Reject irrelevant role-specific installation flags.
- Human job receipts use labeled text; worker listings use go-pretty tables with Status and occupied/total Slots. Unknown health and unassessed workspace warmth display as `—`. Agent mode uses JSON. Job list reads coordinator receipts newest first, with ID tie-breaking. Receipt duration includes queueing, synchronization, and execution through terminal update or the current query.
- Fold home directories in displayed paths through `internal/display`. Keep subprocess and stored paths absolute.

## Releases

- Write `docs/releases/<tag>.md` before tagging. The release workflow passes it to GoReleaser as the release notes and fails without it.
- Pushing a `v*` tag runs the CI workflow on both platforms before GoReleaser publishes Linux/macOS amd64/arm64 archives and checksums.
- Keep GoReleaser changelog processing enabled: `--release-notes` supplies the curated text, while `changelog.disable` would discard it.
- After creating the tag and before pushing it, build its artifacts locally with `goreleaser release --clean --skip=publish --release-notes docs/releases/<tag>.md`. Inspect the archives, verify checksums, and confirm that the binary's `--version` matches the tag.

## Publication limits

- Publishing a release requires explicit user authorization for that release. This is stricter than the shared release policy and takes precedence over it.
- Keep binaries, caches, coverage, job state, credentials, and environment files out of Git.
- This repository is public. Never publish private internal domains, host identities, network addresses, or source history. Use generic examples and a fresh repository history.
