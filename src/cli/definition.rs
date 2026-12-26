//! The command tree, its flags and the metadata help adds to them.

use super::jobs::LISTED_JOBS;
use crate::{
    duration::Span,
    job::{
        config::Retention,
        model::{PLATFORMS, Role, WORKER_TIMEOUT, default_paths},
    },
    paths,
};
use cli_command_kit::{
    HelpOptions, SkillSource, Spec, TechCatalog, TechInfo, TreeOptions,
    clap::{Arg, ArgAction, Command, value_parser},
    completion_command,
};
use std::path::Path;

pub const NAME: &str = "relay-jobs";
const FALLBACK_HELP_WIDTH: usize = 80;

/// A command whose flags and subcommands are listed by name.
fn listed(name: &'static str) -> Command {
    Command::new(name).next_display_order(None)
}

/// Help states durations with their type; the grammar reads their values.
fn duration(text: &str) -> Result<std::time::Duration, String> {
    Span::parse(text).map(Span::to_std)
}

fn text(name: &'static str, help: impl Into<String>) -> Arg {
    Arg::new(name).long(name).help(help.into())
}

fn path(name: &'static str, default: &Path, help: impl Into<String>) -> Arg {
    text(name, help).default_value(shown(default))
}

fn flag(name: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .help(help)
        .action(ArgAction::SetTrue)
}

/// A list of comma-separated values that may be repeated.
fn list(name: &'static str, help: &'static str) -> Arg {
    text(name, help)
        .action(ArgAction::Append)
        .value_delimiter(',')
}

fn span(name: &'static str, default: Span, help: &'static str) -> Arg {
    text(name, help)
        .value_parser(duration)
        .default_value(default.to_string())
}

fn slots(help: &'static str) -> Arg {
    text("slots", help)
        .value_parser(value_parser!(isize))
        .default_value("1")
}

fn shown(path: &Path) -> String {
    paths::display(&path.to_string_lossy())
}

fn retention() -> [Arg; 4] {
    let defaults = Retention::default();
    [
        span(
            "log-retention",
            defaults.logs,
            "Keep completed job logs and artifacts for this long; 0 disables expiry; default from [retention] logs when set",
        ),
        span(
            "partial-retention",
            defaults.partials,
            "Keep incomplete artifacts this long after a job ends; 0 disables early cleanup; default from [retention] partials when set",
        ),
        span(
            "workspace-retention",
            defaults.workspaces,
            "Remove idle worker workspaces after this long; 0 disables expiry; default from [retention] workspaces when set",
        ),
        span(
            "cleanup-interval",
            defaults.interval,
            "Time between automatic cleanup passes; default from [retention] interval when set",
        ),
    ]
}

/// The state and cache directories of a command that serves one role.
fn daemon_paths(role: Role) -> [Arg; 2] {
    let defaults = default_paths(role);
    [
        path(
            "state",
            &defaults.state,
            "Service state directory; default from [paths] state when set",
        ),
        path(
            "cache",
            &defaults.cache,
            "Worker workspace directory; default from [paths] cache when set",
        ),
    ]
}

/// The directories of an installation, whose role decides their defaults.
fn install_paths() -> [Arg; 2] {
    let (coordinator, worker) = (
        default_paths(Role::Coordinator),
        default_paths(Role::Worker),
    );
    [
        text(
            "state",
            format!(
                "Service state directory; default from [paths] state when set, else {}, or {} for --role worker",
                shown(&coordinator.state),
                shown(&worker.state)
            ),
        ),
        text(
            "cache",
            format!(
                "Worker workspace directory; default from [paths] cache when set, else {}, or {} for --role worker",
                shown(&coordinator.cache),
                shown(&worker.cache)
            ),
        ),
    ]
}

fn worker_timeout() -> Arg {
    span(
        "worker-timeout",
        WORKER_TIMEOUT.into(),
        "Positive worker availability timeout; default from [coordinator] worker_timeout when set",
    )
}

fn operand(name: &'static str, help: &'static str) -> Arg {
    Arg::new(name).value_name(name).help(help).required(true)
}

fn operands(name: &'static str, help: &'static str) -> Arg {
    operand(name, help).num_args(1..).action(ArgAction::Append)
}

/// Commands that submit a job differ only in where its command comes from.
fn submission(name: &'static str, about: &'static str, named: bool) -> Command {
    let mut command = listed(name).about(about);
    let mut unavailable = "No reachable worker: fail or local".to_owned();
    let mut platform = "Required OS for workers and local fallback.".to_owned();
    if named {
        unavailable.push_str("; default from the job's unavailable field when set");
        platform.push_str(" Defaults to the job's platform field. Any OS if neither is set.");
        command = command
            .arg(operand("name", "Job name in the project file"))
            .arg(
                text("project", "Project job file relative to source")
                    .default_value("relay-jobs.toml"),
            );
    } else {
        platform.push_str(" Any OS if unset.");
        command = command
            .override_usage("relay-jobs job exec [OPTIONS] -- <command>...")
            .arg(operands("command", "Executable and literal arguments after --").last(true));
    }
    command
        .arg(text("source", "Project source directory").default_value("."))
        .arg(text("id", "Use a previously generated job ID"))
        .arg(text("unavailable", unavailable).default_value("fail"))
        .arg(flag("detach", "Submit without following output"))
        .arg(flag("quiet", "Keep stderr free of the job ID prefix"))
        .arg(list("workers", "Eligible worker names"))
        .arg(text("platform", platform).value_parser(PLATFORMS))
        .arg(list(
            "exclude",
            "Source patterns to exclude and preserve remotely",
        ))
        .arg(list("requires", "Required worker executables"))
        .arg(list("labels", "Required worker labels"))
        .arg(text("env", "Command environment KEY=VALUE").action(ArgAction::Append))
}

fn group(name: &'static str, about: &'static str) -> Command {
    listed(name).about(about).disable_help_subcommand(true)
}

fn job_commands() -> Command {
    let id = || operand("id", "Durable job ID");
    group("job", "Run and inspect jobs")
        .subcommand(submission("exec", "Run a command remotely", false))
        .subcommand(submission("run", "Run a configured project job", true))
        .subcommand(
            listed("list")
                .about("List durable job receipts, newest first")
                .arg(
                    text("limit", "Most receipts to list")
                        .value_parser(value_parser!(isize))
                        .default_value(LISTED_JOBS.to_string()),
                )
                .arg(flag("all", "List every stored receipt")),
        )
        .subcommand(listed("status").about("Read durable job status").arg(id()))
        .subcommand(
            listed("result")
                .about("Inspect a job result and optionally download artifacts")
                .arg(id())
                .arg(flag("wait", "Wait for execution and artifact collection"))
                .arg(text("output", "Download artifacts to this local directory")),
        )
        .subcommand(
            listed("cleanup")
                .about("Clean up saved artifacts or a worker build directory")
                .override_usage("relay-jobs job cleanup <id> (--artifacts | --workspace-dir <dir>) [--apply]")
                .arg(operand("id", "Finished job ID"))
                .arg(flag(
                    "artifacts",
                    "Select both saved copies. Keep logs",
                ))
                .arg(text(
                    "workspace-dir",
                    "Select a relative directory in the shared worker workspace. Later jobs may need to rebuild",
                ))
                .arg(flag(
                    "apply",
                    "Delete selected data. Omit to preview",
                )),
        )
        .subcommand(
            listed("logs")
                .about("Read a job's original output")
                .arg(id())
                .arg(flag(
                    "follow",
                    "Wait for completion and return command exit status",
                )),
        )
        .subcommand(
            listed("cancel")
                .about("Cancel a job and its child processes")
                .arg(id()),
        )
}

fn worker_commands() -> Command {
    group("worker", "Manage workers")
        .subcommand(
            listed("serve")
                .about("Run the worker agent")
                .args(daemon_paths(Role::Worker))
                .args(retention())
                .arg(slots(
                    "Maximum concurrent jobs; default from [worker] slots when set",
                )),
        )
        .subcommand(
            listed("list")
                .about("Check configured workers")
                .arg(worker_timeout()),
        )
}

fn service_commands() -> Command {
    group("service", "Manage local background services").subcommands([
        listed("install")
            .about("Install and start a user service")
            .args(install_paths())
            .args(retention())
            .arg(worker_timeout())
            .arg(
                text("role", "Required service role, coordinator or worker")
                    .value_name("role")
                    .required(true),
            )
            .arg(slots(
                "Maximum concurrent worker jobs; default from [worker] slots when set",
            ))
            .arg(text("name", "Unit name, default relay-jobs-<role>.service"))
            .arg(text(
                "binary",
                "Binary to install, default current executable",
            )),
        listed("upgrade")
            .about("Upgrade installed local services using this executable")
            .arg(flag(
                "detach",
                "Stage the update and run the cutover in the background",
            ))
            .arg(flag("apply", "").hide(true)),
    ])
}

/// Commands that execution units and SSH invoke. Units started by any version
/// name them, so their arguments never change.
fn internal_commands() -> [Command; 2] {
    let internal = |name: &'static str, id_help: &'static str| {
        listed(name)
            .hide(true)
            .arg(text("id", id_help))
            .args(daemon_paths(Role::Coordinator))
    };
    [
        group("execution", "")
            .hide(true)
            .subcommand(internal("run", "Execution ID")),
        group("sync", "").hide(true).subcommand(
            internal("serve", "Reservation ID")
                .arg(operands("args", "rsync receiver arguments").last(true)),
        ),
    ]
}

pub fn command() -> Command {
    let (coordinator, worker) = (
        default_paths(Role::Coordinator),
        default_paths(Role::Worker),
    );
    listed(NAME)
        .version(env!("CARGO_PKG_VERSION"))
        .about("Run commands in persistent remote workspaces")
        .disable_version_flag(true)
        .arg(flag("version", "Print version").short('v'))
        .arg(path("config", &coordinator.config, "User configuration file").global(true))
        .arg(
            text(
                "socket",
                format!(
                    "Coordinator or worker socket; default from [paths] socket when set, else \
                     coordinator.sock, or worker.sock for the worker role, in the effective state \
                     directory; by default {} or {}",
                    shown(&coordinator.socket),
                    shown(&worker.socket)
                ),
            )
            .global(true),
        )
        .subcommand(job_commands())
        .subcommand(worker_commands())
        .subcommand(
            group("coordinator", "Manage the local coordinator").subcommands([
                listed("serve")
                    .about("Run the coordinator")
                    .args(daemon_paths(Role::Coordinator))
                    .args(retention())
                    .arg(worker_timeout()),
                listed("pause")
                    .about("Pause job dispatch across coordinator restarts")
                    .arg(flag(
                        "wait",
                        "Wait for source syncs and job starts to settle",
                    )),
                listed("status").about("Show dispatch and restart readiness"),
                listed("resume").about("Allow the coordinator to dispatch queued jobs"),
            ]),
        )
        .subcommands(internal_commands())
        .subcommand(service_commands())
        .subcommand(
            completion_command().arg(
                flag(
                    "no-descriptions",
                    "Accepted for compatibility; has no effect",
                )
                .hide(true),
            ),
        )
}

/// Environment variables the command line reads. Every command reads the root's;
/// serve and install commands also list the variables their own defaults and
/// work depend on.
fn catalog() -> TechCatalog {
    let env = |entries: &[(&str, &str)]| -> Vec<Spec> {
        entries
            .iter()
            .map(|(name, description)| Spec {
                name: (*name).to_owned(),
                description: (*description).to_owned(),
            })
            .collect()
    };
    const STATE: (&str, &str) = (
        "XDG_STATE_HOME",
        "State and socket base; default ~/.local/state",
    );
    const CACHE: (&str, &str) = ("XDG_CACHE_HOME", "--cache base; default ~/.cache");
    const DATA: (&str, &str) = (
        "XDG_DATA_HOME",
        "Managed rsync base; default ~/.local/share",
    );
    let variables = |entries: &[(&str, &str)]| TechInfo {
        env: env(entries),
        ..TechInfo::default()
    };
    const SESSION: [(&str, &str); 8] = [
        ("CLAUDECODE", "Set by Claude Code; labels the job"),
        ("CLAUDE_CODE_SESSION_ID", "Session in the job's label"),
        ("CODEX_SESSION_ID", "Codex session in the job's label"),
        ("CODEX_THREAD_ID", "Used without CODEX_SESSION_ID"),
        (
            "ANTIGRAVITY_CONVERSATION_ID",
            "Antigravity session in the job's label",
        ),
        ("AI_AGENT", "Name of any other agent in the label"),
        ("T3CODE_THREAD_ID", "T3 Code thread in the job's label"),
        ("RELAY_JOBS_ORIGIN", "The label; jobs get it, --env sets it"),
    ];
    TechCatalog::from([
        (
            NAME.to_owned(),
            TechInfo {
                description:
                    "Run commands in persistent remote workspaces - command-line interface.".into(),
                ..variables(&[
                    ("AGENT", "1, true, or yes selects agent output"),
                    ("COLUMNS", "Human help width; default terminal width or 80"),
                    ("HOME", "XDG fallback base; ~ in TOML paths and output"),
                    ("PWD", "Names the working directory when it is current"),
                    ("XDG_CONFIG_HOME", "--config base; default ~/.config"),
                    STATE,
                ])
            },
        ),
        (
            format!("{NAME} job exec"),
            TechInfo {
                args: vec![Spec {
                    name: "<command...>".into(),
                    description: "Executable and literal arguments after --".into(),
                }],
                ..variables(&SESSION)
            },
        ),
        (format!("{NAME} job run"), variables(&SESSION)),
        (
            format!("{NAME} coordinator serve"),
            variables(&[
                STATE,
                CACHE,
                DATA,
                ("PATH", "Finds ssh, rsync, native tools; fallback gets it"),
                ("XDG_RUNTIME_DIR", "SSH socket directory; default TMPDIR"),
                ("TMPDIR", "SSH socket fallback directory; default /tmp"),
            ]),
        ),
        (
            format!("{NAME} worker serve"),
            variables(&[
                STATE,
                CACHE,
                DATA,
                (
                    "PATH",
                    "Finds rsync, native and required tools; jobs get it",
                ),
            ]),
        ),
        (
            format!("{NAME} service upgrade"),
            variables(&[
                STATE,
                (
                    "XDG_DATA_HOME",
                    "Managed Linux service binary base; default ~/.local/share",
                ),
                (
                    "XDG_CONFIG_HOME",
                    "User configuration and Linux unit directory base",
                ),
                ("PATH", "Finds the native service manager"),
                (
                    "XDG_RUNTIME_DIR",
                    "Linux user runtime directory; default /run/user/<uid>",
                ),
            ]),
        ),
        (
            format!("{NAME} service install"),
            variables(&[
                STATE,
                CACHE,
                ("XDG_CONFIG_HOME", "Unit directory base; default ~/.config"),
                (
                    "XDG_DATA_HOME",
                    "Installed binary base; default ~/.local/share",
                ),
                ("PATH", "Finds systemctl; captured into the unit"),
            ]),
        ),
    ])
}

pub fn help_options() -> HelpOptions {
    // Redirected output has no terminal to measure.
    let width = match cli_command_kit::terminal_width() {
        0 => FALLBACK_HELP_WIDTH,
        width => width,
    };
    HelpOptions {
        catalog: catalog(),
        skill: Some(
            SkillSource::new("alexgorbatchev/relay-jobs-cli", "main")
                .expect("the skill source names a GitHub repository and branch"),
        ),
        tree: TreeOptions {
            hide_generated_commands: true,
            terminal_width: Some(width),
            ..TreeOptions::default()
        },
        ..HelpOptions::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definitions_are_consistent() {
        command().debug_assert();
        assert_eq!(duration("1s").unwrap().as_secs(), 1);
        assert!(duration("x").is_err());
    }
}
