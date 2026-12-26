//! The command line interface: dispatch, exit statuses and signals.

mod args;
mod definition;
mod jobs;
mod origin;
mod output;
mod result;
mod service;
mod settings;
mod table;
mod upgrade;

use crate::{
    context::{self, Context},
    deps,
    error::{Error, Kind, Result},
    job::{
        coordinator::{self, Coordinator},
        execution,
        rpc::Rpc,
        store::Store,
        sync::{Streams, sync_receive},
        worker::{self, Worker},
    },
    log, paths, process,
};
use args::Parsed;
use cli_command_kit::{Mode, clap::Command, render_help, write_completion, write_skill};
pub use definition::{command, help_options};
pub use output::Stream;
use settings::Settings;
use std::{
    ffi::{OsStr, OsString},
    io::{BufReader, Write},
    os::unix::ffi::OsStrExt,
    path::PathBuf,
    sync::Arc,
};

/// One invocation's streams, cancellation and resolved settings.
pub struct Session {
    context: Context,
    out: Stream,
    err: Stream,
    settings: Option<Settings>,
    /// This executable when the command started, which a replacement on disk
    /// does not change.
    executable: Option<PathBuf>,
}

impl Session {
    /// The settings of the invoked command.
    fn settings(&self, parsed: &Parsed) -> Result<&Settings> {
        self.settings
            .as_ref()
            .ok_or_else(|| Error::new(format!("{} takes no settings", parsed.path.join(" "))))
    }

    fn rpc(&self, parsed: &Parsed) -> Result<Rpc> {
        Ok(Rpc::new(&self.settings(parsed)?.paths.socket))
    }

    /// This executable, as services and reservations record it.
    fn executable(&self) -> Result<PathBuf> {
        self.executable
            .clone()
            .ok_or_else(|| Error::new("executable: cannot find this program"))
    }

    fn tools(&mut self) -> Result<deps::Tools> {
        let mut input = BufReader::new(std::io::stdin());
        let tools = deps::ensure(&self.context, &mut input, &mut self.err)?;
        // Checks and installations ran with the limit this process was given.
        process::raise_file_limit();
        context::prepare_service()?;
        log::start_writer()?;
        Ok(tools)
    }
}

/// Runs the command line and returns the process's exit status.
pub fn main(args: impl IntoIterator<Item = OsString>) -> i32 {
    let executable = std::env::current_exe().ok().map(without_deletion_mark);
    let mut session = Session {
        context: Context::background(),
        out: Stream::output(),
        err: Stream::errors(),
        settings: None,
        executable,
    };
    let ready = context::start()
        .and_then(|()| process::observe_children())
        .and_then(|()| cancel_on_signals(&session.context));
    if let Err(error) = ready {
        session.report(&error);
        return 1;
    }
    let args: Vec<OsString> = args.into_iter().collect();
    let result = run(&mut session, &args);
    log::flush();
    session.finish(result)
}

fn cancel_on_signals(context: &Context) -> Result<()> {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
    let mut signals = signal_hook::iterator::Signals::new([SIGINT, SIGTERM, SIGHUP])
        .map_err(|error| Error::system(&error))?;
    let context = context.clone();
    // The thread ends with the process: repeated signals stay harmless.
    std::thread::Builder::new()
        .spawn(move || {
            for _ in signals.forever() {
                context.cancel();
            }
        })
        .map(drop)
        .map_err(|error| Error::system(&error).context("start threads"))
}

/// The path of a program whose file was replaced while it was being started.
fn without_deletion_mark(path: PathBuf) -> PathBuf {
    let bytes = path.as_os_str().as_bytes();
    match bytes.strip_suffix(b" (deleted)") {
        Some(path) if cfg!(target_os = "linux") => OsStr::from_bytes(path).into(),
        _ => path,
    }
}

impl Session {
    fn finish(&mut self, result: Result<()>) -> i32 {
        let lost = match (self.out.failure(), self.err.failure()) {
            (Some(first), Some(second)) => Some(first.clone().join(second.clone())),
            (first, second) => first.or(second).cloned(),
        };
        let error = match (result, lost) {
            (Ok(()), None) => return 0,
            (Err(error), None) => {
                if let Kind::JobExit(code) = error.kind() {
                    return code;
                }
                error
            }
            (Ok(()), Some(lost)) => lost,
            (Err(error), Some(lost)) => error.join(lost),
        };
        self.report(&error);
        1
    }

    fn report(&mut self, error: &Error) {
        let prefix = if cli_deps::is_agent_mode() {
            "ERR:"
        } else {
            "[ERROR]"
        };
        let message = paths::display(error.message());
        // Nothing is left to report to when standard error itself fails.
        let _ = writeln!(self.err, "{prefix} {message}");
    }
}

fn configured_command() -> Result<Command> {
    cli_command_kit::setup(command(), Mode::from_env(), &help_options())
        .map_err(|error| Error::new(format!("configuring help: {error}")))
}

fn run(session: &mut Session, args: &[OsString]) -> Result<()> {
    let root = configured_command()?;
    let (path, rest) = args::find(&root, args);
    let parsed = args::parse(&path, rest)?;
    if parsed.is_set(args::HELP) {
        return help(session, &parsed.path);
    }
    if parsed.is_set("version") {
        return session.out.print(concat!(env!("CARGO_PKG_VERSION"), "\n"));
    }
    let names: Vec<&str> = parsed.path.iter().map(String::as_str).collect();
    let command = path[path.len() - 1];
    match names[..] {
        ["help", ..] => {
            let (topic, _) = args::find(&root, &parsed.operands);
            let topic: Vec<_> = topic[1..]
                .iter()
                .map(|command| command.get_name().to_owned())
                .collect();
            help(session, &topic)
        }
        ["skill", ..] => skill(session, &root, &parsed),
        ["completion"] => completion(session, &root, &parsed),
        // Groups run their own help; internal groups accept anything.
        ["execution"] | ["sync"] => help(session, &parsed.path),
        _ => {
            check_operands(command, &parsed)?;
            if names.len() < 2 {
                return help(session, &parsed.path);
            }
            session.settings = Some(Settings::resolve(&parsed)?);
            dispatch(session, &parsed, &names)
        }
    }
}

fn dispatch(session: &mut Session, parsed: &Parsed, names: &[&str]) -> Result<()> {
    match names {
        ["job", "exec"] => jobs::submit(session, parsed, false),
        ["job", "run"] => jobs::submit(session, parsed, true),
        ["job", "list"] => jobs::list(session, parsed),
        ["job", "status"] => jobs::status(session, parsed),
        ["job", "result"] => result::show(session, parsed),
        ["job", "cleanup"] => result::cleanup(session, parsed),
        ["job", "logs"] => jobs::logs(session, parsed),
        ["job", "cancel"] => jobs::cancel(session, parsed),
        ["worker", "list"] => jobs::workers(session, parsed),
        ["worker", "serve"] => serve_worker(session, parsed),
        ["coordinator", "serve"] => serve_coordinator(session, parsed),
        ["coordinator", action @ ("pause" | "status" | "resume")] => {
            dispatch_control(session, parsed, action)
        }
        ["service", "install"] => service::install(session, parsed),
        ["service", "upgrade"] => upgrade::run(session, parsed),
        ["execution", "run"] => {
            let store = Store::new(&session.settings(parsed)?.paths.state);
            let id = parsed.string("id").unwrap_or_default();
            execution::execute(&session.context, &store, &id)
        }
        ["sync", "serve"] => {
            let store = Store::new(&session.settings(parsed)?.paths.state);
            let id = parsed.string("id").unwrap_or_default();
            sync_receive(
                &session.context,
                &store,
                &id,
                &parsed.operands,
                Streams::inherited(),
            )
        }
        _ => Err(Error::new(format!("unknown command {:?}", names.join(" ")))),
    }
}

/// Checks the number of operands. Groups and commands without any name the
/// first one as an unknown command.
fn check_operands(command: &Command, parsed: &Parsed) -> Result<()> {
    let count = parsed.operands.len();
    let minimum = match parsed.path.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["job", "exec" | "run"] | ["sync", "serve"] => {
            if count < 1 {
                return Err(Error::new(format!(
                    "requires at least 1 arg(s), only received {count}"
                )));
            }
            return Ok(());
        }
        ["job", "status" | "result" | "logs" | "cancel" | "cleanup"] => 1,
        _ => 0,
    };
    if minimum == 1 {
        if count == 1 {
            return Ok(());
        }
        return Err(Error::new(format!("accepts 1 arg(s), received {count}")));
    }
    match parsed.operands.first() {
        None => Ok(()),
        Some(operand) => Err(Error::new(format!(
            "unknown command {:?} for {:?}",
            operand.to_string_lossy(),
            command.get_bin_name().unwrap_or(command.get_name())
        ))),
    }
}

fn help(session: &mut Session, path: &[String]) -> Result<()> {
    let path: Vec<&str> = path.iter().map(String::as_str).collect();
    let text = render_help(&command(), &path, Mode::from_env(), &help_options())
        .map_err(|error| Error::new(error.to_string()))?;
    // A failed write is kept by the stream and decides the exit status.
    let _ = session.out.print(&text);
    Ok(())
}

/// Parses an already resolved command line with clap, for commands the shared
/// kit implements.
fn matches(root: &Command, parsed: &Parsed) -> Result<cli_command_kit::clap::ArgMatches> {
    let args = std::iter::once(OsString::from(definition::NAME))
        .chain(parsed.path.iter().map(OsString::from))
        .chain(parsed.operands.iter().cloned());
    root.clone().try_get_matches_from(args).map_err(|error| {
        let text = error.to_string();
        let line = text.lines().next().unwrap_or_default();
        Error::new(line.strip_prefix("error: ").unwrap_or(line))
    })
}

fn skill(session: &mut Session, root: &Command, parsed: &Parsed) -> Result<()> {
    if parsed.path.len() == 1
        && let Some(operand) = parsed.operands.first()
    {
        return Err(Error::new(format!(
            "unknown command {:?} for \"{} skill\"",
            operand.to_string_lossy(),
            definition::NAME
        )));
    }
    let matches = matches(root, parsed)?;
    let written = write_skill(root, &matches, &help_options(), &mut session.out);
    if let Err(error) = written {
        if session.out.failure().is_some() {
            return Err(session.out.describe(&error).context("writing the skill"));
        }
        return Err(Error::new(error.to_string()));
    }
    Ok(())
}

fn completion(session: &mut Session, root: &Command, parsed: &Parsed) -> Result<()> {
    let shell = parsed.operands.first().and_then(|shell| shell.to_str());
    let supported = ["bash", "elvish", "fish", "powershell", "zsh"];
    let Some(shell) = shell.filter(|shell| supported.contains(shell)) else {
        return help(session, &parsed.path);
    };
    if let Some(extra) = parsed.operands.get(1) {
        return Err(Error::new(format!(
            "unknown command {:?} for \"{} completion {shell}\"",
            extra.to_string_lossy(),
            definition::NAME
        )));
    }
    let matches = matches(root, parsed)?;
    write_completion(root, &matches, &mut session.out)
        .map(drop)
        .map_err(|error| session.out.describe(&error))
}

fn serve_worker(session: &mut Session, parsed: &Parsed) -> Result<()> {
    if session.settings(parsed)?.slots < 1 {
        return Err(Error::new("slots must be positive"));
    }
    let tools = session.tools()?;
    let binary = session.executable()?;
    let settings = session.settings(parsed)?;
    let mut worker = Worker::new(
        Store::new(&settings.paths.state),
        settings.paths.cache.clone(),
        binary,
        settings.slots,
    );
    worker.rsync = tools.rsync.to_string_lossy().into_owned();
    worker.retention = settings.retention;
    worker.search = tools.search;
    if let Some(socket) = &settings.config.worker.docker_socket {
        worker.enable_docker(
            &session.context,
            crate::job::config::resolve_config_path(socket, &settings.paths.config)?,
        )?;
    }
    worker::serve(&session.context, &settings.paths.socket, &Arc::new(worker))
}

fn serve_coordinator(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let settings = session.settings(parsed)?;
    settings.retention.validate()?;
    if settings.config.workers.is_empty() {
        return Err(Error::new(format!(
            "configure at least one worker in {}",
            settings.paths.config.display()
        )));
    }
    let tools = session.tools()?;
    let binary = session.executable()?;
    let settings = session.settings(parsed)?;
    let coordinator = Arc::new(Coordinator::new(
        &settings.paths,
        &settings.config,
        binary,
        settings.retention,
        tools.search,
    ));
    let result = coordinator::serve(&session.context, &settings.paths.socket, &coordinator);
    coordinator.close();
    result
}

fn dispatch_control(session: &mut Session, parsed: &Parsed, action: &str) -> Result<()> {
    use crate::job::{coordinator::DispatchStatus, model::POLL_INTERVAL};
    use hyper::Method;

    let rpc = session.rpc(parsed)?;
    let mut status: DispatchStatus = if action == "status" {
        rpc.get(&session.context, "/dispatch")?
    } else {
        rpc.call(
            &session.context,
            Method::POST,
            &format!("/dispatch/{action}"),
            None::<&()>,
        )?
    };
    if parsed.is_set("wait") {
        while !status.ready {
            if !status.paused {
                return Err(Error::new(
                    "dispatch resumed while waiting for restart readiness",
                ));
            }
            context::block_on(async {
                session.context.run(tokio::time::sleep(POLL_INTERVAL)).await
            })?;
            status = rpc.get(&session.context, "/dispatch")?;
        }
    }
    if cli_deps::is_agent_mode() {
        return output::print_json(&mut session.out, &status);
    }
    let dispatch = if status.paused { "paused" } else { "open" };
    let ready = if status.ready { "yes" } else { "no" };
    session.out.print(&format!(
        "Dispatch: {dispatch}\nIn-flight dispatches: {}\nReady to restart: {ready}\n",
        status.in_flight
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replaced_executable_keeps_its_path() {
        let path = |text: &str| without_deletion_mark(text.into());
        assert_eq!(path("/bin/relay-jobs"), PathBuf::from("/bin/relay-jobs"));
        if cfg!(target_os = "linux") {
            assert_eq!(
                path("/bin/relay-jobs (deleted)"),
                PathBuf::from("/bin/relay-jobs")
            );
        }
    }
}
