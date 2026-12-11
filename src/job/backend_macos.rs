//! Execution under launchd: the supervisor and its command are separate jobs.

use super::{
    execution::{infrastructure_failure, prepare_command},
    model::{CANCELED_EXIT, POLL_INTERVAL, Record},
    store::{Lock, Store},
};
use crate::{
    context::Context,
    error::{Error, Kind, Result},
    launchd, paths,
    process::Output,
};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{File, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::Duration,
};

const STOP_LIMIT: Duration = Duration::from_secs(15);
const INSPECT_INTERVAL: Duration = Duration::from_millis(50);

pub fn unit(id: &str) -> String {
    format!("com.relay-jobs.task.{id}")
}

pub fn command_unit(id: &str) -> String {
    format!("{}.command", unit(id))
}

fn text(path: impl AsRef<OsStr>) -> String {
    path.as_ref().to_string_lossy().into_owned()
}

pub fn start_execution(
    context: &Context,
    binary: &Path,
    store: &Store,
    id: &str,
    search: &OsStr,
) -> Output {
    let started = || -> Result<Vec<u8>> {
        paths::look_path(binary.as_os_str(), search)?;
        let path = store.path(id, "execution.plist");
        let home = std::env::var_os("HOME").unwrap_or_default();
        let spec = launchd::Spec {
            label: unit(id),
            arguments: vec![
                text(binary),
                "execution".into(),
                "run".into(),
                "--state".into(),
                text(&store.dir),
                "--id".into(),
                id.into(),
            ],
            environment: BTreeMap::from([
                ("PATH".into(), text(search)),
                ("HOME".into(), text(home)),
            ]),
            stdout: text(store.path(id, "execution.stdout")),
            stderr: text(store.path(id, "execution.stderr")),
            ..launchd::Spec::default()
        };
        launchd::write(context, &path, &spec)?;
        let (data, result) = launchd::start(context, &path);
        result.map(|()| data)
    };
    match started() {
        Ok(data) => Output {
            data,
            result: Ok(()),
        },
        Err(error) => Output {
            data: Vec::new(),
            result: Err(error),
        },
    }
}

pub fn execution_active(context: &Context, _: &Store, id: &str, _: &OsStr) -> Result<bool> {
    Ok(launchd::inspect(context, &unit(id))?.active)
}

/// Stops the command of a killed supervisor, which runs independently of it.
/// Call it only after the supervisor was found missing while the job lock was
/// held: an earlier answer can predate the supervisor's start.
pub fn reap_execution(context: &Context, _: &Store, id: &str) -> Result<()> {
    launchd::stop(context, &command_unit(id)).1
}

pub fn stop_execution(context: &Context, store: &Store, id: &str, _: &OsStr) -> Output {
    let (mut data, supervisor) = launchd::stop(context, &unit(id));
    // Stop the creator first so it cannot submit a command after this cleanup.
    let (command_data, command) = launchd::stop(context, &command_unit(id));
    data.extend(command_data);
    let result = match (supervisor, command) {
        (Err(first), Err(second)) => Err(first.join(second)),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => await_supervisor_exit(context, store, id),
    };
    Output { data, result }
}

/// Waits for a supervisor to exit. Bootout returns while the signaled supervisor
/// may still hold the workspace; its execution lock is released only after the
/// workspace lock and the final receipt.
fn await_supervisor_exit(context: &Context, store: &Store, id: &str) -> Result<()> {
    loop {
        match Lock::try_acquire(&store.path(id, "execution.lock")) {
            Ok(_) => return Ok(()),
            Err(error) if !error.is(Kind::LockBusy) => return Err(error),
            Err(_) => {}
        }
        if !context.sleep(POLL_INTERVAL) {
            let cause = context.error().unwrap_or_else(Error::canceled);
            return Err(cause.context("execution supervisor still exiting"));
        }
    }
}

pub fn finish_execution(context: &Context, store: &Store, id: &str) -> Result<()> {
    stop_execution(context, store, id, OsStr::new("")).result
}

pub fn run_command(context: &Context, store: &Store, record: &Record) -> (i32, Option<Error>) {
    let spec = match command_spec(store, record) {
        Ok(spec) => spec,
        Err(error) => return infrastructure_failure(error),
    };
    let mut outcome = match start_and_wait(context, store, record, &spec) {
        Ok(code) => (code, None),
        Err(error) if context.error().is_some() => (CANCELED_EXIT, Some(error)),
        Err(error) => infrastructure_failure(error),
    };
    let cleanup = Context::background().timeout(STOP_LIMIT);
    let stopped = launchd::stop(&cleanup, &spec.label).1;
    let synced = ["stdout", "stderr"].map(|name| sync_stream(store, record, name));
    for error in [stopped].into_iter().chain(synced).filter_map(Result::err) {
        outcome = infrastructure_failure(match outcome.1.take() {
            Some(first) => first.join(error),
            None => error,
        });
    }
    outcome
}

fn command_spec(store: &Store, record: &Record) -> Result<launchd::Spec> {
    let prepared = prepare_command(record)?;
    let program = paths::clean(&prepared.executable());
    paths::look_path(program.as_os_str(), OsStr::new(""))?;
    let mut environment: BTreeMap<String, String> = std::env::vars_os()
        .map(|(key, value)| (text(key), text(value)))
        .collect();
    let spec = &record.request.spec;
    environment.extend(spec.env.clone());
    for name in ["stdout", "stderr"] {
        let path = store.path(record.id(), name);
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|error| Error::path("open", &path, &error))?;
    }
    let mut arguments = vec![text(program)];
    arguments.extend_from_slice(&spec.command[1..]);
    Ok(launchd::Spec {
        label: command_unit(record.id()),
        arguments,
        directory: text(&prepared.directory),
        environment,
        stdout: text(store.path(record.id(), "stdout")),
        stderr: text(store.path(record.id(), "stderr")),
    })
}

fn start_and_wait(
    context: &Context,
    store: &Store,
    record: &Record,
    spec: &launchd::Spec,
) -> Result<i32> {
    let path = store.path(record.id(), "command.plist");
    launchd::write(context, &path, spec)?;
    launchd::start(context, &path).1?;
    let mut annotation = None;
    let mut published_for = None;
    loop {
        let state = launchd::inspect(context, &spec.label)?;
        if !state.exists {
            return Err(Error::new("command job disappeared without an exit status"));
        }
        if !state.active
            && let Some(code) = state.exit_code
        {
            return Ok(code);
        }
        if let Some(pid) = state.pid
            && published_for != Some(pid)
        {
            drop(annotation.take());
            annotation = super::workload::Published::for_process(record, pid);
            published_for = Some(pid);
        }
        if !context.sleep(INSPECT_INTERVAL) {
            return Err(context.error().unwrap_or_else(Error::canceled));
        }
    }
}

fn sync_stream(store: &Store, record: &Record, name: &str) -> Result<()> {
    let path = store.path(record.id(), name);
    let file: File = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|error| Error::path("open", &path, &error))?;
    file.sync_all()
        .map_err(|error| Error::path("sync", &path, &error))
}
