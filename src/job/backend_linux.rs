//! Execution under the systemd user manager.

use super::{
    execution::{infrastructure_failure, prepare_command},
    model::Record,
    store::Store,
};
use crate::{
    context::{Context, block_on},
    error::{Error, Result},
    process::{self, Capture, Output},
};
use std::{
    ffi::{OsStr, OsString},
    fs::{File, OpenOptions},
    os::unix::{fs::OpenOptionsExt, process::ExitStatusExt},
    path::Path,
    process::{ExitStatus, Stdio},
    time::Duration,
};

/// How long a canceled command may take to exit after SIGTERM.
const WAIT_DELAY: Duration = Duration::from_secs(5);

pub fn unit(id: &str) -> String {
    format!("relay-jobs-task-{id}.service")
}

/// Runs a command in its own process group and reports its exit code, with a
/// failure when it could not be run or supervised. Every descendant still in
/// the group is killed before the workspace is released.
pub fn run_command(context: &Context, store: &Store, record: &Record) -> (i32, Option<Error>) {
    let streams = create_stream(store, record, "stdout")
        .and_then(|out| Ok((out, create_stream(store, record, "stderr")?)));
    let (out, err) = match streams {
        Ok(streams) => streams,
        Err(error) => return infrastructure_failure(error),
    };
    let result = start_and_wait(context, record, &out, &err);
    for stream in [&out, &err] {
        if let Err(error) = stream.sync_all() {
            return infrastructure_failure(Error::system(&error));
        }
    }
    match result {
        Err(error) => infrastructure_failure(error),
        Ok(status) if status.success() => match context.error() {
            // A command that exits cleanly on SIGTERM was still interrupted.
            Some(error) => infrastructure_failure(error),
            None => (0, None),
        },
        Ok(status) => {
            let signaled = 128 + status.signal().unwrap_or_default();
            (status.code().unwrap_or(signaled), None)
        }
    }
}

fn create_stream(store: &Store, record: &Record, name: &str) -> Result<File> {
    let path = store.path(record.id(), name);
    OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)
        .map_err(|error| Error::path("open", &path, &error))
}

fn start_and_wait(
    context: &Context,
    record: &Record,
    out: &File,
    err: &File,
) -> Result<ExitStatus> {
    let prepared = prepare_command(record)?;
    context.check()?;
    let stream = |file: &File| -> Result<Stdio> {
        Ok(file
            .try_clone()
            .map_err(|error| Error::system(&error))?
            .into())
    };
    let spec = &record.request.spec;
    // A relative program is relative to the directory the command starts in.
    let mut command = tokio::process::Command::new(&prepared.program);
    command
        .args(&spec.command[1..])
        .current_dir(&prepared.directory)
        .envs(&spec.env)
        .stdin(Stdio::null())
        .stdout(stream(out)?)
        .stderr(stream(err)?)
        .process_group(0);
    block_on(async {
        let mut child = process::spawn(&mut command, &prepared.program)
            .map_err(|error| Error::path("fork/exec", Path::new(&prepared.program), &error))?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw);
        let status = match context.run(child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                signal(group, rustix::process::Signal::TERM);
                match tokio::time::timeout(WAIT_DELAY, child.wait()).await {
                    Ok(status) => status,
                    Err(_) => {
                        // It may exit on its own meanwhile; only its status matters.
                        let _ = child.start_kill();
                        child.wait().await
                    }
                }
            }
        };
        signal(group, rustix::process::Signal::KILL);
        status.map_err(|error| Error::system(&error))
    })
}

fn signal(group: Option<rustix::process::Pid>, signal: rustix::process::Signal) {
    if let Some(group) = group {
        // A group without members is already gone.
        let _ = rustix::process::kill_process_group(group, signal);
    }
}

pub fn start_execution(
    context: &Context,
    binary: &Path,
    store: &Store,
    id: &str,
    search: &OsStr,
) -> Output {
    let joined = |prefix: &str, value: &OsStr| {
        let mut text = OsString::from(prefix);
        text.push(value);
        text
    };
    let args = [
        "--user".into(),
        "--quiet".into(),
        "--collect".into(),
        "--expand-environment=no".into(),
        "--service-type=exec".into(),
        OsString::from(format!("--unit={}", unit(id))),
        joined("--setenv=PATH=", search),
        "--property=TimeoutStopSec=5s".into(),
        "--property=KillMode=control-group".into(),
        binary.into(),
        "execution".into(),
        "run".into(),
        "--state".into(),
        store.dir.clone().into(),
        "--id".into(),
        id.into(),
    ];
    process::output(context, "systemd-run", &args, search, Capture::Combined)
}

pub fn execution_active(context: &Context, _: &Store, id: &str, search: &OsStr) -> Result<bool> {
    let unit = unit(id);
    let args = [
        "--user",
        "show",
        &unit,
        "--property=ActiveState",
        "--property=LoadState",
    ];
    let output = process::output(context, "systemctl", &args, search, Capture::Stdout);
    let text = output.text();
    output.result?;
    Ok(["active", "activating", "deactivating"]
        .iter()
        .any(|state| text.contains(&format!("ActiveState={state}\n"))))
}

/// systemd stops the command with its unit's control group.
pub fn reap_execution(_: &Context, _: &Store, _: &str) -> Result<()> {
    Ok(())
}

pub fn stop_execution(context: &Context, _: &Store, id: &str, search: &OsStr) -> Output {
    let unit = unit(id);
    let args = ["--user", "stop", &unit];
    process::output(context, "systemctl", &args, search, Capture::Combined)
}

pub fn finish_execution(_: &Context, _: &Store, _: &str) -> Result<()> {
    Ok(())
}
