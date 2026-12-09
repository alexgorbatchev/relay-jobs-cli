//! Lifecycle of one container on a worker's explicitly configured local engine.

use super::{
    execution::workspace_directory,
    model::{Record, new_id},
    store::Store,
};
use crate::{
    context::{Context, block_on},
    deps,
    error::{Error, Kind, Result},
    json::{self, Shape, Shaped},
    process::{self, Capture},
};
use serde::{Deserialize, Serialize};
use std::{
    ffi::{OsStr, OsString},
    fs::{File, OpenOptions},
    os::unix::{fs::OpenOptionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const LABEL: &str = "io.relay-jobs.execution";
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(super) struct Engine {
    pub executable: PathBuf,
    pub socket: PathBuf,
}

#[derive(Deserialize, Serialize)]
struct Container {
    executable: PathBuf,
    socket: PathBuf,
    token: String,
    daemon: String,
    id: String,
}

impl Shaped for Container {
    const SHAPE: Shape = Shape::Object(&[
        ("executable", Shape::Leaf),
        ("socket", Shape::Leaf),
        ("token", Shape::Leaf),
        ("daemon", Shape::Leaf),
        ("id", Shape::Leaf),
    ]);
}

pub(super) fn configure(context: &Context, search: &OsStr, socket: PathBuf) -> Result<Engine> {
    if !cfg!(target_os = "linux") {
        return Err(Error::new("worker.docker_socket requires Linux"));
    }
    if !socket.is_absolute() {
        return Err(Error::new("Docker socket path must be absolute"));
    }
    let executable = deps::docker(context, search)?;
    Ok(Engine { executable, socket })
}

pub(super) fn reserve(store: &Store, id: &str, engine: &Engine) -> Result<()> {
    let container = Container {
        executable: engine.executable.clone(),
        socket: engine.socket.clone(),
        token: new_id(),
        daemon: String::new(),
        id: String::new(),
    };
    json::write_file(&store.path(id, "docker.json"), &container)
}

impl Container {
    fn command(&self, store: &Store) -> Command {
        let mut endpoint = OsString::from("unix://");
        endpoint.push(&self.socket);
        let mut command = Command::new(&self.executable);
        // Job and user Docker settings must not redirect lifecycle operations,
        // inject proxy variables, or change this client's API negotiation.
        command
            .env_clear()
            .arg("--config")
            .arg(store.dir.join("docker-client"))
            .arg("--host")
            .arg(endpoint)
            .stdin(Stdio::null());
        command
    }

    fn output(
        &self,
        context: &Context,
        store: &Store,
        args: &[impl AsRef<OsStr>],
        action: &str,
    ) -> Result<String> {
        let probe = context.timeout(CONTROL_TIMEOUT);
        let mut command = self.command(store);
        command.args(args);
        let output = process::captured(
            &probe,
            command,
            self.executable.as_os_str(),
            Capture::Combined,
        );
        output.result.as_ref().map_err(|error| {
            Error::new(format!(
                "Docker {action}: {error}: {}",
                output.text().trim()
            ))
        })?;
        Ok(output.text())
    }

    fn engine_info(&self, context: &Context, store: &Store) -> Result<(String, bool)> {
        let info = self.output(
            context,
            store,
            &[
                "info",
                "--format",
                "{{.ID}} {{.OSType}} {{json .SecurityOptions}}",
            ],
            "engine check",
        )?;
        let (id, info) = info.trim().split_once(' ').unwrap_or_default();
        let (os, security) = info.split_once(' ').unwrap_or_default();
        if id.is_empty() || os != "linux" {
            return Err(Error::new(
                "Docker endpoint did not identify a Linux engine",
            ));
        }
        Ok((id.to_owned(), security.contains("\"name=rootless\"")))
    }

    fn check_engine(&self, context: &Context, store: &Store) -> Result<()> {
        if self.engine_info(context, store)?.0 != self.daemon {
            return Err(Error::new("Docker endpoint identifies a different engine"));
        }
        Ok(())
    }

    fn containers(&self, context: &Context, store: &Store) -> Result<Vec<String>> {
        let filter = format!("label={LABEL}={}", self.token);
        let listed = self.output(
            context,
            store,
            &[
                "container",
                "ls",
                "--all",
                "--no-trunc",
                "--filter",
                &filter,
                "--format",
                "{{.ID}}",
            ],
            "find owned containers",
        )?;
        let mut ids = Vec::new();
        for id in listed.lines() {
            if !valid_container_id(id) || (!self.id.is_empty() && self.id != id) {
                return Err(Error::new(
                    "Docker returned an unexpected container identity",
                ));
            }
            ids.push(id.to_owned());
        }
        Ok(ids)
    }

    fn remove(&self, context: &Context, store: &Store) -> Result<()> {
        self.check_engine(context, store)?;
        let mut failure = None;
        for id in self.containers(context, store)? {
            // Use an immutable ID. Force removal fences an in-flight start as
            // well as stopping a container that has already started.
            if let Err(error) = self.output(
                context,
                store,
                &["container", "rm", "--force", "--volumes", &id],
                "remove",
            ) {
                failure = Some(error);
            }
        }
        let remaining = self.containers(context, store)?;
        self.check_engine(context, store)?;
        if !remaining.is_empty() {
            return Err(
                failure.unwrap_or_else(|| Error::new("owned Docker container still exists"))
            );
        }
        Ok(())
    }
}

pub(super) fn cleanup(context: &Context, store: &Store, id: &str) -> Result<()> {
    let container: Container = json::read_file(&store.path(id, "docker.json"))?;
    if !container.daemon.is_empty() {
        container.remove(context, store)?;
    }
    Ok(())
}

/// A create reply can be lost before any start is authorized. Check late
/// creates during maintenance too: they can leave stopped objects only.
pub(super) fn cleanup_late_create(context: &Context, store: &Store, id: &str) -> Result<()> {
    match json::read_file::<Container>(&store.path(id, "docker.json")) {
        Ok(container) if !container.daemon.is_empty() && container.id.is_empty() => {
            container.remove(context, store)
        }
        Ok(_) => Ok(()),
        Err(error) if error.is(Kind::NotFound) => Ok(()),
        Err(error) => Err(error),
    }
}

fn valid_container_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| matches!(b, b'a'..=b'f' | b'0'..=b'9'))
}

pub(super) fn run(context: &Context, store: &Store, record: &Record, image: &str) -> Result<i32> {
    let path = store.path(record.id(), "docker.json");
    let mut container: Container = json::read_file(&path)?;
    let result = run_container(context, store, record, image, &path, &mut container);
    // A canceled or killed supervisor leaves cleanup to the worker. A live
    // supervisor retains its workspace lock and exit result while retrying.
    while !container.daemon.is_empty() {
        context.check()?;
        match container.remove(context, store) {
            Ok(()) => break,
            Err(error) => {
                crate::log::warn(
                    "managed Docker cleanup pending",
                    &[("error", error.message())],
                );
                context.sleep(RETRY);
            }
        }
    }
    result
}

fn run_container(
    context: &Context,
    store: &Store,
    record: &Record,
    image: &str,
    path: &Path,
    container: &mut Container,
) -> Result<i32> {
    let (root, directory) = workspace_directory(record)?;
    let relative = directory
        .strip_prefix(&root)
        .map_err(|_| Error::new("cwd escapes workspace"))?;
    let directory = Path::new("/workspace").join(relative);
    let spec = &record.request.spec;
    let (daemon, rootless) = container.engine_info(context, store)?;
    container.daemon = daemon;
    json::write_file(path, container)?;

    let mount = format!(
        "type=bind,\"source={}\",target=/workspace",
        root.display().to_string().replace('"', "\"\"")
    );
    let user = if rootless {
        "0:0".to_owned()
    } else {
        format!(
            "{}:{}",
            rustix::process::geteuid(),
            rustix::process::getegid()
        )
    };
    let mut args = process::arguments([
        "container",
        "create",
        "--pull=never",
        "--restart=no",
        "--no-healthcheck",
        "--label",
        &format!("{LABEL}={}", container.token),
        "--mount",
        &mount,
        "--user",
        &user,
        "--workdir",
    ]);
    args.push(directory.into());
    args.extend(process::arguments(["--entrypoint", &spec.command[0]]));
    for (key, value) in &spec.env {
        args.extend(process::arguments(["--env", &format!("{key}={value}")]));
    }
    args.push(image.into());
    args.extend(process::arguments(&spec.command[1..]));
    let created = container.output(context, store, &args, "create")?;
    let id = created.trim();
    if !valid_container_id(id) || container.containers(context, store)? != [id] {
        return Err(Error::new(
            "Docker create did not confirm the owned container",
        ));
    }
    container.check_engine(context, store)?;
    container.id = id.to_owned();
    json::write_file(path, container)?;

    attach(context, store, record, container)?;
    let state = container.output(
        context,
        store,
        &[
            "container",
            "inspect",
            "--format",
            "{{.State.Status}} {{.State.ExitCode}}",
            &container.id,
        ],
        "read exit status",
    )?;
    let (status, code) = state.trim().split_once(' ').unwrap_or_default();
    if status != "exited" {
        return Err(Error::new("Docker attach ended without a container exit"));
    }
    code.parse()
        .map_err(|_| Error::new("Docker returned an invalid exit code"))
}

fn attach(context: &Context, store: &Store, record: &Record, container: &Container) -> Result<()> {
    let stream = |name| -> Result<File> {
        let path = store.path(record.id(), name);
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|error| Error::path("open", &path, &error))
    };
    let out = stream("stdout")?;
    let err = stream("stderr")?;
    let clone = |file: &File| file.try_clone().map_err(|error| Error::system(&error));
    let mut command = container.command(store);
    command
        .args(["container", "start", "--attach", &container.id])
        .stdout(clone(&out)?)
        .stderr(clone(&err)?);
    context.check()?;
    let mut child = process::spawn(&mut command, container.executable.as_os_str())
        .map_err(|error| process::start_error(container.executable.as_os_str(), &error))?;
    let result = block_on(async {
        match context.run(child.wait()).await {
            Ok(status) => status.map_err(|error| Error::system(&error)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait().await;
                Err(error)
            }
        }
    });
    for file in [&out, &err] {
        file.sync_all().map_err(|error| Error::system(&error))?;
    }
    let status = result?;
    if status.signal().is_some() {
        return Err(Error::exit(status).context("Docker client interrupted"));
    }
    Ok(())
}
