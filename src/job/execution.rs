//! The supervisor that runs one prepared command exactly once.

use super::{
    artifacts, backend, docker,
    model::{
        CANCELED, CANCELED_EXIT, CANCELING, FAILED, INFRASTRUCTURE_EXIT, RUNNING, Record, STARTING,
        SUCCEEDED, elapsed_ms, valid_id,
    },
    store::{Lock, Store},
};
use crate::{
    context::Context,
    error::{Error, Kind, Result},
    paths,
};
use std::{
    ffi::{OsStr, OsString},
    fs::OpenOptions,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

pub fn execute(context: &Context, store: &Store, id: &str) -> Result<()> {
    if !valid_id(id) {
        return Err(Error::new("invalid job ID"));
    }
    // Held until every other lock is released, so stopping can wait for full cleanup.
    let _supervisor = Lock::try_acquire(&store.path(id, "execution.lock"))?;
    let lock = store.record_lock(id)?;
    let mut record = store.get(id)?;
    if record.state != STARTING {
        return Ok(());
    }
    let _workspace = store.workspace_lock(&record.request.source)?;
    mark_started(&store.path(id, "started"))?;
    record.state = RUNNING.into();
    store.put(&record)?;
    drop(lock);
    let start = Instant::now();
    let (code, failure) = if let Some(image) = &record.request.spec.docker_image {
        let result = docker::run(context, store, &record, image);
        // Cancellation can interrupt Docker cleanup. Leave the receipt
        // nonterminal so the worker reconciles it after this supervisor exits.
        context.check()?;
        match result {
            Ok(code) => (code, None),
            Err(error) => infrastructure_failure(error),
        }
    } else {
        #[cfg(target_os = "linux")]
        let _annotation = super::workload::Published::for_process(&record, std::process::id());
        backend::run_command(context, store, &record)
    };
    let elapsed = start.elapsed();
    let outputs = if failure.is_none() && context.error().is_none() {
        artifacts::capture(context, store, &record)
    } else {
        Vec::new()
    };
    let _lock = store.record_lock(id)?;
    let mut current = store.get(id)?;
    if current.state == CANCELING || context.error().is_some() {
        current.finish(CANCELED, CANCELED_EXIT);
    } else {
        if failure.is_none() {
            current.timings.execution_ms = Some(elapsed_ms(elapsed));
        }
        current.artifacts = outputs;
        current.finish(if code == 0 { SUCCEEDED } else { FAILED }, code);
    }
    if let Some(failure) = failure {
        current.error = failure.message().to_owned();
    }
    store.put(&current)
}

/// Creates the marker that survives crashes and forgotten native units: this ID
/// can never execute twice.
fn mark_started(path: &Path) -> Result<()> {
    let marker = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| Error::path("open", path, &error))?;
    marker
        .sync_all()
        .map_err(|error| Error::path("sync", path, &error))
}

/// A command ready to start: its directory and the program to run.
#[derive(Debug)]
pub struct Prepared {
    pub directory: PathBuf,
    /// The program as the command sees its own name.
    pub program: OsString,
}

impl Prepared {
    /// The program's location, whatever the supervisor's working directory.
    pub fn executable(&self) -> PathBuf {
        self.directory.join(&self.program)
    }
}

pub fn prepare_command(record: &Record) -> Result<Prepared> {
    let (_, directory) = workspace_directory(record)?;
    let spec = &record.request.spec;
    let search = spec
        .env
        .get("PATH")
        .map(OsString::from)
        .unwrap_or_else(paths::search_path);
    let program = resolve_executable(OsStr::new(&spec.command[0]), &directory, &search)?;
    Ok(Prepared { directory, program })
}

pub(super) fn workspace_directory(record: &Record) -> Result<(PathBuf, PathBuf)> {
    let workspace = Path::new(&record.workspace);
    let directory =
        paths::resolve_symlinks(&paths::clean(&workspace.join(&record.request.spec.cwd)))?;
    let root = paths::resolve_symlinks(workspace)?;
    if !directory.starts_with(&root) {
        return Err(Error::new("cwd escapes workspace"));
    }
    Ok((root, directory))
}

/// Resolves a program with the job's own directory and search path rather than
/// the supervisor's.
pub fn resolve_executable(name: &OsStr, directory: &Path, search: &OsStr) -> Result<OsString> {
    if name.as_encoded_bytes().contains(&b'/') {
        return Ok(name.to_owned());
    }
    let mut denied = None;
    // An empty search path has no entries, unlike an empty entry within one.
    let entries = std::env::split_paths(search).filter(|_| !search.is_empty());
    for base in entries {
        let candidate = paths::clean(&directory.join(base).join(name));
        match paths::look_path(candidate.as_os_str(), OsStr::new("")) {
            Ok(path) => return Ok(path.into_os_string()),
            Err(error) if error.is(Kind::PermissionDenied) => denied = Some(error),
            Err(_) => {}
        }
    }
    Err(denied.unwrap_or_else(|| {
        Error::new(format!(
            "exec: {:?}: executable file not found in $PATH",
            name.to_string_lossy()
        ))
    }))
}

/// A command that never ran, or whose supervision failed.
pub fn infrastructure_failure(error: Error) -> (i32, Option<Error>) {
    (INFRASTRUCTURE_EXIT, Some(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn programs_resolve_in_the_job_environment() {
        let dir = tempfile::tempdir().unwrap();
        let tools = dir.path().join("tools");
        fs::create_dir(&tools).unwrap();
        let tool = tools.join("custom");
        fs::write(&tool, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755)).unwrap();
        let find =
            |search: &str| resolve_executable(OsStr::new("custom"), dir.path(), OsStr::new(search));
        assert_eq!(find("tools").unwrap(), tool.as_os_str());
        assert_eq!(find(tools.to_str().unwrap()).unwrap(), tool.as_os_str());
        assert_eq!(
            find("").unwrap_err().message(),
            "exec: \"custom\": executable file not found in $PATH"
        );
        assert_eq!(
            resolve_executable(OsStr::new("./tool"), dir.path(), OsStr::new("")).unwrap(),
            OsStr::new("./tool")
        );
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(find("tools").unwrap_err().is(Kind::PermissionDenied));
        let prepared = Prepared {
            directory: "/dir".into(),
            program: "./tool".into(),
        };
        assert_eq!(prepared.executable(), Path::new("/dir/./tool"));
    }
}
