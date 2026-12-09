//! Automatic cleanup of collected output and idle workspaces.

use super::{
    coordinator::Coordinator,
    logs::expired,
    model::{new_id, valid_id, workspace_key},
    server::{Service, serve},
    worker::Worker,
};
use crate::{
    context::{Context, block_on, blocking, runtime},
    duration::Span,
    error::{Error, Kind, Result},
    log, paths,
    timestamp::Timestamp,
};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

/// What one cleanup pass removed, and why any of it failed.
#[derive(Debug, Default)]
pub struct Cleanup {
    pub logs: usize,
    pub workspaces: usize,
    failures: usize,
    first: Option<Error>,
}

impl Cleanup {
    fn fail(&mut self, error: Error) {
        self.failures += 1;
        self.first.get_or_insert(error);
    }

    fn add(&mut self, other: Self) {
        self.logs += other.logs;
        self.workspaces += other.workspaces;
        if let Err(error) = other.outcome() {
            self.fail(error);
        }
    }

    pub fn outcome(&self) -> Result<()> {
        let Some(first) = &self.first else {
            return Ok(());
        };
        // The pass was interrupted rather than unsuccessful.
        if first.is(Kind::Canceled) && self.failures == 1 {
            return Err(first.clone());
        }
        Err(first
            .clone()
            .map(|why| format!("{} cleanup failures; first: {why}", self.failures)))
    }

    fn interrupted(mut self, error: Error) -> Self {
        self.failures = 1;
        self.first = Some(error);
        self
    }
}

/// One cleanup pass.
pub type Cleaner = Arc<dyn Fn(&Context, Timestamp) -> Cleanup + Send + Sync>;

/// Serves until the context ends, cleaning up at startup and then regularly.
pub fn serve_maintained(
    context: &Context,
    socket: &Path,
    interval: Span,
    service: &Service,
    start: impl FnOnce() -> Result<()>,
    cleanup: Cleaner,
) -> Result<()> {
    let context = context.child();
    let mut maintenance = None;
    let result = serve(&context, socket, service, || {
        start()?;
        maintenance = Some(runtime().spawn(maintain(context.clone(), interval, cleanup)));
        Ok(())
    });
    // Maintenance ends with the service, whatever stopped it.
    context.cancel();
    if let Some(maintenance) = maintenance {
        // A pass that panicked has been reported and concerns no job.
        let _ = block_on(maintenance);
    }
    result
}

async fn maintain(context: Context, interval: Span, cleanup: Cleaner) {
    loop {
        let (pass, pass_context) = (cleanup.clone(), context.clone());
        let result = blocking(move || pass(&pass_context, Timestamp::utc())).await;
        if let Err(error) = result.outcome()
            && context.error().is_none()
        {
            log::error("retention cleanup", &[("error", error.message())]);
        }
        if result.logs > 0 || result.workspaces > 0 {
            log::info(
                "retention cleanup",
                &[
                    ("logs", &result.logs.to_string()),
                    ("workspaces", &result.workspaces.to_string()),
                ],
            );
        }
        let pause = tokio::time::sleep(interval.to_std());
        if context.run(pause).await.is_err() {
            return;
        }
    }
}

impl Coordinator {
    pub fn cleanup(self: &Arc<Self>, context: &Context, now: Timestamp) -> Cleanup {
        let mut result = Cleanup::default();
        let records = match self.store.list() {
            Ok(records) => records,
            Err(error) => return result.interrupted(error),
        };
        for record in records {
            if let Some(error) = context.error() {
                return result.interrupted(error);
            }
            if !record.terminal() {
                continue;
            }
            let id = record.id();
            if let Err(error) = block_on(self.acknowledge_logs(context, &record)) {
                result.fail(error.context(format!("acknowledge {id}")));
            }
            match self.store.expire_logs(id, now, self.retention.logs, false) {
                Ok(removed) => result.logs += usize::from(removed),
                Err(error) => result.fail(error.context(format!("expire {id}"))),
            }
        }
        let local = self.local.cleanup(context, now);
        result.add(local);
        result
    }
}

impl Worker {
    pub fn cleanup(&self, context: &Context, now: Timestamp) -> Cleanup {
        let mut result = Cleanup::default();
        let records = match self.store.list() {
            Ok(records) => records,
            Err(error) => return result.interrupted(error),
        };
        for record in records {
            if let Some(error) = context.error() {
                return result.interrupted(error);
            }
            let id = record.id();
            if !record.terminal() {
                if let Err(error) = self.status(context, id) {
                    result.fail(error.context(format!("reconcile {id}")));
                }
                continue;
            }
            if record.request.spec.docker_image.is_some()
                && let Err(error) = super::docker::cleanup_late_create(
                    &context.timeout(self.probe_timeout),
                    &self.store,
                    id,
                )
            {
                result.fail(error.context(format!("reconcile late Docker create {id}")));
            }
            if !record.logs_collected || !expired(record.updated, now, self.retention.logs) {
                continue;
            }
            let _guard = match self.store.workspace_lock(&record.request.source) {
                Ok(guard) => guard,
                Err(error) if error.is(Kind::LockBusy) => continue,
                Err(error) => {
                    result.fail(error);
                    continue;
                }
            };
            match self.store.expire_logs(id, now, self.retention.logs, true) {
                Ok(removed) => result.logs += usize::from(removed),
                Err(error) => result.fail(error.context(format!("expire {id}"))),
            }
        }
        if !self.local && self.retention.workspaces.is_positive() {
            let (removed, outcome) = self.clean_workspaces(context, now);
            result.workspaces = removed;
            if let Err(error) = outcome {
                result.fail(error);
            }
        }
        result
    }

    /// Removes idle workspaces this worker tracks. Anything else in the cache
    /// is left alone.
    pub fn clean_workspaces(&self, context: &Context, now: Timestamp) -> (usize, Result<()>) {
        let root = paths::join(&self.cache, "workspaces");
        match fs::metadata(&root) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return (0, Ok(())),
            Err(error) => return (0, Err(Error::path("open", &root, &error))),
        }
        if let Err(error) = self.detach_workspaces(context, &root, now) {
            return (0, Err(error));
        }
        let detached = match detached_workspaces(&root) {
            Ok(detached) => detached,
            Err(error) => return (0, Err(error)),
        };
        let mut removed = 0;
        for path in detached {
            if let Err(error) = context.check() {
                return (removed, Err(error));
            }
            // Removal never follows symlinks out of the detached tree.
            if let Err(error) = fs::remove_dir_all(&path) {
                return (removed, Err(Error::path("unlinkat", &path, &error)));
            }
            removed += 1;
        }
        (removed, Ok(()))
    }

    fn detach_workspaces(&self, context: &Context, root: &Path, now: Timestamp) -> Result<()> {
        struct Use {
            source: String,
            last: Timestamp,
            active: bool,
        }
        // Read receipts under the same mutex as reservations. Neither a
        // reservation nor a held execution or rsync lock may be superseded by a
        // stale cleanup snapshot.
        let _reservations = self.reservations();
        let mut used: BTreeMap<String, Use> = BTreeMap::new();
        for record in self.store.list()? {
            let id = record.id();
            record
                .request
                .validate()
                .map_err(|error| error.context(format!("workspace receipt {id}")))?;
            if record.workspace != self.workspace(&record.request).to_string_lossy() {
                return Err(Error::new(format!(
                    "workspace receipt {id} has an unexpected path"
                )));
            }
            let entry = used
                .entry(workspace_key(&record.request.source))
                .or_insert_with(|| Use {
                    source: record.request.source.clone(),
                    last: Timestamp::default(),
                    active: false,
                });
            entry.active |= !record.terminal();
            entry.last = entry.last.max(record.updated);
        }
        for (key, workspace) in used {
            context.check()?;
            if workspace.active || !expired(workspace.last, now, self.retention.workspaces) {
                continue;
            }
            let _guard = match self.store.workspace_lock(&workspace.source) {
                Ok(guard) => guard,
                Err(error) if error.is(Kind::LockBusy) => continue,
                Err(error) => return Err(error),
            };
            detach_workspace(root, &key)?;
        }
        Ok(())
    }
}

/// Renames a workspace out of use. Renaming is short and runs under the
/// reservation mutex and the native lock; recursive deletion runs afterwards,
/// so large caches do not stall the API.
fn detach_workspace(root: &Path, key: &str) -> Result<()> {
    let path = root.join(key);
    let info = match fs::symlink_metadata(&path) {
        Ok(info) => info,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(Error::path("lstat", &path, &error)),
    };
    if !info.is_dir() {
        return Err(Error::new(format!(
            "refuse cleanup of non-directory workspace {key}"
        )));
    }
    let target = root.join(format!("{key}.gc-{}", new_id()));
    fs::rename(&path, &target).map_err(|error| Error::link("rename", &path, &target, &error))
}

/// Workspaces detached by this pass or left over from a crash.
fn detached_workspaces(root: &Path) -> Result<Vec<PathBuf>> {
    let failed = |error: io::Error| Error::path("open", root, &error);
    let mut detached = Vec::new();
    for entry in fs::read_dir(root).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name();
        let ours = name
            .to_str()
            .and_then(|name| name.split_once(".gc-"))
            .is_some_and(|(key, id)| valid_id(key) && valid_id(id));
        if ours && entry.file_type().map_err(failed)?.is_dir() {
            detached.push(entry.path());
        }
    }
    detached.sort_unstable();
    Ok(detached)
}
