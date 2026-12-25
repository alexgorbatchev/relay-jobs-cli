//! Explicit cleanup of a finished job's saved files or a shared build directory.

mod workspace;

use super::{
    artifacts::{remove_empty, stored_directory, valid_path},
    coordinator::Coordinator,
    model::{POLL_INTERVAL, Record, valid_id},
    store::{Lock, Store},
    worker::Worker,
};
use crate::{
    context::{Context, blocking},
    error::{Error, Kind, Result},
    json::{Shape, Shaped},
};
use hyper::Method;
use serde::{Deserialize, Serialize};
use std::{fs, io, time::Duration};

/// Large build trees can take much longer than a normal status request.
pub const CLEANUP_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct CleanupRequest {
    pub artifacts: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_dir: Option<String>,
    pub apply: bool,
}

impl Shaped for CleanupRequest {
    const SHAPE: Shape = Shape::Object(&[
        ("artifacts", Shape::Leaf),
        ("workspace_dir", Shape::Leaf),
        ("apply", Shape::Leaf),
    ]);
}

impl CleanupRequest {
    pub fn validate(&self, id: &str) -> Result<()> {
        if !valid_id(id) {
            return Err(Error::api(400, "invalid job ID"));
        }
        if self.artifacts == self.workspace_dir.is_some() {
            return Err(Error::api(
                400,
                "choose exactly one of --artifacts or --workspace-dir",
            ));
        }
        if let Some(dir) = &self.workspace_dir
            && (!valid_path(dir)
                || dir.contains(['*', '?', '[', ']'])
                || dir.chars().any(char::is_control)
                || dir.split('/').any(|part| part.eq_ignore_ascii_case(".git")))
        {
            return Err(Error::api(
                400,
                "expected a literal workspace-relative directory without .git, . or ..",
            ));
        }
        Ok(())
    }
}

/// Bind a forwarded cleanup to the same source even if a worker was reconfigured.
#[derive(Deserialize, Serialize)]
pub(super) struct WorkerCleanup {
    source: String,
    cleanup: CleanupRequest,
}

impl Shaped for WorkerCleanup {
    const SHAPE: Shape =
        Shape::Object(&[("source", Shape::Leaf), ("cleanup", CleanupRequest::SHAPE)]);
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Counts {
    pub files: u64,
    pub directories: u64,
    pub bytes: u64,
}

impl Shaped for Counts {
    const SHAPE: Shape = Shape::Object(&[
        ("files", Shape::Leaf),
        ("directories", Shape::Leaf),
        ("bytes", Shape::Leaf),
    ]);
}

#[derive(Deserialize, Serialize)]
pub struct CleanupReport {
    pub id: String,
    pub worker: String,
    pub applied: bool,
    pub artifacts: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_dir: Option<String>,
    #[serde(flatten)]
    pub counts: Counts,
}

impl Shaped for CleanupReport {
    const SHAPE: Shape = Shape::Object(&[
        ("id", Shape::Leaf),
        ("worker", Shape::Leaf),
        ("applied", Shape::Leaf),
        ("artifacts", Shape::Leaf),
        ("workspace_dir", Shape::Leaf),
        ("files", Shape::Leaf),
        ("directories", Shape::Leaf),
        ("bytes", Shape::Leaf),
    ]);
}

impl Coordinator {
    pub(super) async fn cleanup_job(
        &self,
        context: &Context,
        id: &str,
        input: CleanupRequest,
    ) -> Result<CleanupReport> {
        input.validate(id)?;
        let (store, job) = (self.store.clone(), id.to_owned());
        let record = blocking(move || store.finished_job(&job)).await?;
        let request = WorkerCleanup {
            source: record.request.source.clone(),
            cleanup: input.clone(),
        };
        // Remove the worker copy first. A missing worker or an ambiguous reply
        // leaves the coordinator's download available and the operation retryable.
        let mut counts = match record.worker.as_str() {
            "" if input.artifacts => Counts::default(),
            "" => return Err(Error::api(409, "job has no worker workspace")),
            "local" => {
                let (worker, context, id) = (self.local.clone(), context.clone(), id.to_owned());
                blocking(move || worker.cleanup_job(&context, &id, &request)).await?
            }
            name => {
                let worker = self.worker(&record)?;
                worker
                    .connected(context)
                    .await?
                    .limited(CLEANUP_TIMEOUT)
                    .fetch(
                        context,
                        Method::POST,
                        &format!("/jobs/{id}/cleanup"),
                        Some(&request),
                    )
                    .await
                    .map_err(|error| error.context(format!("cleanup on worker {name}")))?
            }
        };
        if input.artifacts {
            let (store, job, context) = (self.store.clone(), id.to_owned(), context.clone());
            let local =
                blocking(move || store.cleanup_saved(&context, &job, input.apply, false)).await?;
            counts.files += local.files;
            counts.bytes += local.bytes;
        }
        Ok(CleanupReport {
            id: id.to_owned(),
            worker: record.worker,
            applied: input.apply,
            artifacts: input.artifacts,
            workspace_dir: input.workspace_dir,
            counts,
        })
    }
}

impl Worker {
    pub(super) fn cleanup_job(
        &self,
        context: &Context,
        id: &str,
        request: &WorkerCleanup,
    ) -> Result<Counts> {
        let input = &request.cleanup;
        input.validate(id)?;
        let record = self.store.finished_job(id)?;
        if record.request.source != request.source {
            return Err(Error::api(409, "worker job has a different source"));
        }
        context.check()?;
        if let Some(dir) = &input.workspace_dir {
            return self.cleanup_directory(context, &record, dir, input.apply);
        }
        let _guard = self.store.workspace_lock(&request.source).map_err(busy)?;
        self.store.cleanup_saved(context, id, input.apply, true)
    }
}

fn busy(error: Error) -> Error {
    if error.is(Kind::LockBusy) {
        Error::api(409, "workspace is in use")
    } else {
        error
    }
}

impl Store {
    fn finished_job(&self, id: &str) -> Result<Record> {
        if !stored_directory(&self.path(id, ""))? {
            return Err(Error::api(404, format!("job {id} not found")));
        }
        let record = self.get(id).map_err(|error| {
            if error.is(Kind::NotFound) {
                Error::api(404, format!("job {id} not found"))
            } else {
                error
            }
        })?;
        if !record.terminal() {
            return Err(Error::api(409, "job is still active"));
        }
        Ok(record)
    }

    fn cleanup_saved(
        &self,
        context: &Context,
        id: &str,
        apply: bool,
        worker: bool,
    ) -> Result<Counts> {
        // The terminal receipt is visible just before collection is acknowledged.
        // Give that write a chance to finish without holding the job lock.
        let pending = context.timeout(Duration::from_secs(1));
        let path = self.path(id, "job.lock");
        loop {
            context.check()?;
            let reason = match Lock::try_acquire(&path) {
                Ok(_lock) => {
                    let record = self.finished_job(id)?;
                    if !worker || record.logs_collected {
                        return self.saved_files(record, apply);
                    }
                    "worker output has not been acknowledged"
                }
                Err(error) if error.is(Kind::LockBusy) => "job output is in use",
                Err(error) => return Err(error),
            };
            if !pending.sleep(POLL_INTERVAL) {
                context.check()?;
                return Err(Error::api(409, reason));
            }
        }
    }

    /// Inspect all copies under the job lock before committing to expiry.
    pub(super) fn saved_files(&self, mut record: Record, remove: bool) -> Result<Counts> {
        let directory = self.path(record.id(), "artifacts");
        let mut counts = Counts::default();
        let present = stored_directory(&directory)?;
        let mut files = Vec::new();
        let mut published = false;
        for (index, artifact) in record.artifacts.iter().enumerate() {
            if !artifact.error.is_empty() {
                continue;
            }
            published = true;
            if !present {
                break;
            }
            let path = directory.join(index.to_string());
            let info = match fs::symlink_metadata(&path) {
                Ok(info) => info,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(Error::path("lstat", &path, &error)),
            };
            if !info.is_file() {
                return Err(Error::new("refuse cleanup of non-regular artifact"));
            }
            files.push(path);
            counts.files += 1;
            counts.bytes += info.len();
        }
        if remove && published && record.artifact_expiry().is_none() {
            record.artifacts_expired = true;
            self.replace(&record)?;
        }
        if remove && !files.is_empty() {
            for path in files {
                fs::remove_file(&path).map_err(|error| Error::path("remove", &path, &error))?;
            }
            remove_empty(&directory)?;
        }
        Ok(counts)
    }
}
