//! Serving, collecting and expiring a job's original output.

use super::{
    coordinator::Coordinator,
    model::{Record, valid_id},
    rpc::LOG_CHUNK,
    server::{Request, Response},
    store::{Lock, Store},
    worker::Worker,
};
use crate::{
    context::{Context, blocking},
    duration::Span,
    error::{Error, Kind, Result},
    paths,
    timestamp::Timestamp,
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

pub const STREAMS: [&str; 2] = ["stdout", "stderr"];

/// Bounds one collection pass, so a busy stream cannot starve the other.
pub const MAX_LOG_BATCH: u64 = 8 << 20;

impl Store {
    pub fn serve_log(&self, id: &str, request: &Request) -> Response {
        self.read_log(id, request)
            .unwrap_or_else(|error| Response::error(&error))
    }

    fn read_log(&self, id: &str, request: &Request) -> Result<Response> {
        let invalid = |what: &str| Error::api(400, format!("invalid {what}"));
        if !valid_id(id) {
            return Err(invalid("ID"));
        }
        let stream = request.parameter("stream");
        if !STREAMS.contains(&stream) {
            return Err(invalid("stream"));
        }
        let offset = request
            .parameter("offset")
            .parse::<i64>()
            .ok()
            .and_then(|offset| u64::try_from(offset).ok())
            .ok_or_else(|| invalid("offset"))?;
        let _lock = self.record_lock(id)?;
        if self.get(id)?.logs_expired {
            return Err(Error::api(410, "job logs expired by retention policy"));
        }
        let mut response = Response::empty(200);
        let path = self.path(id, stream);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                response.headers.push(("X-Log-Size", "0".into()));
                return Ok(response);
            }
            Err(error) => return Err(Error::path("open", &path, &error)),
        };
        let info = file
            .metadata()
            .map_err(|error| Error::path("stat", &path, &error))?;
        if !info.is_file() {
            return Err(Error::api(500, "job log is not a regular file"));
        }
        if offset > info.len() {
            return Err(Error::api(409, "job log was truncated"));
        }
        // Bound each poll so stdout cannot starve stderr and cancellation.
        let length = (info.len() - offset).min(LOG_CHUNK);
        response.headers = vec![
            ("Content-Type", "application/octet-stream".into()),
            ("Content-Length", length.to_string()),
            ("X-Log-Size", info.len().to_string()),
        ];
        if request.method == hyper::Method::HEAD {
            return Ok(response);
        }
        let failed = |error: io::Error| Error::path("read", &path, &error);
        file.seek(SeekFrom::Start(offset)).map_err(failed)?;
        file.take(length)
            .read_to_end(&mut response.body)
            .map_err(failed)?;
        Ok(response)
    }

    /// Expires a finished job's output. The receipt says so before the files
    /// go, so a missing file never reads as an empty successful log, and an
    /// interrupted deletion is retried. Receipt times do not change.
    pub fn expire_logs(
        &self,
        id: &str,
        now: Timestamp,
        age: Span,
        require_collected: bool,
    ) -> Result<bool> {
        if !age.is_positive() {
            return Ok(false);
        }
        let _lock = match Lock::try_acquire(&self.path(id, "job.lock")) {
            Ok(lock) => lock,
            Err(error) if error.is(Kind::LockBusy) => return Ok(false),
            Err(error) => return Err(error),
        };
        let mut record = self.get(id)?;
        if !record.terminal()
            || (require_collected && !record.logs_collected)
            || !expired(record.updated, now, age)
        {
            return Ok(false);
        }
        let changed = !record.logs_expired;
        if changed {
            record.logs_expired = true;
            self.replace(&record)?;
        }
        for stream in STREAMS {
            match paths::remove(&self.path(id, stream)) {
                Err(error) if !error.is(Kind::NotFound) => return Err(error),
                _ => {}
            }
        }
        self.expire_artifacts(id)?;
        Ok(changed)
    }
}

pub fn expired(updated: Timestamp, now: Timestamp, age: Span) -> bool {
    age.is_positive() && !updated.is_zero() && updated <= now.plus(Span::from_nanos(-age.nanos()))
}

impl Worker {
    /// Records that the coordinator has durably collected both streams. Only
    /// then may this worker expire them, so an offline coordinator never loses
    /// output.
    pub fn collect_logs(&self, id: &str) -> Result<Record> {
        if !valid_id(id) {
            return Err(Error::api(400, "invalid job ID"));
        }
        let _lock = self.store.record_lock(id)?;
        let mut record = self.store.get(id)?;
        if !record.terminal() {
            return Err(Error::api(409, "job is still active"));
        }
        if !record.logs_collected {
            record.logs_collected = true;
            self.store.replace(&record)?;
        }
        Ok(record)
    }
}

impl Coordinator {
    /// Appends a bounded batch of a job's new output to the coordinator's copy.
    /// Fails with [`Kind::LogsPending`] while more may remain.
    pub async fn copy_logs(self: &Arc<Self>, context: &Context, record: &Record) -> Result<()> {
        let mut pending = false;
        for stream in STREAMS {
            let copy = self.store.path(record.id(), stream);
            let copied = if record.worker == "local" {
                let source = self.local.store.path(record.id(), stream);
                blocking(move || copy_local(&source, &copy)).await?
            } else {
                self.copy_remote(context, record, stream, copy).await?
            };
            pending |= copied >= MAX_LOG_BATCH;
        }
        if pending {
            return Err(Error::logs_pending());
        }
        Ok(())
    }

    async fn copy_remote(
        &self,
        context: &Context,
        record: &Record,
        stream: &str,
        copy: PathBuf,
    ) -> Result<u64> {
        let path = copy.clone();
        let start = blocking(move || copy_size(&path)).await?;
        let rpc = self.worker(record)?.connected(context).await?;
        let mut copied = 0;
        while copied < MAX_LOG_BATCH {
            let (data, result) = rpc
                .read_log(context, record.id(), stream, start + copied)
                .await;
            let count = data.len() as u64;
            if count > 0 {
                let path = copy.clone();
                blocking(move || append(&path, &data)).await?;
            }
            result?;
            copied += count;
            if count < LOG_CHUNK {
                break;
            }
        }
        Ok(copied)
    }

    /// Tells the worker that its output is safe to expire, and records it.
    pub async fn acknowledge_logs(
        self: &Arc<Self>,
        context: &Context,
        record: &Record,
    ) -> Result<()> {
        if record.logs_collected || record.worker.is_empty() {
            return Ok(());
        }
        let id = record.id().to_owned();
        if record.worker == "local" {
            let (local, id) = (self.local.clone(), id.clone());
            blocking(move || local.collect_logs(&id)).await?;
        } else {
            self.worker(record)?
                .notify(context, &format!("/jobs/{id}/collected"))
                .await?;
        }
        let store = self.store.clone();
        blocking(move || {
            let _lock = store.record_lock(&id)?;
            let mut record = store.get(&id)?;
            record.logs_collected = true;
            store.replace(&record)
        })
        .await
    }
}

fn open_copy(path: &Path) -> Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| Error::path("open", path, &error))
}

fn size(file: &File, path: &Path) -> Result<u64> {
    file.metadata()
        .map(|info| info.len())
        .map_err(|error| Error::path("stat", path, &error))
}

fn copy_size(path: &Path) -> Result<u64> {
    size(&open_copy(path)?, path)
}

/// Adds output to a copy and makes it durable.
fn append(path: &Path, data: &[u8]) -> Result<()> {
    let mut copy = open_copy(path)?;
    copy.write_all(data)
        .map_err(|error| Error::path("write", path, &error))?;
    copy.sync_all()
        .map_err(|error| Error::path("sync", path, &error))
}

fn copy_local(source_path: &Path, path: &Path) -> Result<u64> {
    let mut copy = open_copy(path)?;
    let offset = size(&copy, path)?;
    let mut source = match File::open(source_path) {
        Ok(source) => source,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(Error::path("open", source_path, &error)),
    };
    let failed = |error: io::Error| Error::path("read", source_path, &error);
    source.seek(SeekFrom::Start(offset)).map_err(failed)?;
    let copied = io::copy(&mut source.take(MAX_LOG_BATCH), &mut copy).map_err(failed)?;
    if copied > 0 {
        copy.sync_all()
            .map_err(|error| Error::path("sync", path, &error))?;
    }
    Ok(copied)
}
