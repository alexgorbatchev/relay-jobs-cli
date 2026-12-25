//! Capturing job files while the workspace is locked and retaining copies by ID.

use super::{
    coordinator::Coordinator,
    logs::MAX_LOG_BATCH,
    model::{Artifact, Record, hex, valid_id},
    rpc::LOG_CHUNK,
    server::{Request, Response},
    store::Store,
};
use crate::{
    context::{Context, blocking},
    durable,
    error::{Error, Kind, Result},
};
use rustix::fs::{Mode, OFlags, openat};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub(super) fn validate_paths(paths: &[String]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for path in paths {
        if !valid_path(path) || !seen.insert(path.as_str()) {
            return Err(Error::new(format!(
                "invalid or duplicate artifact path {path:?}"
            )));
        }
    }
    for path in &seen {
        for (separator, _) in path.match_indices('/') {
            if seen.contains(&path[..separator]) {
                return Err(Error::new(format!("artifact paths overlap at {path:?}")));
            }
        }
    }
    Ok(())
}

pub fn valid_path(path: &str) -> bool {
    !path.contains(['\0', '\n', '\r'])
        && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

/// Opens only regular, workspace-relative files without following symlinks.
/// Nonblocking open also prevents a FIFO from blocking the supervisor.
fn open_output(root: &Path, path: &str) -> io::Result<File> {
    let mut directory = File::open(root)?;
    let mut parts = path.split('/').peekable();
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            let file = File::from(openat(
                &directory,
                part,
                flags | OFlags::NONBLOCK,
                Mode::empty(),
            )?);
            if file.metadata()?.is_file() {
                return Ok(file);
            }
            return Err(io::Error::other("artifact is not a regular file"));
        }
        directory = File::from(openat(
            &directory,
            part,
            flags | OFlags::DIRECTORY,
            Mode::empty(),
        )?);
    }
    Err(io::Error::other("empty artifact path"))
}

fn snapshot_path(store: &Store, id: &str, index: usize) -> PathBuf {
    store.path(id, "artifacts").join(index.to_string())
}

pub(super) fn capture(context: &Context, store: &Store, record: &Record) -> Vec<Artifact> {
    record
        .request
        .spec
        .artifacts
        .iter()
        .enumerate()
        .map(|(index, path)| {
            let result = snapshot(context, store, record, index, path);
            match result {
                Ok(artifact) => artifact,
                Err(error) => Artifact {
                    path: path.to_owned(),
                    error: error.message().to_owned(),
                    ..Artifact::default()
                },
            }
        })
        .collect()
}

fn snapshot(
    context: &Context,
    store: &Store,
    record: &Record,
    index: usize,
    path: &str,
) -> Result<Artifact> {
    let root = Path::new(&record.workspace);
    let mut source =
        open_output(root, path).map_err(|error| Error::path("open", &root.join(path), &error))?;
    let mode = source
        .metadata()
        .map_err(|error| Error::system(&error))?
        .permissions()
        .mode()
        & 0o777;
    let destination = snapshot_path(store, record.id(), index);
    let (size, sha256) = durable::write_with(&destination, 0o600, |file| {
        checksum(context, &mut source, file)
    })?;
    Ok(Artifact {
        path: path.to_owned(),
        size,
        sha256,
        mode,
        error: String::new(),
    })
}

/// Copies and hashes together so the manifest describes the actual saved bytes.
pub fn checksum(
    context: &Context,
    input: &mut impl Read,
    output: &mut impl Write,
) -> Result<(u64, String)> {
    let mut hasher = Sha256::new();
    let mut size = 0;
    let mut buffer = [0; 64 * 1024];
    loop {
        context.check()?;
        let count = input
            .read(&mut buffer)
            .map_err(|error| Error::system(&error).context("read artifact"))?;
        if count == 0 {
            return Ok((size, hex(&hasher.finalize())));
        }
        output
            .write_all(&buffer[..count])
            .map_err(|error| Error::system(&error).context("write artifact"))?;
        size += count as u64;
        hasher.update(&buffer[..count]);
    }
}

impl Store {
    pub fn serve_artifact(&self, id: &str, request: &Request) -> Response {
        let read = || -> Result<Response> {
            if !valid_id(id) {
                return Err(Error::api(400, "invalid job ID"));
            }
            let index = request
                .parameter("index")
                .parse::<usize>()
                .map_err(|_| Error::api(400, "invalid artifact index"))?;
            let offset = request
                .parameter("offset")
                .parse::<u64>()
                .map_err(|_| Error::api(400, "invalid artifact offset"))?;
            let _lock = self.record_lock(id)?;
            let record = self.get(id)?;
            if let Some(reason) = record.artifact_expiry() {
                return Err(Error::api(410, reason));
            }
            let artifact = record
                .artifacts
                .get(index)
                .filter(|artifact| artifact.error.is_empty())
                .ok_or_else(|| Error::api(404, "artifact unavailable"))?;
            if !record.terminal() || offset > artifact.size {
                return Err(Error::api(409, "invalid artifact state or offset"));
            }
            let mut response = Response::empty(200);
            response.body = read_chunk(&snapshot_path(self, id, index), offset, artifact.size)?;
            response
                .headers
                .push(("Content-Type", "application/octet-stream".into()));
            Ok(response)
        };
        read().unwrap_or_else(|error| Response::error(&error))
    }

    pub(super) fn expire_artifacts(&self, id: &str) -> Result<()> {
        let directory = self.path(id, "artifacts");
        match fs::remove_dir_all(&directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(Error::path("remove", &directory, &error)),
        }
    }

    /// A terminal receipt is the point at which collection can no longer
    /// resume. Only names created by capture and collection belong to us.
    pub(super) fn remove_partials(&self, record: &Record) -> Result<usize> {
        let directory = self.path(record.id(), "artifacts");
        if !stored_directory(&directory)? {
            return Ok(0);
        }
        let failed = |error: io::Error| Error::path("read", &directory, &error);
        let mut removed = 0;
        for entry in fs::read_dir(&directory).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            if let Some(name) = entry.file_name().to_str()
                && abandoned(name, record)
                && entry.file_type().map_err(failed)?.is_file()
            {
                fs::remove_file(entry.path())
                    .map_err(|error| Error::path("remove", &entry.path(), &error))?;
                removed += 1;
            }
        }
        if removed > 0 {
            remove_empty(&directory)?;
        }
        Ok(removed)
    }
}

pub(super) fn remove_empty(directory: &Path) -> Result<()> {
    match fs::remove_dir(directory) {
        Ok(()) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(Error::path("remove", directory, &error)),
    }
}

/// Never follow a redirected job or artifact directory during cleanup.
pub(super) fn stored_directory(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(info) if info.is_dir() => Ok(true),
        Ok(_) => Err(Error::new(
            "cleanup requires a real job or artifact directory",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(Error::path("lstat", path, &error)),
    }
}

fn abandoned(name: &str, record: &Record) -> bool {
    if let Some(number) = name.strip_prefix(".write-") {
        return number.parse::<u32>().is_ok_and(|n| n.to_string() == number);
    }
    let partial = name.strip_suffix(".part");
    let number = partial.unwrap_or(name);
    let Ok(index) = number.parse::<usize>() else {
        return false;
    };
    if index.to_string() != number || index >= record.request.spec.artifacts.len() {
        return false;
    }
    // Cancellation can also leave a completed file that never became part
    // of the published result.
    partial.is_some()
        || record
            .artifacts
            .get(index)
            .is_some_and(|artifact| !artifact.error.is_empty())
}

fn read_chunk(path: &Path, offset: u64, size: u64) -> Result<Vec<u8>> {
    let mut file = File::open(path).map_err(|error| Error::path("open", path, &error))?;
    let count = (size - offset).min(LOG_CHUNK) as usize;
    let mut data = vec![0; count];
    file.seek(SeekFrom::Start(offset))
        .and_then(|_| file.read_exact(&mut data))
        .map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                Error::api(404, "stored artifact is truncated")
            } else {
                Error::path("read", path, &error)
            }
        })?;
    Ok(data)
}

impl Coordinator {
    /// Stages bounded batches until the entire result can become visible.
    pub(super) async fn copy_artifacts(
        &self,
        context: &Context,
        latest: &mut Record,
    ) -> Result<bool> {
        let id = latest.request.id.clone();
        let mut budget = MAX_LOG_BATCH;
        for (index, artifact) in latest.artifacts.iter_mut().enumerate() {
            if !artifact.error.is_empty() {
                continue;
            }
            let path = snapshot_path(&self.store, &id, index);
            let partial = path.with_extension("part");
            let paths = (path.clone(), partial.clone());
            let offset = blocking(move || staged_length(&paths.0, &paths.1)).await?;
            let Some(mut offset) = offset else { continue };
            while offset < artifact.size {
                if budget == 0 {
                    return Ok(false);
                }
                let size = artifact.size;
                let data = if latest.worker == "local" {
                    let source = snapshot_path(&self.local.store, &id, index);
                    blocking(move || read_chunk(&source, offset, size))
                        .await
                        .map(bytes::Bytes::from)
                } else {
                    let transport = self
                        .find_worker(&latest.worker)
                        .ok_or_else(|| Error::new("assigned worker is not configured"))?;
                    let rpc = transport.connected(context).await?;
                    rpc.read_artifact(context, &id, index, offset).await
                };
                let data = match data {
                    Ok(data) => data,
                    Err(error)
                        if error.is(Kind::NotFound)
                            || matches!(error.api_status(), Some(404 | 410)) =>
                    {
                        artifact.error = error.message().to_owned();
                        break;
                    }
                    Err(error) => return Err(error),
                };
                if data.len() as u64 != (size - offset).min(LOG_CHUNK) {
                    artifact.error = "artifact transfer returned an unexpected byte count".into();
                    break;
                }
                offset += data.len() as u64;
                budget = budget.saturating_sub(data.len() as u64);
                let partial = partial.clone();
                blocking(move || append(&partial, &data)).await?;
            }
            if artifact.error.is_empty() {
                let expected = artifact.clone();
                let context = context.clone();
                if !blocking(move || verify_staged(&context, &partial, &path, &expected)).await? {
                    artifact.error = "artifact checksum mismatch during collection".into();
                }
            }
        }
        Ok(true)
    }
}

fn staged_length(path: &Path, partial: &Path) -> Result<Option<u64>> {
    if path
        .try_exists()
        .map_err(|error| Error::path("stat", path, &error))?
    {
        return Ok(None);
    }
    let partial = open_partial(partial)?;
    Ok(Some(
        partial
            .metadata()
            .map_err(|error| Error::system(&error))?
            .len(),
    ))
}

fn open_partial(path: &Path) -> Result<File> {
    durable::ensure_directory(path.parent().expect("artifact has a parent directory"))?;
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| Error::path("open", path, &error))
}

fn append(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = open_partial(path)?;
    let start = file
        .metadata()
        .map_err(|error| Error::path("stat", path, &error))?
        .len();
    if let Err(error) = file.write_all(data).and_then(|()| file.sync_all()) {
        file.set_len(start)
            .map_err(|error| Error::path("truncate", path, &error))?;
        return Err(Error::path("write", path, &error));
    }
    Ok(())
}

fn verify_staged(
    context: &Context,
    partial: &Path,
    path: &Path,
    expected: &Artifact,
) -> Result<bool> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(partial)
        .map_err(|error| Error::path("open", partial, &error))?;
    let (size, sha256) = checksum(context, &mut file, &mut io::sink())?;
    if size != expected.size || sha256 != expected.sha256 {
        return Ok(false);
    }
    // Persist zero-length files as well. Only verified files get a final name.
    file.sync_all()
        .map_err(|error| Error::path("sync", partial, &error))?;
    fs::rename(partial, path).map_err(|error| Error::link("rename", partial, path, &error))?;
    durable::sync_directory(path.parent().expect("artifact has a parent directory"))?;
    Ok(true)
}
