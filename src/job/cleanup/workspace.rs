//! Inspect a worker directory without following links and detach it before removal.

use super::{Counts, busy};
use crate::{
    context::Context,
    error::{Error, Result},
    job::{
        model::{Record, new_id, workspace_key},
        worker::Worker,
    },
};
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, open, openat, renameat, statat};
use std::{fs, io, os::fd::OwnedFd, path::Path};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW);

impl Worker {
    pub(super) fn cleanup_directory(
        &self,
        context: &Context,
        record: &Record,
        dir: &str,
        apply: bool,
    ) -> Result<Counts> {
        if self.local {
            return Err(Error::api(409, "local fallback uses the source checkout"));
        }
        record.request.validate()?;
        let workspace = self.workspace(&record.request);
        if workspace != Path::new(&record.workspace)
            || workspace == Path::new(&record.request.source)
        {
            return Err(Error::api(409, "unexpected worker workspace"));
        }
        let source = &record.request.source;
        let key = workspace_key(source);
        // Exclude prepared jobs between sync and execution, as well as native
        // execution and rsync holders. Release the reservations mutex before
        // walking the tree so unrelated jobs can still start.
        let guard = {
            let mut reservations = self.reservations();
            if self
                .active_records(&mut reservations)?
                .iter()
                .any(|job| job.request.source == *source)
            {
                return Err(Error::api(409, "workspace is reserved by another job"));
            }
            self.store.workspace_lock(source).map_err(busy)?
        };
        let root = self.cache.join("workspaces");
        let (parents, name) = dir.rsplit_once('/').unwrap_or(("", dir));
        let (base, parent, target) = match open_directory(&root, &key, parents, name) {
            Ok(opened) => opened,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Counts::default()),
            Err(error) => return Err(Error::path("open worker directory", Path::new(dir), &error)),
        };
        let counts =
            measure(context, target).map_err(|error| error.context(format!("inspect {dir}")))?;
        if apply {
            context.check()?;
            // Use the same private names as idle workspace expiry so the
            // maintenance pass can finish a removal after a crash.
            let detached = format!("{key}.gc-{}", new_id());
            renameat(&parent, name, &base, &detached)
                .map_err(|error| Error::path("detach", Path::new(dir), &error.into()))?;
            drop(guard);
            let path = root.join(detached);
            if let Err(error) = fs::remove_dir_all(&path)
                && error.kind() != io::ErrorKind::NotFound
            {
                return Err(Error::path("remove", &path, &error));
            }
        }
        Ok(counts)
    }
}

/// Anchor all components, including the workspace itself, to open directories.
fn open_directory(
    root: &Path,
    key: &str,
    parents: &str,
    name: &str,
) -> io::Result<(OwnedFd, OwnedFd, OwnedFd)> {
    let base = open(root, DIRECTORY, Mode::empty())?;
    let mut parent = openat(&base, key, DIRECTORY, Mode::empty())?;
    for part in Path::new(parents) {
        parent = openat(&parent, part, DIRECTORY, Mode::empty())?;
    }
    let target = openat(&parent, name, DIRECTORY, Mode::empty())?;
    Ok((base, parent, target))
}

fn measure(context: &Context, target: OwnedFd) -> Result<Counts> {
    let failed = |error: rustix::io::Errno| Error::system(&error.into());
    let root = Dir::new(target).map_err(failed)?;
    let device = root.stat().map_err(failed)?.st_dev;
    let mut stack = vec![root];
    let mut counts = Counts {
        directories: 1,
        ..Counts::default()
    };
    while let Some(dir) = stack.last_mut() {
        context.check()?;
        let Some(entry) = dir.read() else {
            stack.pop();
            continue;
        };
        let entry = entry.map_err(failed)?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        let fd = dir.fd().map_err(failed)?;
        let info = statat(fd, name, AtFlags::SYMLINK_NOFOLLOW).map_err(failed)?;
        if info.st_dev != device {
            return Err(Error::new("refuse to cross a mounted filesystem"));
        }
        let kind = FileType::from_raw_mode(info.st_mode);
        if kind == FileType::Directory {
            let child = openat(fd, name, DIRECTORY, Mode::empty()).map_err(failed)?;
            stack.push(Dir::new(child).map_err(failed)?);
            counts.directories += 1;
        } else {
            counts.files += 1;
            if kind == FileType::RegularFile {
                counts.bytes += info.st_size as u64;
            }
        }
    }
    Ok(counts)
}
