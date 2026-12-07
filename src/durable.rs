//! Atomic file replacement that also persists directory entries.

use crate::{
    error::{Error, Kind, Result},
    paths,
};
use std::{
    fs::{self, File, OpenOptions, Permissions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

/// Replaces a file only after its complete contents and mode are on disk.
pub fn write_file(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    write_with(path, mode, |file| {
        file.write_all(data)
            .map_err(|error| Error::path("write", path, &error))
    })
}

/// Streams a replacement without making incomplete bytes visible.
pub fn write_with<T>(
    path: &Path,
    mode: u32,
    write: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    publish(path, mode, write, true)
}

/// Publishes a verified file only if no destination already exists.
pub fn create_with<T>(
    path: &Path,
    mode: u32,
    write: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    publish(path, mode, write, false)
}

fn publish<T>(
    path: &Path,
    mode: u32,
    write: impl FnOnce(&mut File) -> Result<T>,
    replace: bool,
) -> Result<T> {
    let directory = parent(path);
    ensure_directory(directory)?;
    let (mut file, temporary) = create_temporary(directory)?;
    let name = &temporary.0;
    let failed =
        |operation: &'static str| move |error: io::Error| Error::path(operation, name, &error);
    let value = write(&mut file)?;
    file.set_permissions(Permissions::from_mode(mode))
        .map_err(failed("chmod"))?;
    file.sync_all().map_err(failed("sync"))?;
    drop(file);
    if replace {
        fs::rename(name, path).map_err(|error| Error::link("rename", name, path, &error))?;
    } else {
        fs::hard_link(name, path).map_err(|error| Error::link("link", name, path, &error))?;
    }
    drop(temporary);
    sync_directory(directory)?;
    Ok(value)
}

/// Removes the temporary name on every exit path.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn create_temporary(directory: &Path) -> Result<(File, Temporary)> {
    loop {
        let path = directory.join(format!(".write-{}", random_name()));
        let created = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path);
        match created {
            Ok(file) => return Ok((file, Temporary(path))),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(Error::path("open", &path, &error)),
        }
    }
}

/// A private directory that is removed with its contents.
#[derive(Debug)]
pub struct TemporaryDirectory(PathBuf);

impl TemporaryDirectory {
    pub fn create(base: &Path, prefix: &str) -> Result<Self> {
        loop {
            let path = base.join(format!("{prefix}{}", random_name()));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(Error::path("mkdir", &path, &error)),
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TemporaryDirectory {
    fn drop(&mut self) {
        // What cannot be removed is left for the system's own cleanup.
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Short, because socket paths have a small limit.
fn random_name() -> String {
    let mut bytes = [0; 4];
    getrandom::fill(&mut bytes).expect("the operating system provides random bytes");
    u32::from_ne_bytes(bytes).to_string()
}

/// Creates missing directories and persists them in parent-first order.
pub fn ensure_directory(path: &Path) -> Result<()> {
    let mut missing: Vec<PathBuf> = Vec::new();
    for ancestor in path.ancestors() {
        let ancestor = if ancestor.as_os_str().is_empty() {
            Path::new(".")
        } else {
            ancestor
        };
        match fs::metadata(ancestor) {
            Ok(_) => break,
            Err(error) => {
                let error = Error::path("stat", ancestor, &error);
                if !error.is(Kind::NotFound) {
                    return Err(error);
                }
                missing.push(ancestor.to_owned());
            }
        }
    }
    paths::create_directories(path, 0o700)?;
    for created in missing.iter().rev() {
        sync_directory(parent(created))?;
    }
    Ok(())
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    let directory = File::open(path).map_err(|error| Error::path("open", path, &error))?;
    directory
        .sync_all()
        .map_err(|error| Error::path("sync", path, &error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Read, os::unix::fs::MetadataExt};

    #[test]
    fn replacement_is_atomic_and_sets_the_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new/nested/file");
        write_file(&path, b"original", 0o600).unwrap();
        let mut old = File::open(&path).unwrap();
        write_file(&path, b"replacement", 0o755).unwrap();
        let mut before = String::new();
        old.read_to_string(&mut before).unwrap();
        assert_eq!(before, "original");
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o755);
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
        assert_eq!(
            fs::metadata(dir.path().join("new")).unwrap().mode() & 0o777,
            0o700
        );
    }

    #[test]
    fn temporary_directories_are_private_and_removed() {
        let base = tempfile::tempdir().unwrap();
        let directory = TemporaryDirectory::create(base.path(), "rj-").unwrap();
        let path = directory.path().to_owned();
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o700);
        fs::write(path.join("file"), "x").unwrap();
        drop(directory);
        assert!(!path.exists());
        let error = TemporaryDirectory::create(&path, "rj-").unwrap_err();
        assert!(error.message().starts_with("mkdir "), "{error}");
    }

    #[test]
    fn failed_replacement_preserves_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::create_dir(&target).unwrap();
        let keep = target.join("keep");
        fs::write(&keep, "preserved").unwrap();
        let error = write_file(&target, b"replacement", 0o600).unwrap_err();
        assert!(error.message().starts_with("rename "), "{error}");
        assert_eq!(fs::read(&keep).unwrap(), b"preserved");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        let error = write_file(&keep.join("child"), b"", 0o600).unwrap_err();
        assert!(error.message().contains("not a directory"), "{error}");
        assert!(write_file(&keep.join("a/b"), b"", 0o600).is_err());
        if !rustix::process::geteuid().is_root() {
            fs::set_permissions(&target, Permissions::from_mode(0o500)).unwrap();
            let error = write_file(&keep, b"replacement", 0o600).unwrap_err();
            assert!(error.message().contains("permission denied"), "{error}");
            assert_eq!(fs::read(&keep).unwrap(), b"preserved");
            fs::set_permissions(&target, Permissions::from_mode(0o700)).unwrap();
        }
    }
}
