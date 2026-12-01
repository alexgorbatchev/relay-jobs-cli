//! Atomic file replacement that also persists directory entries.

use crate::{
    error::{Error, Kind, Result},
    paths,
};
use std::{
    fs::{self, File, Permissions},
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

/// Replaces a file only after its complete contents and mode are on disk.
pub fn write_file(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    let directory = parent(path);
    ensure_directory(directory)?;
    let mut file = tempfile::Builder::new()
        .prefix(".write-")
        .tempfile_in(directory)
        .map_err(|error| {
            // The temporary name is random, so the directory identifies the failure.
            let reason = std::io::Error::from(error.kind());
            let cause = std::error::Error::source(&error)
                .and_then(|source| source.downcast_ref::<std::io::Error>())
                .unwrap_or(&reason);
            Error::path("open", &directory.join(".write-"), cause)
        })?;
    let name = file.path().to_owned();
    let failed = |operation: &'static str| {
        let name = name.clone();
        move |error: std::io::Error| Error::path(operation, &name, &error)
    };
    file.write_all(data).map_err(failed("write"))?;
    file.as_file()
        .set_permissions(Permissions::from_mode(mode))
        .map_err(failed("chmod"))?;
    file.as_file().sync_all().map_err(failed("sync"))?;
    file.persist(path)
        .map_err(|error| Error::link("rename", &name, path, &error.error))?;
    sync_directory(directory)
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

fn sync_directory(path: &Path) -> Result<()> {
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
