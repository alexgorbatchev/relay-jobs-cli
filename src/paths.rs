//! Lexical path handling, home folding and executable lookup.

use crate::error::{Error, Kind, Result};
use std::{
    env,
    ffi::{OsStr, OsString},
    fs, io,
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt},
    },
    path::{Component, Path, PathBuf},
};

/// The user's home directory, from `HOME` alone.
pub fn home() -> Result<PathBuf> {
    match env::var_os("HOME").filter(|home| !home.is_empty()) {
        Some(home) => Ok(home.into()),
        None => Err(Error::new("$HOME is not defined")),
    }
}

/// Simplifies a path by its text alone, without reading the filesystem.
pub fn clean(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir) => {}
                _ => out.push(".."),
            },
            part => out.push(part),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

/// Joins two paths and simplifies the result, so a path always has one spelling
/// in receipts whatever the configuration wrote.
pub fn join(base: &Path, rest: impl AsRef<Path>) -> PathBuf {
    clean(&base.join(rest))
}

/// The working directory as the shell names it when `PWD` still refers to it.
fn working_directory() -> Result<PathBuf> {
    if let Some(named) = env::var_os("PWD").map(PathBuf::from)
        && named.is_absolute()
        && let (Ok(there), Ok(here)) = (fs::metadata(&named), fs::metadata("."))
        && (there.dev(), there.ino()) == (here.dev(), here.ino())
    {
        return Ok(named);
    }
    env::current_dir().map_err(|error| Error::system(&error).context("getwd"))
}

pub fn absolute(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        return Ok(clean(path));
    }
    Ok(clean(&working_directory()?.join(path)))
}

/// Resolves every symlink, naming the first component that cannot be read.
pub fn resolve_symlinks(path: &Path) -> Result<PathBuf> {
    fs::canonicalize(path).map_err(|error| {
        let mut prefix = PathBuf::new();
        for part in path.components() {
            prefix.push(part);
            if let Err(error) = fs::symlink_metadata(&prefix) {
                return Error::path("lstat", &prefix, &error);
            }
        }
        Error::path("lstat", path, &error)
    })
}

/// Creates a directory and its parents with the given mode.
pub fn create_directories(path: &Path, mode: u32) -> Result<()> {
    match fs::metadata(path) {
        Ok(info) if info.is_dir() => return Ok(()),
        Ok(_) => {
            let error = io::Error::from(rustix::io::Errno::NOTDIR);
            return Err(Error::path("mkdir", path, &error));
        }
        Err(_) => {}
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        create_directories(parent, mode)?;
    }
    match fs::DirBuilder::new().mode(mode).create(path) {
        Ok(()) => Ok(()),
        // Another process may have created it, possibly through a symlink.
        Err(_) if fs::symlink_metadata(path).is_ok_and(|info| info.is_dir()) => Ok(()),
        Err(error) => Err(Error::path("mkdir", path, &error)),
    }
}

/// Removes a file or an empty directory.
pub fn remove(path: &Path) -> Result<()> {
    let Err(file_error) = fs::remove_file(path) else {
        return Ok(());
    };
    let Err(directory_error) = fs::remove_dir(path) else {
        return Ok(());
    };
    let error = if directory_error.kind() == io::ErrorKind::NotADirectory {
        file_error
    } else {
        directory_error
    };
    Err(Error::path("remove", path, &error))
}

/// Folds the home directory to `~` in text meant for people, including paths
/// inside diagnostics. Stored and subprocess paths stay absolute.
pub fn display(text: &str) -> String {
    let Ok(home) = home() else {
        return text.to_owned();
    };
    let home = home.to_string_lossy();
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut offset = 0;
    while let Some(found) = text[offset..].find(home.as_ref()) {
        let start = offset + found;
        let end = start + home.len();
        out.push_str(&text[offset..start]);
        let before = start == 0 || b" \t\r\n\"'=:([".contains(&bytes[start - 1]);
        let after =
            end == bytes.len() || bytes[end] == b'/' || b" \t\r\n\"':)]".contains(&bytes[end]);
        out.push_str(if before && after { "~" } else { &home });
        offset = end;
    }
    out.push_str(&text[offset..]);
    out
}

fn executable(path: &Path) -> io::Result<()> {
    let info = fs::metadata(path)?;
    if info.is_dir() {
        return Err(rustix::io::Errno::ISDIR.into());
    }
    rustix::fs::accessat(
        rustix::fs::CWD,
        path,
        rustix::fs::Access::EXEC_OK,
        rustix::fs::AtFlags::EACCESS,
    )?;
    if info.mode() & 0o111 == 0 {
        return Err(rustix::io::Errno::ACCESS.into());
    }
    Ok(())
}

fn lookup_error(name: &OsStr, kind: Kind, why: &str) -> Error {
    // The name is quoted the way it would be typed in a message.
    Error::of(kind, format!("exec: {:?}: {why}", name.to_string_lossy()))
}

/// Finds an executable on a search path. A name with a separator is used as it
/// is, and a match relative to the working directory is refused.
pub fn look_path(name: &OsStr, search: &OsStr) -> Result<PathBuf> {
    if name.as_bytes().contains(&b'/') {
        return match executable(Path::new(name)) {
            Ok(()) => Ok(name.into()),
            Err(error) => {
                let system = Error::system(&error);
                let kind = match system.kind() {
                    Kind::PermissionDenied => Kind::PermissionDenied,
                    _ => Kind::Other,
                };
                Err(lookup_error(name, kind, system.message()))
            }
        };
    }
    for directory in env::split_paths(search) {
        let candidate = join(&directory, name);
        if executable(&candidate).is_ok() {
            if candidate.is_absolute() {
                return Ok(candidate);
            }
            return Err(lookup_error(
                name,
                Kind::Other,
                "cannot run executable found relative to current directory",
            ));
        }
    }
    Err(lookup_error(
        name,
        Kind::Other,
        "executable file not found in $PATH",
    ))
}

/// The process's search path, empty when unset.
pub fn search_path() -> OsString {
    env::var_os("PATH").unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn cleans_lexically() {
        for (path, want) in [
            ("", "."),
            (".", "."),
            ("a/../..", ".."),
            ("a/./b//c/", "a/b/c"),
            ("/../a", "/a"),
            ("../a/..", ".."),
            ("/", "/"),
        ] {
            assert_eq!(clean(Path::new(path)), Path::new(want), "{path:?}");
        }
        assert_eq!(absolute(Path::new("/a/../b")).unwrap(), Path::new("/b"));
        assert!(absolute(Path::new("x")).unwrap().is_absolute());
    }

    #[test]
    fn resolution_names_the_missing_component() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        fs::create_dir(root.join("real")).unwrap();
        std::os::unix::fs::symlink("real", root.join("link")).unwrap();
        assert_eq!(
            resolve_symlinks(&root.join("link")).unwrap(),
            root.join("real")
        );
        let error = resolve_symlinks(&root.join("missing/child")).unwrap_err();
        assert_eq!(
            error.message(),
            format!(
                "lstat {}: no such file or directory",
                root.join("missing").display()
            )
        );
        std::os::unix::fs::symlink("gone", root.join("dangling")).unwrap();
        assert!(resolve_symlinks(&root.join("dangling")).is_err());
    }

    #[test]
    fn directories_and_removal_report_like_the_system() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, "x").unwrap();
        let error = create_directories(&file.join("child"), 0o700).unwrap_err();
        assert_eq!(
            error.message(),
            format!("mkdir {}: not a directory", file.display())
        );
        let nested = dir.path().join("a/b");
        create_directories(&nested, 0o700).unwrap();
        assert_eq!(fs::metadata(&nested).unwrap().mode() & 0o777, 0o700);
        let error = remove(&dir.path().join("a")).unwrap_err();
        assert!(error.message().contains("not empty"), "{error}");
        remove(&nested).unwrap();
        remove(&file).unwrap();
        assert!(remove(&file).unwrap_err().is(Kind::NotFound));
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();
        if !rustix::process::geteuid().is_root() {
            assert!(create_directories(&dir.path().join("denied"), 0o700).is_err());
        }
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn lookup_requires_an_absolute_executable() {
        let dir = tempfile::tempdir().unwrap();
        let tool = dir.path().join("tool");
        fs::write(&tool, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755)).unwrap();
        let name = OsStr::new("tool");
        assert_eq!(look_path(name, dir.path().as_os_str()).unwrap(), tool);
        let mut unclean = dir.path().join("x/..").into_os_string();
        unclean.push("//");
        assert_eq!(
            look_path(name, &unclean).unwrap().as_os_str(),
            tool.as_os_str()
        );
        assert_eq!(look_path(tool.as_os_str(), OsStr::new("")).unwrap(), tool);
        assert_eq!(
            look_path(name, OsStr::new("/missing"))
                .unwrap_err()
                .message(),
            "exec: \"tool\": executable file not found in $PATH"
        );
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o600)).unwrap();
        let denied = look_path(tool.as_os_str(), OsStr::new("")).unwrap_err();
        assert!(denied.is(Kind::PermissionDenied));
        assert!(look_path(dir.path().as_os_str(), OsStr::new("")).is_err());
    }
}
