//! Durable receipts and the native locks that guard them.

use super::model::{Record, valid_id, workspace_key};
use crate::{
    durable,
    error::{Error, Kind, Result},
    json, paths,
    timestamp::Timestamp,
};
use rustix::fs::FlockOperation;
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

/// A lock held until it is dropped, or, once shared, until every process that
/// inherited its descriptor has exited.
#[derive(Debug)]
pub struct Lock {
    file: File,
    shared: AtomicBool,
}

impl Lock {
    /// Takes a lock, failing with [`Kind::LockBusy`] when it is held elsewhere.
    pub fn try_acquire(path: &Path) -> Result<Self> {
        Self::acquire(path, FlockOperation::NonBlockingLockExclusive)
    }

    /// Takes a lock, waiting for its holder.
    pub fn wait(path: &Path) -> Result<Self> {
        Self::acquire(path, FlockOperation::LockExclusive)
    }

    fn acquire(path: &Path, how: FlockOperation) -> Result<Self> {
        if let Some(parent) = path.parent() {
            durable::ensure_directory(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .map_err(|error| Error::path("open", path, &error))?;
        rustix::io::retry_on_intr(|| rustix::fs::flock(&file, how))
            .map_err(|error| Error::system(&io::Error::from(error)))?;
        Ok(Self {
            file,
            shared: AtomicBool::new(false),
        })
    }

    /// The descriptor a child is about to inherit.
    pub fn share(&self) -> io::Result<File> {
        self.shared.store(true, Ordering::Relaxed);
        self.file.try_clone()
    }

    /// Ends the lock although a child has held it: the child is known to have
    /// finished with it.
    pub fn release(self) {
        self.shared.store(false, Ordering::Relaxed);
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        // Unlocking instead of only closing keeps an unrelated child that is
        // just being started from extending the lock by its copy.
        if !self.shared.load(Ordering::Relaxed) {
            let _ = rustix::fs::flock(&self.file, FlockOperation::Unlock);
        }
    }
}

#[derive(Clone, Debug)]
pub struct Store {
    pub dir: PathBuf,
}

impl Store {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn path(&self, id: &str, name: &str) -> PathBuf {
        paths::join(&self.dir, Path::new("jobs").join(id).join(name))
    }

    /// Guards a source checkout's workspace against a second reservation,
    /// receiver or execution.
    pub fn workspace_lock(&self, source: &str) -> Result<Lock> {
        Lock::try_acquire(&paths::join(
            &self.dir,
            format!("workspaces/{}.lock", workspace_key(source)),
        ))
    }

    /// Guards one job's receipt.
    pub fn record_lock(&self, id: &str) -> Result<Lock> {
        Lock::wait(&self.path(id, "job.lock"))
    }

    pub fn get(&self, id: &str) -> Result<Record> {
        if !valid_id(id) {
            return Err(Error::new("invalid job ID"));
        }
        let record: Record = json::read_file(&self.path(id, "record.json"))?;
        if record.id() != id {
            return Err(Error::new(format!("job {id} has a mismatched receipt ID")));
        }
        Ok(record)
    }

    /// Persists a receipt with the current time as its update time. The
    /// caller's copy keeps the time it had.
    pub fn put(&self, record: &Record) -> Result<()> {
        self.put_owned(record.clone()).map(drop)
    }

    /// Returns the exact receipt that was persisted, including the update time.
    pub(super) fn put_owned(&self, mut record: Record) -> Result<Record> {
        record.request.validate()?;
        record.updated = Timestamp::utc();
        self.replace(&record)?;
        Ok(record)
    }

    /// Persists a receipt without changing its update time.
    pub fn replace(&self, record: &Record) -> Result<()> {
        json::write_file(&self.path(record.id(), "record.json"), record)
    }

    /// Every receipt, in ID order. A job directory without a receipt is an
    /// unfinished submission unless its execution marker shows that it ran.
    pub fn list(&self) -> Result<Vec<Record>> {
        let jobs = paths::join(&self.dir, "jobs");
        let entries = match fs::read_dir(&jobs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(Error::path("open", &jobs, &error)),
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| Error::path("readdirent", &jobs, &error))?;
            let kind = entry
                .file_type()
                .map_err(|error| Error::path("lstat", &entry.path(), &error))?;
            if kind.is_dir() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort_unstable();
        let mut records = Vec::with_capacity(names.len());
        for name in names {
            match self.get(&name) {
                Ok(record) => records.push(record),
                Err(error) if error.is(Kind::NotFound) && !self.started(&name) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(records)
    }

    fn started(&self, id: &str) -> bool {
        !matches!(
            fs::metadata(self.path(id, "started")),
            Err(error) if error.kind() == io::ErrorKind::NotFound
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{super::model::*, *};
    use std::os::unix::fs::MetadataExt;

    fn record() -> Record {
        Record {
            request: Request {
                id: new_id(),
                source: "/src".into(),
                display_name: None,
                spec: Spec {
                    command: vec!["true".into()],
                    ..Spec::default()
                },
            },
            state: QUEUED.into(),
            ..Record::default()
        }
    }

    #[test]
    fn receipts_round_trip_with_private_modes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path().join("state"));
        assert!(store.list().unwrap().is_empty());
        let record = record();
        store.put(&record).unwrap();
        let stored = store.get(record.id()).unwrap();
        assert_eq!(stored.request, record.request);
        assert!(record.updated.is_zero() && !stored.updated.is_zero());
        assert_eq!(store.list().unwrap().len(), 1);
        let path = store.path(record.id(), "record.json");
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        assert_eq!(
            fs::metadata(store.path(record.id(), "")).unwrap().mode() & 0o777,
            0o700
        );
        assert_eq!(store.get("..").unwrap_err().message(), "invalid job ID");
        assert!(store.get(&new_id()).unwrap_err().is(Kind::NotFound));
        assert!(store.put(&Record::default()).is_err());
        let other = new_id();
        fs::create_dir_all(store.path(&other, "")).unwrap();
        fs::copy(path, store.path(&other, "record.json")).unwrap();
        assert!(
            store
                .get(&other)
                .unwrap_err()
                .message()
                .contains("mismatched receipt ID")
        );
    }

    #[test]
    fn locks_exclude_each_other_until_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let held = store.workspace_lock("/src").unwrap();
        let busy = store.workspace_lock("/src").unwrap_err();
        assert!(busy.is(Kind::LockBusy));
        assert_eq!(busy.message(), "resource temporarily unavailable");
        drop(held);
        store.workspace_lock("/src").unwrap();
        assert!(Lock::try_acquire(dir.path()).is_err());
        let file = dir.path().join("file");
        fs::write(&file, "x").unwrap();
        assert!(Lock::try_acquire(&file.join("child")).is_err());
        let shared = store.record_lock(&new_id()).unwrap();
        let inherited = shared.share().unwrap();
        drop(shared);
        assert!(rustix::fs::flock(&inherited, FlockOperation::NonBlockingLockExclusive).is_ok());
        let held = store.workspace_lock("/shared").unwrap();
        let inherited = held.share().unwrap();
        drop(held);
        assert!(store.workspace_lock("/shared").is_err());
        drop(inherited);
        let held = store.workspace_lock("/shared").unwrap();
        let _inherited = held.share().unwrap();
        held.release();
        store.workspace_lock("/shared").unwrap();
    }

    #[test]
    fn listing_ignores_unfinished_submissions_but_not_lost_executions() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let orphan = new_id();
        fs::create_dir_all(store.path(&orphan, "")).unwrap();
        fs::write(dir.path().join("jobs/note"), "").unwrap();
        assert!(store.list().unwrap().is_empty());
        fs::write(store.path(&orphan, "started"), "").unwrap();
        assert!(store.list().is_err());
        let file = dir.path().join("file");
        fs::write(&file, "").unwrap();
        assert!(Store::new(&file).list().is_err());
    }
}
