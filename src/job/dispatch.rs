//! Durable dispatch pause and the jobs still handing off to a worker.

use crate::{
    context::Context,
    durable,
    error::{Error, Result},
    json::{Shape, Shaped},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs, io,
    path::Path,
    sync::{Mutex, PoisonError},
};
use tokio::sync::watch;

#[derive(Clone, Copy, Default, PartialEq)]
enum Mode {
    #[default]
    Open,
    Changing,
    Paused,
}

#[derive(Default)]
struct State {
    mode: Mode,
    in_flight: HashSet<String>,
}

#[derive(Deserialize, Serialize)]
pub struct DispatchStatus {
    pub paused: bool,
    pub ready: bool,
    pub in_flight: usize,
}

impl Shaped for DispatchStatus {
    const SHAPE: Shape = Shape::Object(&[
        ("paused", Shape::Leaf),
        ("ready", Shape::Leaf),
        ("in_flight", Shape::Leaf),
    ]);
}

#[derive(Default)]
pub(super) struct Dispatch {
    state: watch::Sender<State>,
    /// Serializes policy writes without holding up status or job monitors.
    writes: Mutex<()>,
}

impl Dispatch {
    pub(super) fn restore(&self, directory: &Path) -> Result<()> {
        let path = directory.join("dispatch");
        let mode = match fs::read(&path) {
            Ok(data) if data == b"paused\n" => Mode::Paused,
            Ok(data) if data == b"open\n" => Mode::Open,
            Ok(_) => return Err(Error::new("invalid saved dispatch policy")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Mode::Open,
            Err(error) => return Err(Error::path("read", &path, &error)),
        };
        self.state.send_modify(|state| state.mode = mode);
        Ok(())
    }

    pub(super) fn set(&self, directory: &Path, paused: bool) -> Result<DispatchStatus> {
        let _write = self.writes.lock().unwrap_or_else(PoisonError::into_inner);
        let (mode, data) = if paused {
            (Mode::Paused, b"paused\n".as_slice())
        } else {
            (Mode::Open, b"open\n".as_slice())
        };
        if self.state.borrow().mode != mode {
            // Close admission before touching disk. Until the write succeeds,
            // status cannot promise that the pause will survive a restart.
            self.state.send_modify(|state| state.mode = Mode::Changing);
            durable::write_file(&directory.join("dispatch"), data, 0o600)?;
            self.state.send_modify(|state| state.mode = mode);
        }
        Ok(self.status())
    }

    pub(super) fn status(&self) -> DispatchStatus {
        let state = self.state.borrow();
        DispatchStatus {
            paused: state.mode != Mode::Open,
            ready: state.mode == Mode::Paused && state.in_flight.is_empty(),
            in_flight: state.in_flight.len(),
        }
    }

    pub(super) async fn admit(&self, context: &Context, id: &str) -> Result<()> {
        let mut watch = self.state.subscribe();
        loop {
            context
                .run(watch.wait_for(|state| state.mode == Mode::Open))
                .await?
                .map_err(|_| Error::new("dispatch stopped"))?;
            // Check with the same lock that closes admission. A concurrent
            // pause either sees this job or wins and sends it back to sleep.
            if self.state.send_if_modified(|state| {
                if state.mode != Mode::Open {
                    return false;
                }
                state.in_flight.insert(id.to_owned());
                true
            }) {
                return Ok(());
            }
        }
    }

    pub(super) fn recover(&self, id: &str) {
        self.state
            .send_if_modified(|state| state.in_flight.insert(id.to_owned()));
    }

    pub(super) fn settle(&self, id: &str) {
        self.state
            .send_if_modified(|state| state.in_flight.remove(id));
    }

    pub(super) fn in_flight(&self, id: &str) -> bool {
        self.state.borrow().in_flight.contains(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::block_on;
    use std::time::Duration;

    #[test]
    fn failed_policy_write_closes_admission_without_promising_restart_readiness() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dispatch");
        fs::create_dir(&path).unwrap();
        let dispatch = Dispatch::default();
        assert!(dispatch.set(dir.path(), true).is_err());
        assert!(dispatch.status().paused);
        assert!(!dispatch.status().ready);
        let context = Context::background().timeout(Duration::from_millis(10));
        assert!(block_on(dispatch.admit(&context, "job")).is_err());
        assert!(dispatch.restore(dir.path()).is_err());

        fs::remove_dir(&path).unwrap();
        assert!(dispatch.set(dir.path(), true).unwrap().ready);
        let restarted = Dispatch::default();
        restarted.restore(dir.path()).unwrap();
        assert!(restarted.status().ready);
        assert!(!restarted.set(dir.path(), false).unwrap().paused);
        dispatch.restore(dir.path()).unwrap();
        assert!(!dispatch.status().paused);

        fs::write(path, "corrupt").unwrap();
        assert!(dispatch.restore(dir.path()).is_err());
    }
}
