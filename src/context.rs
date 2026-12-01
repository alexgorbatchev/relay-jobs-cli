//! Cancellation and deadlines for blocking operations.
//!
//! Network and process work runs as tasks of one shared runtime, always bounded
//! by a [`Context`]. Locks, durable writes and process starts block, so they run
//! on blocking threads, which wait for tasks with [`block_on`]; tasks wait for
//! them with [`blocking`].

use crate::error::{Error, Result};
use std::{
    future::Future,
    sync::{Arc, Condvar, Mutex, OnceLock, PoisonError},
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use tokio_util::sync::CancellationToken;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Threads a service keeps ready, so running out of them later only delays work.
const READY_THREADS: usize = 16;

fn build() -> std::io::Result<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(4)
        // Each request and each held lock occupies a thread while it waits.
        .max_blocking_threads(512)
        // A pool that has threads queues work when the system refuses another;
        // an empty one could not.
        .thread_keep_alive(Duration::from_secs(u64::from(u32::MAX)))
        .enable_all()
        .build()
}

/// Starts the runtime, reporting a system that cannot run it.
pub fn start() -> Result<()> {
    if RUNTIME.get().is_none() {
        let runtime = build().map_err(|error| Error::system(&error).context("start threads"))?;
        // Another caller may have started one meanwhile.
        let _ = RUNTIME.set(runtime);
    }
    Ok(())
}

pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| build().expect("the process can start its threads"))
}

/// Starts the threads a service relies on before it accepts work.
pub fn prepare_service() -> Result<()> {
    start()?;
    let arrived = Arc::new((Mutex::new(0), Condvar::new()));
    let reserve = || {
        for _ in 0..READY_THREADS {
            let arrived = arrived.clone();
            runtime().spawn_blocking(move || {
                // Waiting for each other makes every task need its own thread.
                let (count, all) = &*arrived;
                let mut count = count.lock().unwrap_or_else(PoisonError::into_inner);
                *count += 1;
                all.notify_all();
                let _unused =
                    all.wait_timeout_while(count, READY_DELAY, |count| *count < READY_THREADS);
            });
        }
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(reserve))
        .map_err(|_| Error::new("start threads: resource temporarily unavailable"))
}

/// How long starting threads may take before the service goes on with fewer.
const READY_DELAY: Duration = Duration::from_millis(200);

/// Runs a future to completion from a blocking thread.
pub fn block_on<F: Future>(future: F) -> F::Output {
    runtime().block_on(future)
}

/// Runs blocking work from a task.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match runtime().spawn_blocking(work).await {
        Ok(output) => output,
        Err(error) => std::panic::resume_unwind(error.into_panic()),
    }
}

#[derive(Clone, Debug)]
pub struct Context {
    token: CancellationToken,
    deadline: Option<Instant>,
}

impl Context {
    pub fn background() -> Self {
        Self {
            token: CancellationToken::new(),
            deadline: None,
        }
    }

    /// A context that ends with this one or when it is canceled itself.
    pub fn child(&self) -> Self {
        Self {
            token: self.token.child_token(),
            deadline: self.deadline,
        }
    }

    /// A context that also ends once `limit` has passed.
    pub fn timeout(&self, limit: Duration) -> Self {
        let mut child = self.child();
        let deadline = Instant::now().checked_add(limit);
        child.deadline = match (self.deadline, deadline) {
            (Some(outer), Some(inner)) => Some(outer.min(inner)),
            (outer, inner) => outer.or(inner),
        };
        child
    }

    pub fn cancel(&self) {
        self.token.cancel();
    }

    pub fn token(&self) -> &CancellationToken {
        &self.token
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Why the context ended, if it has.
    pub fn error(&self) -> Option<Error> {
        if self.token.is_cancelled() {
            return Some(Error::canceled());
        }
        self.deadline
            .filter(|deadline| *deadline <= Instant::now())
            .map(|_| Error::deadline_exceeded())
    }

    pub fn check(&self) -> Result<()> {
        self.error().map_or(Ok(()), Err)
    }

    /// Waits for the context to end.
    pub async fn done(&self) -> Error {
        let expired = async {
            match self.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.token.cancelled() => Error::canceled(),
            () = expired => Error::deadline_exceeded(),
        }
    }

    /// Runs a future unless the context ends first.
    pub async fn run<F: Future>(&self, future: F) -> Result<F::Output> {
        tokio::select! {
            biased;
            error = self.done() => Err(error),
            output = future => Ok(output),
        }
    }

    /// Waits on a blocking thread; reports whether the whole delay passed.
    pub fn sleep(&self, delay: Duration) -> bool {
        block_on(async { self.run(tokio::time::sleep(delay)).await }).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Kind;

    #[test]
    fn services_have_threads_before_they_start() {
        prepare_service().unwrap();
        assert_eq!(block_on(blocking(|| 3)), 3);
        let panicked = std::panic::catch_unwind(|| block_on(blocking(|| panic!("inside"))));
        assert!(panicked.is_err());
    }

    #[test]
    fn children_end_with_their_parent_and_keep_the_nearest_deadline() {
        let parent = Context::background();
        assert!(parent.check().is_ok() && parent.deadline().is_none());
        let child = parent.timeout(Duration::from_secs(60));
        let grandchild = child.timeout(Duration::from_secs(120));
        assert_eq!(grandchild.deadline(), child.deadline());
        assert!(grandchild.sleep(Duration::from_millis(1)));
        let short = grandchild.timeout(Duration::from_millis(5));
        assert!(!short.sleep(Duration::from_secs(60)));
        assert!(short.error().unwrap().is(Kind::DeadlineExceeded));
        child.cancel();
        assert!(grandchild.error().unwrap().is(Kind::Canceled));
        assert!(parent.error().is_none());
        assert!(block_on(grandchild.done()).is(Kind::Canceled));
        assert!(child.token().is_cancelled());
        // An unrepresentable limit leaves the outer deadline in force.
        let unlimited = parent.timeout(Duration::MAX);
        assert!(unlimited.deadline().is_none());
    }
}
