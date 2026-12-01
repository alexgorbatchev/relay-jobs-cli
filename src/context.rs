//! Cancellation and deadlines for blocking operations.
//!
//! Job logic runs on ordinary threads because its locks and durable writes
//! block. Network and process work runs on one shared runtime that those
//! threads wait on, always bounded by a [`Context`].

use crate::error::{Error, Result};
use std::{
    future::Future,
    sync::LazyLock,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use tokio_util::sync::CancellationToken;

static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .worker_threads(4)
        // Each request and each held lock occupies a thread while it waits.
        .max_blocking_threads(4096)
        .enable_all()
        .build()
        .expect("the process can start its worker threads")
});

pub fn runtime() -> &'static Runtime {
    &RUNTIME
}

/// Runs a future to completion from a blocking thread.
pub fn block_on<F: Future>(future: F) -> F::Output {
    RUNTIME.block_on(future)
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
