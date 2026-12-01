//! Following one job from submission to its terminal receipt.
//!
//! Monitors are tasks, so waiting jobs cost no threads. Running out of threads,
//! processes, descriptors or memory delays a job; it never ends its monitor.

use super::{
    coordinator::{Coordinator, Seen},
    model::{
        CANCELED, CANCELED_EXIT, CANCELING, FAILED, INFRASTRUCTURE_EXIT, POLL_INTERVAL, PREPARED,
        QUEUED, Record, SYNCING,
    },
};
use crate::{
    context::{Context, blocking},
    error::{Error, Kind, Result},
    log,
};
use std::{sync::Arc, time::Duration};

/// How long a monitor waits after the system refused it resources.
const PRESSURE_DELAY: Duration = Duration::from_millis(500);

impl Coordinator {
    pub async fn run(self: Arc<Self>, context: Context, mut record: Record) -> Result<()> {
        let mut seen = Seen::default();
        if record.state == SYNCING {
            record = self.abandon_sync(&context, record).await;
            return self.persist(&context, &record).await;
        }
        while context.error().is_none() {
            let (next, step) = self.step(&context, record, &mut seen).await;
            record = next;
            let delay = match step {
                Ok(true) => return Ok(()),
                Ok(false) => POLL_INTERVAL,
                Err(error) if error.is(Kind::Exhausted) => {
                    report_pressure(&record, &error);
                    PRESSURE_DELAY
                }
                Err(error) => return Err(error),
            };
            // The loop condition sees an ended context.
            let _ = context.run(tokio::time::sleep(delay)).await;
        }
        Ok(())
    }

    /// Advances a job once; reports whether its monitor is done.
    async fn step(
        self: &Arc<Self>,
        context: &Context,
        mut record: Record,
        seen: &mut Seen,
    ) -> (Record, Result<bool>) {
        match record.state.as_str() {
            QUEUED => {
                let Err(error) = self.assign(context, &mut record, seen).await else {
                    return (record, Ok(false));
                };
                if context.error().is_some() {
                    return (record, Ok(true));
                }
                if error.is(Kind::Exhausted) {
                    return (record, Err(error));
                }
                record.finish(FAILED, INFRASTRUCTURE_EXIT);
                record.error = error.message().to_owned();
                let saved = self.persist(context, &record).await;
                (record, saved.map(|()| true))
            }
            CANCELING => {
                let canceled = self
                    .detached(context, record, |coordinator, context, record| {
                        coordinator.cancel_worker(context, record)
                    })
                    .await;
                self.after_cancel(context, canceled).await
            }
            _ => {
                let (record, observed) = self
                    .detached(context, record, |coordinator, context, record| {
                        coordinator.observe(context, record)
                    })
                    .await;
                match observed {
                    Err(error) if !error.is(Kind::Exhausted) => {
                        let message = error.message().to_owned();
                        self.save_error(record, &message).await
                    }
                    observed => (record, observed),
                }
            }
        }
    }

    async fn after_cancel(
        self: &Arc<Self>,
        context: &Context,
        (mut record, canceled): (Record, Result<()>),
    ) -> (Record, Result<bool>) {
        match canceled {
            Ok(()) => {
                record.finish(CANCELED, CANCELED_EXIT);
                record.error.clear();
                let saved = self.persist(context, &record).await;
                (record, saved.map(|()| true))
            }
            Err(error) if error.is(Kind::LogsPending) => (record, Ok(false)),
            Err(error) if error.is(Kind::Exhausted) => (record, Err(error)),
            Err(error) => {
                let message = format!("cancellation unconfirmed: {error}");
                self.save_error(record, &message).await
            }
        }
    }

    /// Runs a blocking step on a copy of the job and returns it.
    async fn detached<T: Send + 'static>(
        self: &Arc<Self>,
        context: &Context,
        mut record: Record,
        work: impl FnOnce(&Self, &Context, &mut Record) -> Result<T> + Send + 'static,
    ) -> (Record, Result<T>) {
        let (coordinator, context) = (self.clone(), context.clone());
        blocking(move || {
            let result = work(&coordinator, &context, &mut record);
            (record, result)
        })
        .await
    }

    /// Saves a receipt, waiting as long as only resources are missing.
    pub async fn persist(self: &Arc<Self>, context: &Context, record: &Record) -> Result<()> {
        loop {
            let (store, copy) = (self.store.clone(), record.clone());
            match blocking(move || store.put(&copy)).await {
                Err(error) if error.is(Kind::Exhausted) => {
                    report_pressure(record, &error);
                    context.run(tokio::time::sleep(PRESSURE_DELAY)).await?;
                }
                result => return result,
            }
        }
    }

    /// Fails a job whose synchronization a restart interrupted. Its command was
    /// never submitted.
    async fn abandon_sync(&self, context: &Context, mut record: Record) -> Record {
        record.finish(FAILED, INFRASTRUCTURE_EXIT);
        record.error = "coordinator interrupted source sync; command was not submitted".into();
        if let Some(worker) = self.find_worker(&record.worker) {
            let target = format!("/jobs/{}/cancel", record.id());
            if let Err(error) = worker.notify(context, &target).await {
                record.error = format!(
                    "{}; reservation expires automatically: {error}",
                    record.error
                );
            }
        }
        record
    }

    /// Reads the worker's receipt and collects new output; reports whether the
    /// job is finished.
    pub fn observe(&self, context: &Context, record: &mut Record) -> Result<bool> {
        let mut latest = self.status(context, record).map_err(|error| {
            error.context("worker status unavailable; job will not be replayed")
        })?;
        if latest.state == PREPARED {
            let id = record.id();
            if record.worker == "local" {
                self.local.start(context, id)?;
            } else {
                self.worker(record)?
                    .post(context, &format!("/jobs/{id}/start"))?;
            }
            return Ok(false);
        }
        match self.copy_logs(context, record) {
            Ok(()) => {}
            Err(error) if error.is(Kind::LogsPending) => return Ok(false),
            Err(error) => return Err(error.context("log retrieval")),
        }
        latest.worker.clone_from(&record.worker);
        latest.submitted = record.submitted;
        // The coordinator owns submission time; the worker creates its receipt later.
        latest.created = record.created;
        let changed = latest.state != record.state
            || latest.exit_code != record.exit_code
            || latest.error != record.error;
        if changed {
            // Only a saved receipt counts as seen, so a failed save is repeated.
            self.store.put(&latest)?;
        }
        *record = latest;
        if record.terminal()
            && let Err(error) = self.acknowledge_logs(context, record)
        {
            // Maintenance retries from the durable terminal receipt. Output
            // collection completed before any acknowledgment.
            log::warn(
                "output acknowledgment pending",
                &[("id", record.id()), ("error", error.message())],
            );
        }
        Ok(record.terminal())
    }

    async fn save_error(
        self: &Arc<Self>,
        mut record: Record,
        message: &str,
    ) -> (Record, Result<bool>) {
        if record.error == message {
            return (record, Ok(false));
        }
        let mut changed = record.clone();
        changed.error = message.to_owned();
        let (store, copy) = (self.store.clone(), changed.clone());
        let saved = blocking(move || store.put(&copy)).await;
        if saved.is_ok() {
            record = changed;
        }
        (record, saved.map(|()| false))
    }
}

fn report_pressure(record: &Record, error: &Error) {
    log::warn(
        "waiting for system resources",
        &[("id", record.id()), ("error", error.message())],
    );
}
