//! Following one job from submission to its terminal receipt.
//!
//! Each unfinished job has one task. It never blocks: disk work and the native
//! manager run on blocking threads. A step that fails is tried again, so a job
//! is never left without its monitor.

use super::{
    coordinator::{Coordinator, Seen},
    model::{
        CANCELED, CANCELED_EXIT, CANCELING, FAILED, INFRASTRUCTURE_EXIT, POLL_INTERVAL, PREPARED,
        QUEUED, RUNNING, Record, SYNCING,
    },
};
use crate::{
    context::{Context, blocking},
    error::{Kind, Result},
    log,
};
use std::{sync::Arc, time::Duration};

/// How long a monitor waits before repeating a step that failed, or asking a
/// worker that did not answer.
const RETRY_DELAY: Duration = Duration::from_millis(500);

impl Coordinator {
    /// Follows a job until it is finished or the context ends, and returns what
    /// is known about it then.
    pub async fn run(self: Arc<Self>, context: Context, mut record: Record) -> Record {
        let mut seen = Seen::default();
        if record.state == SYNCING {
            self.abandon_sync(&context, &mut record).await;
        }
        let mut reported = false;
        while context.error().is_none() {
            let step = self.step(&context, &mut record, &mut seen).await;
            if step.is_ok() && (record.state == QUEUED || record.terminal()) {
                self.dispatch.settle(record.id());
            }
            let delay = match step {
                Ok(true) => break,
                Ok(false) => {
                    reported = false;
                    if record.state == QUEUED && seen.awaits_worker() {
                        RETRY_DELAY
                    } else {
                        POLL_INTERVAL
                    }
                }
                Err(error) => {
                    if !reported {
                        log::error(
                            "job monitor",
                            &[("id", record.id()), ("error", error.message())],
                        );
                        reported = true;
                    }
                    RETRY_DELAY
                }
            };
            // The loop condition sees an ended context.
            let _ = context.run(tokio::time::sleep(delay)).await;
        }
        record
    }

    /// Advances a job once; reports whether its monitor is done.
    async fn step(
        self: &Arc<Self>,
        context: &Context,
        record: &mut Record,
        seen: &mut Seen,
    ) -> Result<bool> {
        if record.terminal() {
            // Saving its end failed before.
            self.save(record).await?;
            return Ok(true);
        }
        match record.state.as_str() {
            QUEUED => {
                let assigned = async {
                    self.dispatch.admit(context, record.id()).await?;
                    self.assign(context, record, seen).await
                };
                let Err(error) = assigned.await else {
                    return Ok(false);
                };
                if context.error().is_some() {
                    return Ok(true);
                }
                record.finish(FAILED, INFRASTRUCTURE_EXIT);
                record.error = error.message().to_owned();
                self.save(record).await?;
                Ok(true)
            }
            CANCELING => match self.cancel_worker(context, record).await {
                Ok(()) => {
                    record.finish(CANCELED, CANCELED_EXIT);
                    record.error.clear();
                    self.save(record).await?;
                    Ok(true)
                }
                Err(error) if error.is(Kind::LogsPending) => Ok(false),
                Err(error) => {
                    let message = format!("cancellation unconfirmed: {error}");
                    self.save_error(record, &message).await
                }
            },
            _ => match self.observe(context, record).await {
                Ok(done) => Ok(done),
                Err(error) => self.save_error(record, error.message()).await,
            },
        }
    }

    /// Saves a receipt from a task.
    pub async fn save(&self, record: &Record) -> Result<()> {
        self.save_owned(record.clone()).await.map(drop)
    }

    pub(super) async fn save_owned(&self, record: Record) -> Result<Record> {
        let store = self.store.clone();
        blocking(move || store.put_owned(record)).await
    }

    /// Fails a job whose synchronization a restart interrupted. Its command was
    /// never submitted.
    async fn abandon_sync(&self, context: &Context, record: &mut Record) {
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
    }

    /// Reads the worker's receipt and collects new output; reports whether the
    /// job is finished.
    pub async fn observe(self: &Arc<Self>, context: &Context, record: &mut Record) -> Result<bool> {
        let mut latest = self.status(context, record).await.map_err(|error| {
            error.context("worker status unavailable; job will not be replayed")
        })?;
        if latest.state == PREPARED {
            if !self.dispatch.in_flight(record.id()) {
                return Err(crate::error::Error::new(
                    "worker returned to a reservation after start",
                ));
            }
            self.start_prepared(context, record).await?;
            return Ok(false);
        }
        if latest.state == RUNNING || latest.terminal() {
            // Execution is independent of the daemons now. Output collection
            // can resume from the same job after a restart.
            self.dispatch.settle(record.id());
        }
        match self.copy_logs(context, record).await {
            Ok(()) => {}
            Err(error) if error.is(Kind::LogsPending) => return Ok(false),
            Err(error) => return Err(error.context("log retrieval")),
        }
        latest.worker.clone_from(&record.worker);
        latest.submitted = record.submitted;
        // Only execution is measured on the worker. Keep the coordinator's
        // observations even when the first poll already finds a terminal job.
        latest.created = record.created;
        latest.timings.queue_ms = record.timings.queue_ms;
        latest.timings.sync_ms = record.timings.sync_ms;
        if latest.terminal() && !self.copy_artifacts(context, &mut latest).await? {
            return Ok(false);
        }
        let changed = latest.state != record.state
            || latest.exit_code != record.exit_code
            || latest.error != record.error;
        if changed {
            // Only a saved receipt counts as seen, so a failed save is repeated.
            latest = self.save_owned(latest).await?;
        }
        *record = latest;
        if record.terminal()
            && let Err(error) = self.acknowledge_logs(context, record).await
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

    async fn start_prepared(&self, context: &Context, record: &Record) -> Result<()> {
        let id = record.id().to_owned();
        if record.worker == "local" {
            let (local, context) = (self.local.clone(), context.clone());
            return blocking(move || local.start(&context, &id)).await.map(drop);
        }
        self.worker(record)?
            .notify(context, &format!("/jobs/{id}/start"))
            .await
    }

    async fn save_error(&self, record: &mut Record, message: &str) -> Result<bool> {
        if record.error != message {
            let mut changed = record.clone();
            changed.error = message.to_owned();
            self.save(&changed).await?;
            *record = changed;
        }
        Ok(false)
    }
}
