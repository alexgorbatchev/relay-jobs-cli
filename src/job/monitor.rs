//! Following one job from submission to its terminal receipt.

use super::{
    coordinator::Coordinator,
    model::{
        CANCELED, CANCELED_EXIT, CANCELING, FAILED, INFRASTRUCTURE_EXIT, POLL_INTERVAL, PREPARED,
        QUEUED, Record, SYNCING,
    },
};
use crate::{
    context::Context,
    error::{Kind, Result},
    log,
};

impl Coordinator {
    pub fn run(&self, context: &Context, mut record: Record) -> Result<()> {
        if record.state == SYNCING {
            return self.abandon_sync(context, record);
        }
        while context.error().is_none() {
            match record.state.as_str() {
                QUEUED => {
                    if let Err(error) = self.assign(context, &mut record) {
                        if context.error().is_some() {
                            return Ok(());
                        }
                        record.finish(FAILED, INFRASTRUCTURE_EXIT);
                        record.error = error.message().to_owned();
                        return self.store.put(&record);
                    }
                }
                CANCELING => match self.cancel_worker(context, &record) {
                    Ok(()) => {
                        record.finish(CANCELED, CANCELED_EXIT);
                        record.error.clear();
                        return self.store.put(&record);
                    }
                    Err(error) if error.is(Kind::LogsPending) => {}
                    Err(error) => {
                        let message = format!("cancellation unconfirmed: {error}");
                        self.save_error(&mut record, &message)?;
                    }
                },
                _ => match self.observe(context, &mut record) {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(error) => self.save_error(&mut record, error.message())?,
                },
            }
            context.sleep(POLL_INTERVAL);
        }
        Ok(())
    }

    /// Fails a job whose synchronization a restart interrupted. Its command was
    /// never submitted.
    fn abandon_sync(&self, context: &Context, mut record: Record) -> Result<()> {
        record.finish(FAILED, INFRASTRUCTURE_EXIT);
        record.error = "coordinator interrupted source sync; command was not submitted".into();
        if let Some(worker) = self.find_worker(&record.worker) {
            let target = format!("/jobs/{}/cancel", record.id());
            if let Err(error) = worker.post(context, &target) {
                record.error = format!(
                    "{}; reservation expires automatically: {error}",
                    record.error
                );
            }
        }
        self.store.put(&record)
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
        *record = latest;
        if changed {
            self.store.put(record)?;
        }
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

    fn save_error(&self, record: &mut Record, message: &str) -> Result<()> {
        if record.error == message {
            return Ok(());
        }
        record.error = message.to_owned();
        self.store.put(record)
    }
}
