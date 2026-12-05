//! Source synchronization into a reserved workspace.

use super::{
    model::{PREPARED, Record},
    store::{Lock, Store},
    transport::{Transport, share_lock},
};
use crate::{
    context::{Context, block_on},
    error::{Error, Result},
    process,
};
use hyper::Method;
use std::{ffi::OsString, path::Path, process::Stdio, time::Duration};

/// How often a running synchronization renews its reservation.
pub const LEASE_REFRESH: Duration = Duration::from_secs(30);

// Allow a worker to drain requests and relaunch before giving up on its lease.
const RENEW_WINDOW: Duration = Duration::from_secs(25);
const RENEW_RETRY: Duration = Duration::from_millis(500);

/// Synchronizes while keeping the worker's reservation alive. A brief worker
/// outage is retried on the same reservation before it can stop the transfer.
pub async fn sync_workspace(
    context: &Context,
    transport: &Transport,
    record: &Record,
    refresh: Duration,
) -> Result<()> {
    renew(context, transport, record).await?;
    let context = context.child();
    let lease = async {
        while context.run(tokio::time::sleep(refresh)).await.is_ok() {
            if let Err(error) = renew(&context, transport, record).await {
                if context.error().is_some() {
                    return Ok(());
                }
                context.cancel();
                return Err(error);
            }
        }
        Ok(())
    };
    let transfer = async {
        let synced = transport.sync(&context, record).await;
        context.cancel();
        synced
    };
    let (lease, synced) = tokio::join!(lease, transfer);
    lease.and(synced)
}

async fn renew(context: &Context, transport: &Transport, record: &Record) -> Result<()> {
    let context = context.timeout(RENEW_WINDOW);
    loop {
        let result: Result<Record> = transport
            .fetch(&context, Method::POST, "/jobs", Some(&record.request))
            .await;
        match result {
            Ok(renewed) if renewed.state == PREPARED => return Ok(()),
            Ok(renewed) => {
                return Err(Error::new(format!(
                    "source-sync reservation is {}",
                    renewed.state
                )));
            }
            Err(error) => {
                if error.api_status().is_some()
                    || context.run(tokio::time::sleep(RENEW_RETRY)).await.is_err()
                {
                    return Err(error.context("renew source-sync reservation"));
                }
            }
        }
    }
}

/// Binds a transfer to its reserved workspace, holding a native lock even if
/// the reservation expires meanwhile.
pub fn sync_guard(store: &Store, id: &str) -> Result<(Lock, Record)> {
    let record = store.get(id)?;
    let guard = store.workspace_lock(&record.request.source)?;
    let lock = store.record_lock(id)?;
    let record = store.get(id)?;
    drop(lock);
    if record.state != PREPARED || record.lease_expired() {
        return Err(Error::new("source-sync reservation is not active"));
    }
    Ok((guard, record))
}

/// Streams of a receiver: the coordinator's rsync is at the other end.
pub struct Streams {
    pub input: Stdio,
    pub output: Stdio,
    pub errors: Stdio,
}

impl Streams {
    pub fn inherited() -> Self {
        Self {
            input: Stdio::inherit(),
            output: Stdio::inherit(),
            errors: Stdio::inherit(),
        }
    }
}

/// Runs the rsync receiver a coordinator asked for over SSH, with the rsync the
/// worker verified rather than the one on the SSH command's search path.
pub fn sync_receive(
    context: &Context,
    store: &Store,
    id: &str,
    args: &[OsString],
    streams: Streams,
) -> Result<()> {
    let (guard, record) = sync_guard(store, id)?;
    // With --protect-args, rsync sends destination paths inside its protocol.
    // The authenticated coordinator supplies that destination from this reservation.
    let receives = args.len() >= 2
        && args[0] == "--server"
        && !args.iter().any(|argument| argument == "--sender");
    if !receives {
        return Err(Error::new("reserved sync requires an rsync receiver"));
    }
    let rsync = Path::new(&record.sync_rsync);
    if !rsync.is_absolute() {
        return Err(Error::new("source-sync reservation has no verified rsync"));
    }
    let receiver = |error: Error| error.context("rsync receiver");
    context.check().map_err(receiver)?;
    let mut command = std::process::Command::new(rsync);
    command
        .args(args)
        .current_dir(&record.workspace)
        .stdin(streams.input)
        .stdout(streams.output)
        .stderr(streams.errors);
    share_lock(&mut command, &guard)?;
    let mut child = process::spawn(&mut command, rsync.as_os_str())
        .map_err(|error| receiver(process::start_error(rsync.as_os_str(), &error)))?;
    block_on(async {
        let status = match context.run(child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                // It may exit on its own meanwhile; only its status matters.
                let _ = child.kill();
                child.wait().await
            }
        };
        match status {
            Ok(status) if status.success() => {
                guard.release();
                Ok(())
            }
            Ok(status) => Err(receiver(Error::exit(status))),
            Err(error) => Err(receiver(Error::system(&error))),
        }
    })
}
