//! Source synchronization into a reserved workspace.

use super::{
    model::{PREPARED, Record},
    store::{Lock, Store},
    transport::{Transport, share_lock},
};
use crate::{
    context::{Context, block_on},
    error::{Error, Result},
};
use hyper::Method;
use std::{ffi::OsString, path::Path, process::Stdio, time::Duration};

/// How often a running synchronization renews its reservation.
pub const LEASE_REFRESH: Duration = Duration::from_secs(30);

/// Synchronizes while keeping the worker's reservation alive. A reservation
/// that cannot be renewed stops the transfer.
pub fn sync_workspace(
    context: &Context,
    transport: &Transport,
    record: &Record,
    refresh: Duration,
) -> Result<()> {
    let renew = |context: &Context| -> Result<()> {
        let renewed: Record = transport
            .call(context, Method::POST, "/jobs", Some(&record.request))
            .map_err(|error| error.context("renew source-sync reservation"))?;
        if renewed.state != PREPARED {
            return Err(Error::new(format!(
                "source-sync reservation is {}",
                renewed.state
            )));
        }
        Ok(())
    };
    renew(context)?;
    let context = context.child();
    std::thread::scope(|scope| {
        let lease = scope.spawn(|| {
            while context.sleep(refresh) {
                if let Err(error) = renew(&context) {
                    if context.error().is_some() {
                        return Ok(());
                    }
                    context.cancel();
                    return Err(error);
                }
            }
            Ok(())
        });
        let synced = transport.sync(&context, record);
        context.cancel();
        let lease = lease.join().unwrap_or_else(|panic| {
            std::panic::resume_unwind(panic);
        });
        lease.and(synced)
    })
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
    let mut command = tokio::process::Command::new(rsync);
    command
        .args(args)
        .current_dir(&record.workspace)
        .stdin(streams.input)
        .stdout(streams.output)
        .stderr(streams.errors);
    share_lock(&mut command, &guard)?;
    block_on(async {
        let mut child = command
            .spawn()
            .map_err(|error| receiver(Error::path("fork/exec", rsync, &error)))?;
        let status = match context.run(child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                // It may exit on its own meanwhile; only its status matters.
                let _ = child.start_kill();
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
