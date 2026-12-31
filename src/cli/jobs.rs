//! Commands that submit, follow and inspect jobs.

use super::{Session, args::Parsed, origin::origin, output};
use crate::{
    context::Context,
    error::{Error, Kind, Result},
    job::{
        config::Project,
        logs::STREAMS,
        model::{
            CANCEL_TIMEOUT, CANCELED_EXIT, CONNECT_TIMEOUT, FOLLOW_TIMEOUT, ORIGIN, POLL_INTERVAL,
            Record, Request, Spec, Summary, WorkerReceipt, new_id,
        },
        rpc::{LOG_CHUNK, Rpc},
    },
    json, paths,
};
use hyper::Method;
use std::{ffi::OsString, path::Path};

/// How many chunks one stream may print before the other gets a turn.
const CHUNKS_PER_TURN: usize = 8;

/// How many receipts a listing shows unless told otherwise.
pub(super) const LISTED_JOBS: i64 = 50;

fn lossy(text: &OsString) -> String {
    text.to_string_lossy().into_owned()
}

/// A source is uploaded whole, so one holding the home directory would copy
/// the user's keys and settings to a worker.
fn refuse_home(source: &Path) -> Result<()> {
    // Without a home directory there is nothing to compare against.
    let Ok(home) = paths::home().and_then(|home| paths::resolve_symlinks(&home)) else {
        return Ok(());
    };
    if home.starts_with(source) {
        return Err(Error::new(format!(
            "source {} contains your home directory; run from a project directory or pass --source",
            source.display()
        )));
    }
    Ok(())
}

/// Builds the request a submission asks for.
fn request(parsed: &Parsed, named: bool) -> Result<Request> {
    let source = parsed.text("source").unwrap_or(".".as_ref());
    let source = paths::resolve_symlinks(&paths::absolute(Path::new(source))?)?;
    refuse_home(&source)?;
    let mut spec = Spec {
        command: parsed.operands.iter().map(lossy).collect(),
        ..Spec::default()
    };
    let display_name = if named {
        let [name] = &spec.command[..] else {
            return Err(Error::new("one job name required"));
        };
        let file = parsed.text("project").unwrap_or("relay-jobs.toml".as_ref());
        let file = paths::join(&source, file.to_string_lossy().trim_start_matches('/'));
        let mut project: Project = json::read_toml(&file)?;
        let name = name.clone();
        spec = project
            .jobs
            .remove(&name)
            .ok_or_else(|| Error::new(format!("unknown job {name:?}")))?;
        Some(name)
    } else {
        None
    };
    if let Some(policy) = parsed.string("unavailable") {
        spec.unavailable = policy;
    }
    if let Some(platform) = parsed.string("platform") {
        spec.platform = Some(platform);
    }
    for (name, field) in [
        ("workers", &mut spec.workers),
        ("exclude", &mut spec.exclude),
        ("requires", &mut spec.requires),
        ("labels", &mut spec.labels),
    ] {
        let values = parsed.list(name);
        if !values.is_empty() {
            *field = values;
        }
    }
    for entry in parsed.list("env") {
        let (key, value) = entry
            .split_once('=')
            .filter(|(key, _)| !key.is_empty())
            .ok_or_else(|| Error::new("env must be KEY=VALUE"))?;
        spec.env.insert(key.to_owned(), value.to_owned());
    }
    if !spec.env.contains_key(ORIGIN)
        && let Some(origin) = origin()
    {
        spec.env.insert(ORIGIN.to_owned(), origin);
    }
    let id = parsed
        .string("id")
        .filter(|id| !id.is_empty())
        .unwrap_or_else(new_id);
    let request = Request {
        id,
        source: source.to_string_lossy().into_owned(),
        display_name,
        spec,
    };
    request.validate()?;
    Ok(request)
}

pub fn submit(session: &mut Session, parsed: &Parsed, named: bool) -> Result<()> {
    let request = request(parsed, named)?;
    let id = &request.id;
    if !parsed.is_set("quiet") {
        session.err.print(&format!("job: {id}\n"))?;
    }
    let socket = &session.settings(parsed)?.paths.socket;
    let rpc = Rpc::new(socket);
    let submitted: Result<Record> =
        rpc.call(&session.context, Method::POST, "/jobs", Some(&request));
    let record = submitted.map_err(|error| {
        if error.is(Kind::Dial) || error.is(Kind::Exhausted) {
            // No request bytes were sent, so the coordinator cannot have accepted it.
            return error.context(format!(
                "coordinator unavailable at {}; job {id} was not submitted",
                socket.display()
            ));
        }
        error.context(format!(
            "submission reply unavailable; query job status {id} before resubmitting"
        ))
    })?;
    if parsed.is_set("detach") {
        return output::print_receipt(&mut session.out, &record);
    }
    follow(session, &rpc, id, true)
}

pub(super) fn operand(parsed: &Parsed) -> String {
    parsed.operands.first().map(lossy).unwrap_or_default()
}

pub fn status(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let id = operand(parsed);
    let rpc = session.rpc(parsed)?;
    let record = get_record(&session.context, &rpc, &id)?;
    output::print_receipt(&mut session.out, &record)
}

pub(super) fn get_record(context: &Context, rpc: &Rpc, id: &str) -> Result<Record> {
    rpc.get(context, &format!("/jobs/{id}"))
        .map_err(|error| match error.api_status() {
            Some(404) => Error::new(format!("job {id} not found")),
            _ => error,
        })
}

pub fn list(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let limit = parsed.int("limit").unwrap_or(LISTED_JOBS);
    let limit = usize::try_from(limit).unwrap_or_default();
    if limit == 0 {
        return Err(Error::new("limit must be positive"));
    }
    let rpc = session.rpc(parsed)?;
    if parsed.is_set("all") {
        // Reading the whole history takes as long as it needs.
        let records: Vec<Summary> = rpc.unlimited().get(&session.context, "/jobs")?;
        return output::print_receipts(&mut session.out, &records);
    }
    let target = format!("/jobs?limit={limit}");
    let mut records: Vec<Summary> = rpc.get(&session.context, &target)?;
    // A coordinator from before the limit returns every receipt.
    records.truncate(limit);
    output::print_receipts(&mut session.out, &records)?;
    if records.len() == limit && !cli_deps::is_agent_mode() {
        session.err.print(&format!(
            "\nStopped at --limit {limit}; raise it or use --all for older jobs.\n"
        ))?;
    }
    Ok(())
}

pub fn cancel(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let rpc = session.rpc(parsed)?.limited(CANCEL_TIMEOUT);
    let target = format!("/jobs/{}/cancel", operand(parsed));
    let record: Record = rpc.call(&session.context, Method::POST, &target, None::<&()>)?;
    output::print_receipt(&mut session.out, &record)
}

pub fn logs(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let rpc = session.rpc(parsed)?;
    follow(session, &rpc, &operand(parsed), parsed.is_set("follow"))
}

pub fn workers(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let settings = session.settings(parsed)?;
    let timeout = settings.worker_timeout;
    let rpc = Rpc::new(&settings.paths.socket).unlimited();
    // Leave time for the coordinator to return per-worker timeout errors.
    let context = session
        .context
        .timeout(timeout.to_std().saturating_add(CONNECT_TIMEOUT));
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("timeout", &timeout.to_string())
        .finish();
    let workers: Vec<WorkerReceipt> = rpc.get(&context, &format!("/workers?{query}"))?;
    output::print_workers(&mut session.out, workers)
}

/// Copies a job's output until it ends, or only what exists now. Interrupting
/// a follower that waits cancels its job.
fn follow(session: &mut Session, rpc: &Rpc, id: &str, wait: bool) -> Result<()> {
    let result = copy_output(session, &rpc.limited(FOLLOW_TIMEOUT), id, wait);
    if !wait || session.context.error().is_none() {
        return result;
    }
    let cleanup = Context::background().timeout(CANCEL_TIMEOUT);
    match rpc
        .limited(CANCEL_TIMEOUT)
        .post(&cleanup, &format!("/jobs/{id}/cancel"))
    {
        Ok(()) => Err(Error::job_exit(CANCELED_EXIT)),
        Err(error) => {
            Err(error.context(format!("cancellation unconfirmed; query job status {id}")))
        }
    }
}

fn copy_output(session: &mut Session, rpc: &Rpc, id: &str, wait: bool) -> Result<()> {
    let context = session.context.clone();
    let mut offsets = [0_u64; 2];
    let mut targets: Option<[u64; 2]> = None;
    loop {
        let record: Record = rpc.get(&context, &format!("/jobs/{id}")).map_err(|error| {
            error.context(format!(
                "follow interrupted; reconnect with job logs {id} --follow"
            ))
        })?;
        if targets.is_none() && (!wait || record.terminal()) {
            let mut sizes = [0; 2];
            for (size, stream) in sizes.iter_mut().zip(STREAMS) {
                *size = rpc.log_size(&context, id, stream)?;
            }
            targets = Some(sizes);
        }
        for (index, stream) in STREAMS.into_iter().enumerate() {
            let out = [&mut session.out, &mut session.err]
                .into_iter()
                .nth(index)
                .expect("each stream has an output");
            for _ in 0..CHUNKS_PER_TURN {
                if targets.is_some_and(|targets| offsets[index] >= targets[index]) {
                    break;
                }
                let (count, result) = rpc.log(&context, id, stream, offsets[index], out);
                offsets[index] += count;
                result.map_err(|error| out.failure().cloned().unwrap_or(error))?;
                if count < LOG_CHUNK {
                    break;
                }
            }
        }
        if targets.is_some_and(|targets| offsets[0] < targets[0] || offsets[1] < targets[1]) {
            continue;
        }
        if !wait {
            return Ok(());
        }
        if record.terminal() {
            if !record.error.is_empty() {
                let message = paths::display(&record.error);
                session.err.print(&format!("{message}\n"))?;
            }
            return match record.exit_code {
                0 => Ok(()),
                code => Err(Error::job_exit(code)),
            };
        }
        if !context.sleep(POLL_INTERVAL) {
            return Err(context.error().unwrap_or_else(Error::canceled));
        }
    }
}
