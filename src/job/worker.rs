//! A worker's reservations, executions and API.

use super::{
    backend,
    cleanup::WorkerCleanup,
    config::Retention,
    cpu::CpuUsage,
    docker::{self, Engine},
    model::{
        CANCELED, CANCELED_EXIT, CANCELING, Health, INFRASTRUCTURE_EXIT, LOST, PREPARED, PROTOCOL,
        RUNNING, Record, Request, STARTING, valid_id, workspace_key,
    },
    server::{self, Handler, Response},
    store::{Lock, Store},
};
use crate::{
    context::{Context, block_on, blocking, runtime},
    duration::Span,
    error::{Error, Kind, Result},
    paths,
    timestamp::Timestamp,
};
use std::{
    collections::{BTreeSet, HashMap},
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

const PREPARED_LEASE: Span = Span::from_secs(5 * 60);

/// How often one job's native unit is queried for status requests.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Bounds the native query made while a job lock is held.
pub const EXECUTION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long handing a job to the native supervisor may take on a busy host.
const SUBMISSION_LIMIT: Duration = Duration::from_secs(60);

pub struct Worker {
    pub store: Store,
    pub cache: PathBuf,
    pub binary: PathBuf,
    /// The verified absolute rsync; sshd's command search path may differ.
    pub rsync: String,
    pub slots: i64,
    /// Local fallback runs in the original checkout.
    pub local: bool,
    pub retention: Retention,
    /// Where native managers and required tools are found.
    pub search: OsString,
    pub probe_timeout: Duration,
    reservations: Mutex<Option<BTreeSet<String>>>,
    checked: Mutex<HashMap<String, Instant>>,
    cpu: CpuUsage,
    docker: Option<Engine>,
}

/// Held while reservations are read and made.
pub type Reservations<'a> = MutexGuard<'a, Option<BTreeSet<String>>>;

impl Worker {
    pub fn new(store: Store, cache: PathBuf, binary: PathBuf, slots: i64) -> Self {
        Self {
            store,
            cache,
            binary,
            rsync: String::new(),
            slots,
            local: false,
            retention: Retention::default(),
            search: paths::search_path(),
            probe_timeout: EXECUTION_PROBE_TIMEOUT,
            reservations: Mutex::new(None),
            checked: Mutex::new(HashMap::new()),
            cpu: CpuUsage::default(),
            docker: None,
        }
    }

    pub fn enable_docker(&mut self, context: &Context, socket: PathBuf) -> Result<()> {
        self.docker = Some(docker::configure(context, &self.search, socket)?);
        Ok(())
    }

    pub fn reservations(&self) -> Reservations<'_> {
        // The set only caches IDs from receipts, so it stays usable after a panic.
        self.reservations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Receipts that are not terminal.
    pub fn active_records(&self, active: &mut Reservations<'_>) -> Result<Vec<Record>> {
        if active.is_none() {
            let records = self.store.list()?;
            let unfinished = records.iter().filter(|record| !record.terminal());
            **active = Some(unfinished.map(|record| record.id().to_owned()).collect());
        }
        let ids = active.get_or_insert_default();
        let mut records = Vec::new();
        let mut finished = Vec::new();
        for id in ids.iter() {
            let record = self.store.get(id)?;
            if record.terminal() {
                finished.push(id.clone());
            } else {
                records.push(record);
            }
        }
        for id in finished {
            ids.remove(&id);
            self.checked().remove(&id);
        }
        Ok(records)
    }

    fn checked(&self) -> MutexGuard<'_, HashMap<String, Instant>> {
        self.checked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn workspace(&self, request: &Request) -> PathBuf {
        if self.local {
            return PathBuf::from(&request.source);
        }
        workspace_path(&self.cache, &request.source)
    }

    /// Reserves a slot and the source's workspace, or renews this ID's own
    /// reservation.
    pub fn prepare(&self, request: &Request) -> Result<Record> {
        request.validate()?;
        let native = std::env::consts::OS;
        if let Some(platform) = &request.spec.platform
            && platform != native
        {
            return Err(Error::api(
                400,
                format!("job requires platform {platform}; this worker runs on {native}"),
            ));
        }
        let mut active = self.reservations();
        match self.store.get(&request.id) {
            Ok(existing) => return self.renew(&existing, request),
            Err(error) if !error.is(Kind::NotFound) => return Err(error),
            Err(_) => {}
        }
        let engine = match (&request.spec.docker_image, &self.docker) {
            (Some(_), Some(engine)) if native == "linux" && !self.local => Some(engine),
            (Some(_), _) => return Err(Error::api(422, "worker does not support managed Docker")),
            _ => None,
        };
        let workspace = self.workspace(request);
        let workspace_text = workspace.to_string_lossy().into_owned();
        let _guard = self
            .store
            .workspace_lock(&request.source)
            .map_err(|error| match error.kind() {
                Kind::LockBusy => Error::api(409, "workspace executing"),
                _ => error,
            })?;
        let mut busy = 0;
        for mut other in self.active_records(&mut active)? {
            if other.state == PREPARED && other.lease_expired() {
                other = self.cancel(&Context::background(), other.id())?;
            }
            if !other.terminal() {
                busy += 1;
                if other.workspace == workspace_text {
                    return Err(Error::api(409, "workspace busy"));
                }
            }
        }
        if busy >= self.slots {
            return Err(Error::api(409, "worker busy"));
        }
        paths::create_directories(&workspace, 0o700)?;
        let record = Record {
            request: request.clone(),
            state: PREPARED.into(),
            workspace: workspace_text,
            created: Timestamp::utc(),
            exit_code: -1,
            lease_until: Timestamp::local().plus(PREPARED_LEASE),
            sync_state: self.store.dir.to_string_lossy().into_owned(),
            sync_binary: self.binary.to_string_lossy().into_owned(),
            sync_rsync: self.rsync.clone(),
            ..Record::default()
        };
        if let Some(engine) = engine {
            docker::reserve(&self.store, record.id(), engine)?;
        }
        self.store.put(&record)?;
        active
            .get_or_insert_default()
            .insert(record.id().to_owned());
        Ok(record)
    }

    fn renew(&self, existing: &Record, request: &Request) -> Result<Record> {
        if !existing.request.same_work(request) {
            return Err(Error::new("job ID already belongs to another request"));
        }
        let _lock = self.store.record_lock(&request.id)?;
        let mut record = self.store.get(&request.id)?;
        if record.state == PREPARED {
            if record.lease_expired() {
                record.finish(CANCELED, CANCELED_EXIT);
            } else {
                record.lease_until = Timestamp::local().plus(PREPARED_LEASE);
            }
            self.store.put(&record)?;
        }
        Ok(record)
    }

    /// Hands a reserved job to the native supervisor. Repeating it never starts
    /// a second execution. The caller may stop waiting: a submission cut short
    /// would lose a job that never ran.
    pub fn start(&self, context: &Context, id: &str) -> Result<Record> {
        require_id(id)?;
        let _lock = self.store.record_lock(id)?;
        let mut record = self.store.get(id)?;
        if record.state != PREPARED {
            return Ok(record);
        }
        if record.lease_expired() {
            record.finish(CANCELED, CANCELED_EXIT);
            self.store.put(&record)?;
            return Err(Error::api(409, "source-sync reservation expired"));
        }
        context.check()?;
        record.state = STARTING.into();
        // Persist before handing execution to the native supervisor. Ambiguity
        // never permits replay.
        self.store.put(&record)?;
        let submission = Context::background().timeout(SUBMISSION_LIMIT);
        let output =
            backend::start_execution(&submission, &self.binary, &self.store, id, &self.search);
        if let Err(error) = &output.result {
            record.error = format!(
                "execution submission uncertain: {error}: {}",
                output.text().trim()
            );
            self.store.put(&record)?;
            return Err(Error::new(record.error));
        }
        Ok(record)
    }

    /// A job's receipt, reconciled with its native unit at most once a second.
    pub fn status(&self, context: &Context, id: &str) -> Result<Record> {
        let record = self.store.get(id)?;
        if record.state == PREPARED && record.lease_expired() {
            return self.cancel(context, id);
        }
        if ![STARTING, RUNNING, CANCELING].contains(&record.state.as_str()) {
            if record.terminal() {
                backend::finish_execution(context, &self.store, id)?;
            }
            return Ok(record);
        }
        {
            let mut checked = self.checked();
            if checked
                .get(id)
                .is_some_and(|at| at.elapsed() < CHECK_INTERVAL)
            {
                return Ok(record);
            }
            checked.insert(id.to_owned(), Instant::now());
        }
        let query = |error: Error| error.context("query execution unit");
        let active = backend::execution_active(context, &self.store, id, &self.search);
        context.check()?;
        if active.map_err(query)? {
            return Ok(record);
        }
        let _lock = self.store.record_lock(id)?;
        let mut record = self.store.get(id)?;
        if record.terminal() {
            // The job ended after the first read. Callers stop asking once they
            // see this receipt, so its unit is released now.
            backend::finish_execution(context, &self.store, id)?;
            return Ok(record);
        }
        // Start holds this lock from recording the state until its unit exists,
        // so only an answer given under it is final. The lock also serves
        // cancellation and receipts, so a slow native manager ends this query
        // with an error instead.
        let probe = context.timeout(self.probe_timeout);
        let active = backend::execution_active(&probe, &self.store, id, &self.search);
        context.check()?;
        if active.map_err(|error| query(probe_error(&probe, error)))? {
            return Ok(record);
        }
        backend::reap_execution(&probe, &self.store, id)
            .map_err(|error| probe_error(&probe, error).context("stop orphaned command"))?;
        if !self.clean_container(context, &mut record)? {
            return Ok(record);
        }
        if record.state == CANCELING {
            record.finish(CANCELED, CANCELED_EXIT);
        } else {
            record.finish(LOST, INFRASTRUCTURE_EXIT);
            let lost =
                "execution unit disappeared without a completion receipt; job will not be replayed";
            // An earlier error, such as a failed submission, says why.
            record.error = if record.error.is_empty() {
                lost.into()
            } else {
                format!("{lost}: {}", record.error)
            };
        }
        self.store.put(&record)?;
        // An exited supervisor can stay loaded, and nothing asks about a
        // finished job again.
        backend::finish_execution(context, &self.store, id)?;
        Ok(record)
    }

    /// Cancels a reservation, or stops an execution and waits for its cleanup.
    pub fn cancel(&self, context: &Context, id: &str) -> Result<Record> {
        require_id(id)?;
        let lock = self.store.record_lock(id)?;
        let mut record = self.store.get(id)?;
        if record.terminal() {
            return Ok(record);
        }
        let reserved = record.state == PREPARED;
        record.state = CANCELING.into();
        self.store.put(&record)?;
        drop(lock);
        if !reserved {
            let output = backend::stop_execution(context, &self.store, id, &self.search);
            if let Err(error) = &output.result {
                let settled = self
                    .status(context, id)
                    .is_ok_and(|latest| latest.terminal());
                if !settled {
                    let text = output.text();
                    return Err(error.clone().map(|why| format!("stop job: {why}: {text}")));
                }
            }
        }
        let _lock = self.store.record_lock(id)?;
        let mut record = self.store.get(id)?;
        if !record.terminal() && !self.clean_container(context, &mut record)? {
            // The coordinator treats a successful cancel reply as terminal.
            return Err(Error::api(503, &record.error));
        }
        record.finish(CANCELED, CANCELED_EXIT);
        if record.request.spec.docker_image.is_some() {
            record.error.clear();
        }
        self.store.put(&record)?;
        Ok(record)
    }

    /// Runs with the receipt locked after the native unit has stopped.
    fn clean_container(&self, context: &Context, record: &mut Record) -> Result<bool> {
        if record.request.spec.docker_image.is_none() {
            return Ok(true);
        }
        let cleanup = context.timeout(self.probe_timeout);
        let result = Lock::try_acquire(&self.store.path(record.id(), "execution.lock"))
            .and_then(|_supervisor| docker::cleanup(&cleanup, &self.store, record.id()));
        if let Err(error) = result {
            let message = format!("managed Docker cleanup pending: {error}");
            if record.error != message {
                record.error = message;
                self.store.put(record)?;
            }
            return Ok(false);
        }
        record.error.clear();
        Ok(true)
    }

    pub fn health(&self, context: &Context, source: &str, requires: &[&str]) -> Result<Health> {
        let records = {
            let mut active = self.reservations();
            self.active_records(&mut active)?
        };
        let mut health = Health {
            protocol: PROTOCOL,
            slots: self.slots,
            platform: std::env::consts::OS.into(),
            managed_docker: self.docker.is_some(),
            ..Health::default()
        };
        for record in records {
            // Managed cleanups may wait for Docker. Count their durable
            // reservations without spending the health probe budget on them.
            if record.request.spec.docker_image.is_some()
                || !self.status(context, record.id())?.terminal()
            {
                health.busy += 1;
            }
        }
        let workspace = workspace_path(&self.cache, source);
        health.warm = std::fs::metadata(workspace).is_ok();
        if !source.is_empty() {
            health.cpu_percent = self.cpu.percent();
        }
        health.missing = requires
            .iter()
            .filter(|name| paths::look_path(OsStr::new(name), &self.search).is_err())
            .map(|name| (*name).to_owned())
            .collect();
        Ok(health)
    }

    async fn reconcile_containers(self: Arc<Self>, context: Context) {
        loop {
            let (worker, pass) = (self.clone(), context.clone());
            blocking(move || {
                let records = {
                    let mut active = worker.reservations();
                    worker.active_records(&mut active)
                };
                let result = records.and_then(|records| {
                    for record in records {
                        pass.check()?;
                        if record.request.spec.docker_image.is_some()
                            && let Err(error) =
                                worker.status(&pass.timeout(worker.probe_timeout), record.id())
                        {
                            crate::log::warn(
                                "managed Docker reconciliation",
                                &[("error", error.message())],
                            );
                        }
                    }
                    Ok(())
                });
                if let Err(error) = result
                    && pass.error().is_none()
                {
                    crate::log::warn(
                        "managed Docker reconciliation",
                        &[("error", error.message())],
                    );
                }
            })
            .await;
            if context
                .run(tokio::time::sleep(CHECK_INTERVAL))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

/// The directory a source's workspace lives in.
fn workspace_path(cache: &Path, source: &str) -> PathBuf {
    paths::join(cache, format!("workspaces/{}", workspace_key(source)))
}

fn require_id(id: &str) -> Result<()> {
    if valid_id(id) {
        Ok(())
    } else {
        Err(Error::api(400, "invalid job ID"))
    }
}

/// Names a probe's deadline, which a killed native command reports only as a
/// signal.
fn probe_error(probe: &Context, error: Error) -> Error {
    match probe.error() {
        Some(cause) if !error.is(cause.kind()) => cause.join(error),
        _ => error,
    }
}

pub fn handler(worker: &Arc<Worker>) -> Handler {
    let worker = worker.clone();
    Arc::new(move |request: &server::Request| route(&worker, request))
}

fn route(worker: &Worker, request: &server::Request) -> Response {
    let segments = request.segments();
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    let post = request.method == hyper::Method::POST;
    let context = &request.context;
    match segments[..] {
        ["health"] if request.is_read() => {
            let requires: Vec<_> = request.parameters("requires").collect();
            Response::result(worker.health(context, request.parameter("source"), &requires))
        }
        ["jobs"] if post => match request.decode::<Request>() {
            Ok(input) => Response::result(worker.prepare(&input)),
            Err(response) => response,
        },
        ["jobs", id, "start"] if post && !id.is_empty() => {
            Response::result(worker.start(context, id))
        }
        ["jobs", id, "cancel"] if post && !id.is_empty() => {
            Response::result(worker.cancel(context, id))
        }
        ["jobs", id, "collected"] if post && !id.is_empty() => {
            Response::result(worker.collect_logs(id))
        }
        ["jobs", id, "cleanup"] if post && !id.is_empty() => {
            match request.decode::<WorkerCleanup>() {
                Ok(input) => Response::result(worker.cleanup_job(context, id, &input)),
                Err(response) => response,
            }
        }
        ["jobs", id, "log"] if request.is_read() && !id.is_empty() => {
            worker.store.serve_log(id, request)
        }
        ["jobs", id, "artifact"] if request.method == hyper::Method::GET && !id.is_empty() => {
            worker.store.serve_artifact(id, request)
        }
        ["jobs", id] if request.is_read() && !id.is_empty() => {
            Response::result(worker.status(context, id))
        }
        ["health"] => Response::method_not_allowed("GET, HEAD"),
        ["jobs"] => Response::method_not_allowed("POST"),
        ["jobs", id] | ["jobs", id, "log"] if !id.is_empty() => {
            Response::method_not_allowed("GET, HEAD")
        }
        ["jobs", id, "artifact"] if !id.is_empty() => Response::method_not_allowed("GET"),
        ["jobs", id, "start" | "cancel" | "collected" | "cleanup"] if !id.is_empty() => {
            Response::method_not_allowed("POST")
        }
        _ => Response::not_found(),
    }
}

/// Serves a worker's API and its maintenance until the context ends.
pub fn serve(context: &Context, socket: &Path, worker: &Arc<Worker>) -> Result<()> {
    worker.retention.validate()?;
    let context = context.child();
    let mut sampler = None;
    let mut reconciler = None;
    let cleaner = worker.clone();
    let result = super::retention::serve_maintained(
        &context,
        socket,
        worker.retention.interval,
        &handler(worker).into(),
        || {
            let managed = worker.docker.is_some()
                || (cfg!(target_os = "linux")
                    && worker
                        .active_records(&mut worker.reservations())
                        .is_ok_and(|records| {
                            records
                                .iter()
                                .any(|record| record.request.spec.docker_image.is_some())
                        }));
            if managed {
                reconciler =
                    Some(runtime().spawn(worker.clone().reconcile_containers(context.clone())));
            }
            let (context, worker) = (context.clone(), worker.clone());
            sampler = Some(runtime().spawn(async move { worker.cpu.sample(&context).await }));
            Ok(())
        },
        Arc::new(move |context, now| cleaner.cleanup(context, now)),
    );
    context.cancel();
    if let Some(sampler) = sampler {
        let _ = block_on(sampler);
    }
    if let Some(reconciler) = reconciler {
        let _ = block_on(reconciler);
    }
    result
}
