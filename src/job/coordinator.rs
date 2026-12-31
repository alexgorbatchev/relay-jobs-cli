//! Submission, scheduling, cancellation and the coordinator's API.
//!
//! The job table's lock is never held across disk or network work. Submission
//! and cancellation of one ID exclude each other with a lock of that ID.

use super::{
    cleanup::CleanupRequest,
    config::{Config, Retention, WorkerConfig},
    dispatch::Dispatch,
    model::{
        CANCEL_TIMEOUT, CANCELED, CANCELED_EXIT, CANCELING, CONNECT_TIMEOUT, Health, PREPARED,
        Paths, QUEUED, Record, Request, STARTING, SYNCING, Spec, Summary, WorkerReceipt,
        elapsed_ms, valid_id,
    },
    server::{self, Response, Service, TaskHandler},
    store::Store,
    sync::{LEASE_REFRESH, sync_workspace},
    transport::Transport,
    worker::Worker,
};
use crate::{
    context::{Context, blocking, runtime},
    duration::Span,
    error::{Error, Kind, Result},
    log,
    timestamp::Timestamp,
};
use futures_util::future::join_all;
use hyper::Method;
use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashMap},
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    time::Instant,
};
use tokio::sync::{Mutex as TaskMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

pub use super::dispatch::DispatchStatus;

pub struct Coordinator {
    pub store: Store,
    pub workers: Vec<Transport>,
    pub local: Arc<Worker>,
    pub retention: Retention,
    /// Directories whose jobs go ahead of other waiting jobs.
    priority_sources: Vec<PathBuf>,
    pub(super) dispatch: Dispatch,
    state: Mutex<State>,
    idle: Condvar,
    submissions: Mutex<Option<Submissions>>,
}

/// Every accepted job's submission time and ID, newest first with ties by ID,
/// so that a listing opens only the receipts it returns. Neither ever changes,
/// and receipts are kept forever.
type Submissions = BTreeSet<(Reverse<Timestamp>, String)>;

fn submission(record: &Record) -> (Reverse<Timestamp>, String) {
    (Reverse(record.created), record.id().to_owned())
}

/// Workers proven to match a job's platform and required tools, and since when
/// each has not answered.
#[derive(Default)]
pub struct Seen(HashMap<String, Option<Instant>>);

impl Seen {
    fn answered(&mut self, name: &str) {
        self.0.insert(name.to_owned(), None);
    }

    /// Whether a job should wait for a worker that did not answer. A restart takes
    /// about a second; a host that is gone should not hold its jobs for long.
    fn waits(&mut self, worker: &Transport, spec: &Spec, now: Instant) -> bool {
        let Some(lost) = self.0.get_mut(&worker.config.name) else {
            return false;
        };
        let since = *lost.get_or_insert(now);
        // Managed Docker has no other place to run, however long it takes.
        spec.docker_image.is_some()
            || (spec.unavailable != "local" && now.duration_since(since) < worker.grace())
    }

    /// Whether a matching worker did not answer the last request.
    pub fn awaits_worker(&self) -> bool {
        self.0.values().any(Option::is_some)
    }
}

#[derive(Default)]
struct State {
    jobs: HashMap<String, Task>,
    /// Held per ID while a submission or cancellation changes its job.
    claims: HashMap<String, Arc<TaskMutex<()>>>,
    /// Monitors that have not ended.
    running: usize,
    closed: bool,
}

#[derive(Clone)]
struct Task {
    context: Context,
    done: CancellationToken,
    /// What the monitor knew when it ended, or was given.
    last: Arc<Mutex<Record>>,
}

/// A monitor's entry, removed however its task ends.
struct Monitor {
    coordinator: Arc<Coordinator>,
    id: String,
    done: CancellationToken,
}

impl Drop for Monitor {
    fn drop(&mut self) {
        if std::thread::panicking() {
            log::error(
                "job monitor",
                &[("id", &self.id), ("error", "unexpected failure")],
            );
        }
        self.coordinator.leave_worker_queues(&self.id);
        let mut state = self.coordinator.state();
        state.jobs.remove(&self.id);
        state.running -= 1;
        self.done.cancel();
        self.coordinator.idle.notify_all();
    }
}

/// Excludes other submissions and cancellations of one ID.
struct Claim<'a> {
    coordinator: &'a Coordinator,
    id: &'a str,
    held: Option<OwnedMutexGuard<()>>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        drop(self.held.take());
        let mut state = self.coordinator.state();
        // Nobody else waits for or holds it.
        if state
            .claims
            .get(self.id)
            .is_some_and(|claim| Arc::strong_count(claim) == 1)
        {
            state.claims.remove(self.id);
        }
    }
}

pub struct Candidate<'a> {
    pub transport: &'a Transport,
    pub health: Health,
}

impl Coordinator {
    /// Builds a coordinator from validated configuration. `search` locates ssh,
    /// rsync and the native manager for it and its local fallback.
    pub fn new(
        paths: &Paths,
        config: &Config,
        binary: PathBuf,
        retention: Retention,
        search: OsString,
    ) -> Self {
        let mut local = Worker::new(
            Store::new(format!("{}/local", paths.state.display())),
            PathBuf::new(),
            binary,
            1,
        );
        local.local = true;
        local.retention = retention;
        local.search.clone_from(&search);
        let timeout = config.coordinator.timeout().ok().map(Span::to_std);
        Self {
            store: Store::new(&paths.state),
            workers: config
                .workers
                .iter()
                .map(|worker| Transport::new(worker.clone(), timeout, search.clone()))
                .collect(),
            local: Arc::new(local),
            retention,
            priority_sources: config
                .coordinator
                .priority_sources
                .iter()
                .map(PathBuf::from)
                .collect(),
            dispatch: Dispatch::default(),
            state: Mutex::default(),
            idle: Condvar::new(),
            submissions: Mutex::default(),
        }
    }

    /// The job table. Holders only change it and never wait for anything.
    fn state(&self) -> MutexGuard<'_, State> {
        // Every change to the state is complete before its lock is released.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The listing order, empty until the receipts have been read once. Unlike
    /// the job table's lock, this one is held during that read.
    fn submissions(&self) -> MutexGuard<'_, Option<Submissions>> {
        self.submissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Resumes every unfinished job under its existing ID.
    pub fn start(self: &Arc<Self>, context: &Context) -> Result<()> {
        self.dispatch.restore(&self.store.dir)?;
        // Held while reading, so that a job accepted meanwhile is added after.
        let mut submissions = self.submissions();
        let records = self.store.list()?;
        *submissions = Some(records.iter().map(submission).collect());
        drop(submissions);
        for record in records {
            if !record.terminal() {
                if matches!(record.state.as_str(), SYNCING | STARTING | PREPARED) {
                    self.dispatch.recover(record.id());
                }
                self.launch(context, record);
            }
        }
        Ok(())
    }

    /// Stops monitoring and disconnects. Executions continue on their workers.
    pub fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        for task in state.jobs.values() {
            task.context.cancel();
        }
        while state.running > 0 {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(state);
        for worker in &self.workers {
            worker.close();
        }
    }

    /// Monitors a job unless the coordinator is stopping, when its receipt waits
    /// for the next start.
    fn launch(self: &Arc<Self>, context: &Context, record: Record) {
        let task = Task {
            context: context.child(),
            done: CancellationToken::new(),
            last: Arc::new(Mutex::new(record.clone())),
        };
        let id = record.id().to_owned();
        let mut state = self.state();
        if state.closed {
            return;
        }
        state.jobs.insert(id.clone(), task.clone());
        state.running += 1;
        drop(state);
        let monitor = Monitor {
            coordinator: self.clone(),
            id,
            done: task.done,
        };
        runtime().spawn(async move {
            let run = monitor.coordinator.clone().run(task.context, record);
            let last = run.await;
            *task.last.lock().unwrap_or_else(PoisonError::into_inner) = last;
            drop(monitor);
        });
    }

    async fn claim<'a>(&'a self, id: &'a str) -> Claim<'a> {
        let claim = self
            .state()
            .claims
            .entry(id.to_owned())
            .or_default()
            .clone();
        // Dropping this value, also while it waits, forgets an unused claim.
        let mut waiting = Claim {
            coordinator: self,
            id,
            held: None,
        };
        waiting.held = Some(claim.lock_owned().await);
        waiting
    }

    pub async fn submit(self: &Arc<Self>, context: &Context, request: &Request) -> Result<Record> {
        if self.state().closed {
            return Err(Error::new("coordinator is stopping"));
        }
        request
            .validate()
            .map_err(|error| Error::api(400, error.message()))?;
        let _claim = self.claim(&request.id).await;
        let (coordinator, request) = (self.clone(), request.clone());
        // Looked up first: a monitor that ends meanwhile has saved the job's end.
        let monitored = self.state().jobs.contains_key(&request.id);
        let record = blocking(move || coordinator.accept(request)).await?;
        if !monitored && !record.terminal() {
            self.launch(context, record.clone());
        }
        Ok(record)
    }

    /// Whether a job goes ahead of ordinary ones that wait for the same worker.
    fn has_priority(&self, record: &Record) -> bool {
        let source = Path::new(&record.request.source);
        self.priority_sources
            .iter()
            .any(|directory| source.starts_with(directory))
    }

    /// Eligible workers with a free slot, best first, and whether any eligible
    /// worker is busy.
    pub async fn candidates(
        &self,
        context: &Context,
        record: &Record,
        seen: &mut Seen,
    ) -> Result<(Vec<Candidate<'_>>, bool)> {
        let eligible: Vec<&Transport> = self
            .workers
            .iter()
            .filter(|worker| eligible(&worker.config, &record.request.spec))
            .collect();
        if eligible.is_empty() {
            return Err(Error::new("no workers match this job"));
        }
        let known: &Seen = seen;
        let priority = self.has_priority(record);
        let probes: Vec<Result<Option<Health>>> = join_all(eligible.iter().map(async |worker| {
            if known.0.contains_key(&worker.config.name) && !worker.may_probe(record.id(), priority)
            {
                return Ok(None);
            }
            worker.health(context, &record.request).await.map(Some)
        }))
        .await;
        let mut available = Vec::new();
        let mut misconfigured = Vec::new();
        let mut busy = false;
        let spec = &record.request.spec;
        for (transport, probe) in eligible.into_iter().zip(probes) {
            let name = &transport.config.name;
            match probe {
                // It was full a moment ago, or nothing could be asked.
                Ok(None) => {
                    seen.answered(name);
                    busy = true;
                }
                Err(_) if context.error().is_some() => transport.leave_queue(record.id()),
                Err(error) => {
                    if error.api_status().is_some() {
                        transport.leave_queue(record.id());
                        misconfigured.push(error.message().to_owned());
                    } else if seen.waits(transport, spec, Instant::now()) {
                        // A worker can restart while its slots remain owned. Each
                        // waiting job then finds out by itself when it is back.
                        if spec.docker_image.is_none() {
                            transport.forget_occupancy();
                        }
                        busy = true;
                    } else {
                        transport.forget_occupancy();
                        busy |= error.is(Kind::Exhausted);
                    }
                }
                Ok(Some(health)) if !spec.matches_platform(&health.platform) => {
                    transport.leave_queue(record.id());
                }
                Ok(Some(health)) if spec.docker_image.is_some() && !health.managed_docker => {
                    transport.leave_queue(record.id());
                }
                Ok(Some(health)) => {
                    if !health.missing.is_empty() {
                        transport.leave_queue(record.id());
                        misconfigured.push(format!(
                            "{name} missing tools: {}",
                            health.missing.join(",")
                        ));
                        continue;
                    }
                    seen.answered(name);
                    let over_cpu = transport
                        .config
                        .max_cpu_percent
                        .is_some_and(|limit| health.cpu_percent.is_some_and(|cpu| cpu >= limit));
                    let full = health.busy >= health.slots || over_cpu;
                    transport.note_occupancy(record.id(), priority, full);
                    if full || !transport.has_turn(record.id()) {
                        busy = true;
                    } else {
                        available.push(Candidate { transport, health });
                    }
                }
            }
        }
        // Compare CPU use only when every candidate has a valid reading.
        let compare_cpu = available
            .iter()
            .all(|candidate| candidate.health.cpu_percent.is_some_and(|cpu| cpu <= 100));
        let rank = |health: &Health| {
            let cpu_band = health
                .cpu_percent
                .filter(|_| compare_cpu)
                .map(|cpu| cpu / 10);
            (cpu_band, !health.warm, health.busy)
        };
        available.sort_by(|a, b| {
            rank(&a.health)
                .cmp(&rank(&b.health))
                .then_with(|| a.transport.config.name.cmp(&b.transport.config.name))
        });
        if available.is_empty()
            && !misconfigured.is_empty()
            && !(spec.docker_image.is_some() && busy)
        {
            return Err(Error::new(format!(
                "worker configuration: {}",
                misconfigured.join("; ")
            )));
        }
        Ok((available, busy))
    }

    /// Tries to place a queued job. It stays queued while eligible workers are
    /// busy.
    pub async fn assign(
        self: &Arc<Self>,
        context: &Context,
        record: &mut Record,
        seen: &mut Seen,
    ) -> Result<()> {
        context.check()?;
        let (options, mut busy) = self.candidates(context, record, seen).await?;
        for option in options {
            let transport = option.transport;
            if !transport.has_turn(record.id()) {
                busy = true;
                continue;
            }
            let reserved = transport
                .fetch::<_, Record>(context, Method::POST, "/jobs", Some(&record.request))
                .await;
            transport.leave_queue(record.id());
            let prepared = match reserved {
                Ok(prepared) => prepared,
                Err(error) => match error.api_status() {
                    Some(409) => {
                        if self.has_priority(record) {
                            transport.note_refusal(record.id());
                        }
                        busy = true;
                        continue;
                    }
                    Some(_) => return Err(error.context("reserve worker")),
                    // A reservation cannot execute; another reachable worker may
                    // accept it safely.
                    None => {
                        let waits = seen.waits(transport, &record.request.spec, Instant::now());
                        busy |= waits || error.is(Kind::Exhausted);
                        continue;
                    }
                },
            };
            if prepared.state != PREPARED {
                return Err(Error::new(format!(
                    "worker reservation is {}",
                    prepared.state
                )));
            }
            record.reserved_at(Timestamp::utc());
            self.leave_worker_queues(record.id());
            record.worker.clone_from(&transport.config.name);
            record.state = SYNCING.into();
            record.workspace.clone_from(&prepared.workspace);
            self.save(record).await?;
            let start = Instant::now();
            let synced = sync_workspace(context, transport, &prepared, LEASE_REFRESH).await;
            record.timings.sync_ms = Some(elapsed_ms(start.elapsed()));
            if let Err(error) = synced {
                // No execution has been requested. Release the reservation before
                // considering another host. Synchronization failures may be
                // permissions or invalid exclusions, so they never run locally.
                return Err(release(transport, record.id(), error).await);
            }
            record.state = STARTING.into();
            record.submitted = true;
            self.save(record).await?;
            // A start request is never retried on another worker, even when its
            // reply is lost.
            let started = transport
                .notify(context, &format!("/jobs/{}/start", record.id()))
                .await;
            if let Err(error) = started {
                record.error =
                    format!("start reply unavailable; recovering the same job ID: {error}");
                // The job has started as far as anyone knows; only the note is lost.
                if let Err(error) = self.save(record).await {
                    log::error(
                        "job monitor",
                        &[("id", record.id()), ("error", error.message())],
                    );
                }
            }
            return Ok(());
        }
        if busy {
            return Ok(());
        }
        if record.request.spec.unavailable == "local" {
            return self.assign_local(context, record).await;
        }
        if record.request.spec.docker_image.is_some() {
            return Err(Error::new(
                "no reachable Linux worker advertises managed Docker",
            ));
        }
        if let Some(platform) = &record.request.spec.platform {
            return Err(Error::new(format!(
                "no reachable worker reports platform {platform} and local fallback is disabled"
            )));
        }
        Err(Error::new(
            "no reachable worker; local fallback is disabled",
        ))
    }

    fn leave_worker_queues(&self, id: &str) {
        for worker in &self.workers {
            worker.forget(id);
        }
    }

    async fn assign_local(self: &Arc<Self>, context: &Context, record: &mut Record) -> Result<()> {
        // Probes that were interrupted say nothing about the workers.
        context.check()?;
        let native = std::env::consts::OS;
        if let Some(platform) = &record.request.spec.platform
            && platform != native
        {
            return Err(Error::new(format!(
                "no reachable worker reports platform {platform}, and local fallback runs on {native}"
            )));
        }
        let (local, request) = (self.local.clone(), record.request.clone());
        let prepared = match blocking(move || local.prepare(&request)).await {
            Ok(prepared) => prepared,
            Err(error) if error.api_status() == Some(409) => return Ok(()),
            Err(error) => return Err(error),
        };
        record.reserved_at(Timestamp::utc());
        record.worker = "local".into();
        record.workspace = prepared.workspace;
        record.state = STARTING.into();
        record.submitted = true;
        self.save(record).await?;
        let (local, id) = (self.local.clone(), record.id().to_owned());
        let start_context = context.clone();
        if let Err(error) = blocking(move || local.start(&start_context, &id)).await {
            record.error = error.message().to_owned();
            if let Err(error) = self.save(record).await {
                log::error(
                    "job monitor",
                    &[("id", record.id()), ("error", error.message())],
                );
            }
        }
        Ok(())
    }

    /// The worker a job was assigned to.
    pub fn worker(&self, record: &Record) -> Result<&Transport> {
        self.find_worker(&record.worker).ok_or_else(|| {
            Error::new(format!(
                "assigned worker {:?} is absent from configuration",
                record.worker
            ))
        })
    }

    pub fn find_worker(&self, name: &str) -> Option<&Transport> {
        self.workers
            .iter()
            .find(|worker| worker.config.name == name)
    }

    pub async fn status(&self, context: &Context, record: &Record) -> Result<Record> {
        let id = record.id().to_owned();
        if record.worker == "local" {
            let (local, context) = (self.local.clone(), context.clone());
            return blocking(move || local.status(&context, &id)).await;
        }
        self.worker(record)?
            .fetch(context, Method::GET, &format!("/jobs/{id}"), None::<&()>)
            .await
    }

    /// Cancels a job. Once its monitor was stopped the job is being canceled,
    /// whether or not the caller is still there: what this request cannot finish
    /// a new monitor does.
    pub async fn cancel(self: &Arc<Self>, context: &Context, id: &str) -> Result<Record> {
        if !valid_id(id) {
            return Err(Error::new("invalid job ID"));
        }
        let _claim = context.run(self.claim(id)).await?;
        let running = self.state().jobs.get(id).cloned();
        if let Some(task) = &running {
            task.context.cancel();
            task.done.cancelled().await;
        }
        let (store, read) = (self.store.clone(), id.to_owned());
        let mut record = match blocking(move || store.get(&read)).await {
            Ok(record) if record.terminal() => {
                self.dispatch.settle(id);
                return Ok(record);
            }
            Ok(record) => record,
            Err(error) => {
                if let Some(task) = running {
                    let last = task.last.lock().unwrap_or_else(PoisonError::into_inner);
                    self.launch_canceling(last.clone());
                }
                return Err(error);
            }
        };
        record.state = CANCELING.into();
        if let Err(error) = self.save(&record).await {
            self.launch_canceling(record);
            return Err(error);
        }
        if let Err(error) = self.cancel_worker(context, &record).await {
            self.launch_canceling(record.clone());
            if error.is(Kind::LogsPending) {
                return Ok(record);
            }
            return Err(error);
        }
        let canceling = record.clone();
        record.finish(CANCELED, CANCELED_EXIT);
        record.error.clear();
        let saved = self.save_owned(record).await.inspect_err(|_| {
            self.launch_canceling(canceling);
        })?;
        self.dispatch.settle(id);
        Ok(saved)
    }

    /// Keeps trying to cancel after the request that asked for it, or to save
    /// the end a job had already reached.
    fn launch_canceling(self: &Arc<Self>, mut record: Record) {
        if !record.terminal() {
            record.state = CANCELING.into();
        }
        self.launch(&Context::background(), record);
    }

    /// Cancels on the assigned worker and collects the output it left.
    pub async fn cancel_worker(self: &Arc<Self>, context: &Context, record: &Record) -> Result<()> {
        if record.worker.is_empty() {
            return Ok(());
        }
        let id = record.id().to_owned();
        let canceled = if record.worker == "local" {
            let (local, context) = (self.local.clone(), context.clone());
            blocking(move || local.cancel(&context, &id))
                .await
                .map(drop)
        } else if let Some(worker) = self.find_worker(&record.worker) {
            match worker.connected(context).await {
                Ok(rpc) => {
                    // A worker given longer for its other requests gets as long here.
                    rpc.limited(CANCEL_TIMEOUT.max(worker.request_limit))
                        .notify(context, &format!("/jobs/{id}/cancel"))
                        .await
                }
                Err(error) => Err(error),
            }
        } else {
            Err(Error::new("assigned worker is not configured"))
        };
        match canceled {
            // The reservation never reached the worker.
            Err(error) if error.api_status() == Some(404) && !record.submitted => Ok(()),
            Err(error) => Err(error),
            Ok(()) => self.copy_logs(context, record).await,
        }
    }

    fn accept(&self, request: Request) -> Result<Record> {
        let record = accept(&self.store, request)?;
        // Without an order yet, the read that builds it finds this receipt.
        if let Some(submissions) = self.submissions().as_mut() {
            submissions.insert(submission(&record));
        }
        Ok(record)
    }

    /// The newest submissions first, at most `limit` of them when given. Only
    /// the returned receipts are read, however many are stored.
    pub fn list(&self, limit: Option<usize>) -> Result<Vec<Summary>> {
        let ids: Vec<String> = {
            let mut submissions = self.submissions();
            let order = match &mut *submissions {
                Some(order) => order,
                empty => empty.insert(self.store.list()?.iter().map(submission).collect()),
            };
            order
                .iter()
                .take(limit.unwrap_or(usize::MAX))
                .map(|(_, id)| id.clone())
                .collect()
        };
        ids.iter()
            .map(|id| self.store.get(id).map(Summary::from))
            .collect()
    }

    /// Probes every configured worker at once, in configuration order.
    pub async fn list_workers(
        &self,
        context: &Context,
        budget: Option<Span>,
    ) -> Vec<WorkerReceipt> {
        join_all(self.workers.iter().map(async |worker| {
            let budget = budget.map_or(worker.timeout, Span::to_std);
            let probed = worker
                .health_within(context, &Request::default(), budget)
                .await;
            let (health, error) = match probed {
                Ok(health) => (health, String::new()),
                Err((health, error)) => (health, error.message().to_owned()),
            };
            WorkerReceipt {
                name: worker.config.name.clone(),
                health,
                error,
            }
        }))
        .await
    }
}

/// Records a submission, or finds the one that already has its ID.
fn accept(store: &Store, request: Request) -> Result<Record> {
    if !fs::metadata(&request.source).is_ok_and(|info| info.is_dir()) {
        return Err(Error::api(400, "source must be an accessible directory"));
    }
    match store.get(&request.id) {
        Ok(existing) if existing.request.same_work(&request) => return Ok(existing),
        Ok(_) => return Err(Error::api(409, "ID already used for another request")),
        Err(error) if !error.is(Kind::NotFound) => return Err(error),
        Err(_) => {}
    }
    let record = Record {
        request,
        state: QUEUED.into(),
        exit_code: -1,
        created: Timestamp::utc(),
        ..Record::default()
    };
    store.put(&record)?;
    Ok(record)
}

async fn release(transport: &Transport, id: &str, error: Error) -> Error {
    let cleanup = Context::background().timeout(CONNECT_TIMEOUT);
    match transport
        .notify(&cleanup, &format!("/jobs/{id}/cancel"))
        .await
    {
        Ok(()) => error,
        Err(failure) => error.map(|why| format!("{why}; reservation cleanup: {failure}")),
    }
}

pub fn eligible(worker: &WorkerConfig, spec: &Spec) -> bool {
    (spec.workers.is_empty() || spec.workers.contains(&worker.name))
        && spec
            .labels
            .iter()
            .all(|label| worker.labels.contains(label))
}

/// The coordinator's API. Jobs it accepts run until `context` ends.
pub fn handler(coordinator: &Arc<Coordinator>, context: &Context) -> Service {
    let (coordinator, context) = (coordinator.clone(), context.clone());
    let handler: TaskHandler =
        Arc::new(move |request| Box::pin(route(coordinator.clone(), context.clone(), request)));
    handler.into()
}

async fn route(
    coordinator: Arc<Coordinator>,
    context: Context,
    request: server::Request,
) -> Response {
    let segments = request.segments();
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    let post = request.method == Method::POST;
    match segments[..] {
        ["dispatch"] if request.is_read() => Response::json(&coordinator.dispatch.status()),
        ["dispatch", action @ ("pause" | "resume")] if post => {
            let paused = action == "pause";
            Response::result(
                blocking(move || coordinator.dispatch.set(&coordinator.store.dir, paused)).await,
            )
        }
        ["dispatch"] => Response::method_not_allowed("GET, HEAD"),
        ["dispatch", "pause" | "resume"] => Response::method_not_allowed("POST"),
        ["jobs"] if request.is_read() => {
            let limit = match request.parameter("limit") {
                "" => None,
                text => match text.parse() {
                    Ok(limit) if limit > 0 => Some(limit),
                    _ => return Response::failure(400, "limit must be a positive integer"),
                },
            };
            Response::result(blocking(move || coordinator.list(limit)).await)
        }
        ["jobs"] if post => match request.decode::<Request>() {
            Ok(input) => Response::result(coordinator.submit(&context, &input).await),
            Err(response) => response,
        },
        ["jobs", id] if request.is_read() && !id.is_empty() => {
            let id = id.to_owned();
            Response::result(blocking(move || coordinator.store.get(&id)).await)
        }
        ["jobs", id, "cancel"] if post && !id.is_empty() => {
            Response::result(coordinator.cancel(&request.context, id).await)
        }
        ["jobs", id, "cleanup"] if post && !id.is_empty() => {
            match request.decode::<CleanupRequest>() {
                Ok(input) => {
                    Response::result(coordinator.cleanup_job(&request.context, id, input).await)
                }
                Err(response) => response,
            }
        }
        ["jobs", id, "log"] if request.is_read() && !id.is_empty() => {
            let id = id.to_owned();
            blocking(move || coordinator.store.serve_log(&id, &request)).await
        }
        ["jobs", id, "artifact"] if request.method == Method::GET && !id.is_empty() => {
            let id = id.to_owned();
            blocking(move || coordinator.store.serve_artifact(&id, &request)).await
        }
        ["workers"] if request.is_read() => workers(&coordinator, &request).await,
        ["jobs"] => Response::method_not_allowed("GET, HEAD, POST"),
        ["workers"] => Response::method_not_allowed("GET, HEAD"),
        ["jobs", id] | ["jobs", id, "log"] if !id.is_empty() => {
            Response::method_not_allowed("GET, HEAD")
        }
        ["jobs", id, "cancel" | "cleanup"] if !id.is_empty() => {
            Response::method_not_allowed("POST")
        }
        ["jobs", id, "artifact"] if !id.is_empty() => Response::method_not_allowed("GET"),
        _ => Response::not_found(),
    }
}

async fn workers(coordinator: &Coordinator, request: &server::Request) -> Response {
    let budget = match request.parameter("timeout") {
        "" => None,
        text => match Span::parse(text) {
            Ok(span) if span.is_positive() => Some(span),
            _ => return Response::failure(400, "timeout must be a positive duration"),
        },
    };
    Response::json(&coordinator.list_workers(&request.context, budget).await)
}

/// Serves a coordinator's API and its maintenance until the context ends.
pub fn serve(context: &Context, socket: &Path, coordinator: &Arc<Coordinator>) -> Result<()> {
    coordinator.retention.validate()?;
    let cleaner = coordinator.clone();
    super::retention::serve_maintained(
        context,
        socket,
        coordinator.retention.interval,
        &handler(coordinator, context),
        || coordinator.start(context),
        Arc::new(move |context, now| cleaner.cleanup(context, now)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::block_on;
    use std::time::Duration;

    fn coordinator(dir: &Path) -> Arc<Coordinator> {
        let paths = Paths {
            state: dir.to_owned(),
            ..Paths::default()
        };
        Arc::new(Coordinator::new(
            &paths,
            &Config::default(),
            PathBuf::new(),
            Retention::default(),
            OsString::new(),
        ))
    }

    #[test]
    fn jobs_wait_for_a_lost_worker_for_a_limited_time() {
        let began = Instant::now();
        let at = |seconds| began + Duration::from_secs(seconds);
        let strict = Spec::default();
        let docker = Spec {
            docker_image: Some("image".into()),
            ..Spec::default()
        };
        let config = WorkerConfig {
            name: "worker".into(),
            ..WorkerConfig::default()
        };
        let worker = Transport::new(config, Some(Duration::from_secs(6)), OsString::new());
        let mut seen = Seen::default();
        assert!(!seen.waits(&worker, &strict, began) && !seen.awaits_worker());
        seen.answered("worker");
        assert!(seen.waits(&worker, &strict, began));
        assert!(seen.waits(&worker, &strict, at(59)));
        assert!(!seen.waits(&worker, &strict, at(60)));
        assert!(seen.waits(&worker, &docker, at(3600)));
        // An answer starts the time over.
        seen.answered("worker");
        assert!(!seen.awaits_worker());
        assert!(seen.waits(&worker, &strict, at(3600)));
    }

    #[test]
    fn a_failed_monitor_is_removed_and_does_not_block_stopping() {
        let dir = tempfile::tempdir().unwrap();
        let coordinator = coordinator(dir.path());
        let done = CancellationToken::new();
        let task = Task {
            context: Context::background(),
            done: done.clone(),
            last: Arc::default(),
        };
        coordinator.state().jobs.insert("id".into(), task);
        coordinator.state().running += 1;
        let monitor = Monitor {
            coordinator: coordinator.clone(),
            id: "id".into(),
            done: done.clone(),
        };
        let failed = runtime().spawn(async move {
            let _monitor = monitor;
            panic!("inside a monitor");
        });
        assert!(block_on(failed).is_err());
        assert!(done.is_cancelled() && coordinator.state().jobs.is_empty());
        coordinator.close();
    }

    #[test]
    fn claims_exclude_each_other_and_leave_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let coordinator = coordinator(dir.path());
        block_on(async {
            let first = coordinator.claim("a").await;
            let short = Context::background().timeout(std::time::Duration::from_millis(20));
            // Giving up does not disturb the holder.
            assert!(short.run(coordinator.claim("a")).await.is_err());
            assert_eq!(coordinator.state().claims.len(), 1);
            drop(coordinator.claim("b").await);
            drop(first);
            drop(coordinator.claim("a").await);
        });
        assert!(coordinator.state().claims.is_empty());
    }
}
