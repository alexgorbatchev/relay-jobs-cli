//! Submission, scheduling, cancellation and the coordinator's API.

use super::{
    config::{Config, Retention, WorkerConfig},
    model::{
        CANCEL_TIMEOUT, CANCELED, CANCELED_EXIT, CANCELING, CONNECT_TIMEOUT, Health, PREPARED,
        Paths, QUEUED, Record, Request, STARTING, SYNCING, Spec, WorkerReceipt,
    },
    server::{self, Handler, Response},
    store::Store,
    sync::{LEASE_REFRESH, sync_workspace},
    transport::Transport,
    worker::Worker,
};
use crate::{
    context::{Context, block_on},
    duration::Span,
    error::{Error, Kind, Result},
    log,
    timestamp::Timestamp,
};
use hyper::Method;
use std::{
    collections::HashMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
};
use tokio_util::sync::CancellationToken;

pub struct Coordinator {
    pub store: Store,
    pub workers: Vec<Transport>,
    pub local: Arc<Worker>,
    pub retention: Retention,
    state: Mutex<State>,
    idle: Condvar,
}

#[derive(Default)]
struct State {
    jobs: HashMap<String, Task>,
    /// Monitor threads that have not exited.
    running: usize,
    closed: bool,
}

#[derive(Clone)]
struct Task {
    context: Context,
    done: CancellationToken,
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
            Store::new(paths.state.join("local")),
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
            state: Mutex::default(),
            idle: Condvar::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Every change to the state is complete before its lock is released.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Resumes every unfinished job under its existing ID.
    pub fn start(self: &Arc<Self>, context: &Context) -> Result<()> {
        let mut state = self.state();
        for record in self.store.list()? {
            if !record.terminal() {
                self.launch(&mut state, context, record);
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

    fn launch(self: &Arc<Self>, state: &mut State, context: &Context, record: Record) {
        if state.closed {
            return;
        }
        let task = Task {
            context: context.child(),
            done: CancellationToken::new(),
        };
        let id = record.id().to_owned();
        state.jobs.insert(id.clone(), task.clone());
        state.running += 1;
        let coordinator = self.clone();
        std::thread::spawn(move || {
            if let Err(error) = coordinator.run(&task.context, record) {
                log::error(
                    "job monitor stopped",
                    &[("id", &id), ("error", error.message())],
                );
            }
            let mut state = coordinator.state();
            state.jobs.remove(&id);
            state.running -= 1;
            task.done.cancel();
            coordinator.idle.notify_all();
        });
    }

    pub fn submit(self: &Arc<Self>, context: &Context, request: &Request) -> Result<Record> {
        let mut state = self.state();
        if state.closed {
            return Err(Error::new("coordinator is stopping"));
        }
        request
            .validate()
            .map_err(|error| Error::api(400, error.message()))?;
        if !fs::metadata(&request.source).is_ok_and(|info| info.is_dir()) {
            return Err(Error::api(400, "source must be an accessible directory"));
        }
        match self.store.get(&request.id) {
            Ok(existing) if existing.request == *request => return Ok(existing),
            Ok(_) => return Err(Error::api(409, "ID already used for another request")),
            Err(error) if !error.is(Kind::NotFound) => return Err(error),
            Err(_) => {}
        }
        let record = Record {
            request: request.clone(),
            state: QUEUED.into(),
            exit_code: -1,
            created: Timestamp::utc(),
            ..Record::default()
        };
        self.store.put(&record)?;
        self.launch(&mut state, context, record.clone());
        Ok(record)
    }

    /// Eligible workers with a free slot, best first, and whether any eligible
    /// worker is busy.
    pub fn candidates(
        &self,
        context: &Context,
        record: &Record,
    ) -> Result<(Vec<Candidate<'_>>, bool)> {
        let eligible: Vec<&Transport> = self
            .workers
            .iter()
            .filter(|worker| eligible(&worker.config, &record.request.spec))
            .collect();
        if eligible.is_empty() {
            return Err(Error::new("no workers match this job"));
        }
        let probes = std::thread::scope(|scope| {
            let threads: Vec<_> = eligible
                .iter()
                .map(|worker| scope.spawn(|| worker.health(context, &record.request)))
                .collect();
            threads
                .into_iter()
                .map(|thread| {
                    thread
                        .join()
                        .unwrap_or_else(|p| std::panic::resume_unwind(p))
                })
                .collect::<Vec<_>>()
        });
        let mut available = Vec::new();
        let mut misconfigured = Vec::new();
        let mut busy = false;
        for (transport, probe) in eligible.into_iter().zip(probes) {
            let name = &transport.config.name;
            match probe {
                Err(error) if error.api_status().is_some() => {
                    misconfigured.push(error.message().to_owned());
                }
                Err(_) => {}
                Ok(health) if !health.missing.is_empty() => {
                    misconfigured.push(format!(
                        "{name} missing tools: {}",
                        health.missing.join(",")
                    ));
                }
                Ok(health) if health.busy >= health.slots => busy = true,
                Ok(health) => available.push(Candidate { transport, health }),
            }
        }
        available.sort_by(|a, b| {
            (!a.health.warm, a.health.busy, &a.transport.config.name).cmp(&(
                !b.health.warm,
                b.health.busy,
                &b.transport.config.name,
            ))
        });
        if available.is_empty() && !misconfigured.is_empty() {
            return Err(Error::new(format!(
                "worker configuration: {}",
                misconfigured.join("; ")
            )));
        }
        Ok((available, busy))
    }

    /// Tries to place a queued job. It stays queued while eligible workers are
    /// busy.
    pub fn assign(&self, context: &Context, record: &mut Record) -> Result<()> {
        context.check()?;
        let (options, mut busy) = self.candidates(context, record)?;
        for option in options {
            let transport = option.transport;
            let reserved =
                transport.call::<_, Record>(context, Method::POST, "/jobs", Some(&record.request));
            let prepared = match reserved {
                Ok(prepared) => prepared,
                Err(error) => match error.api_status() {
                    Some(409) => {
                        busy = true;
                        continue;
                    }
                    Some(_) => return Err(error.context("reserve worker")),
                    // A reservation cannot execute; another reachable worker may
                    // accept it safely.
                    None => continue,
                },
            };
            if prepared.state != PREPARED {
                return Err(Error::new(format!(
                    "worker reservation is {}",
                    prepared.state
                )));
            }
            record.worker.clone_from(&transport.config.name);
            record.state = SYNCING.into();
            record.workspace.clone_from(&prepared.workspace);
            self.store.put(record)?;
            if let Err(error) = sync_workspace(context, transport, &prepared, LEASE_REFRESH) {
                // No execution has been requested. Release the reservation before
                // considering another host. Synchronization failures may be
                // permissions or invalid exclusions, so they never run locally.
                return Err(release(transport, record.id(), error));
            }
            record.state = STARTING.into();
            record.submitted = true;
            self.store.put(record)?;
            // A start request is never retried on another worker, even when its
            // reply is lost.
            let started = transport.post(context, &format!("/jobs/{}/start", record.id()));
            if let Err(error) = started {
                record.error =
                    format!("start reply unavailable; recovering the same job ID: {error}");
                self.store.put(record)?;
            }
            return Ok(());
        }
        if busy {
            return Ok(());
        }
        if record.request.spec.unavailable == "local" {
            return self.assign_local(context, record);
        }
        Err(Error::new(
            "no reachable worker; local fallback is disabled",
        ))
    }

    fn assign_local(&self, context: &Context, record: &mut Record) -> Result<()> {
        let prepared = match self.local.prepare(&record.request) {
            Ok(prepared) => prepared,
            Err(error) if error.api_status() == Some(409) => return Ok(()),
            Err(error) => return Err(error),
        };
        record.worker = "local".into();
        record.workspace = prepared.workspace;
        record.state = STARTING.into();
        record.submitted = true;
        self.store.put(record)?;
        if let Err(error) = self.local.start(context, record.id()) {
            record.error = error.message().to_owned();
            self.store.put(record)?;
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

    pub fn status(&self, context: &Context, record: &Record) -> Result<Record> {
        if record.worker == "local" {
            return self.local.status(context, record.id());
        }
        let target = format!("/jobs/{}", record.id());
        self.worker(record)?
            .call(context, Method::GET, &target, None::<&()>)
    }

    pub fn cancel(self: &Arc<Self>, context: &Context, id: &str) -> Result<Record> {
        let running = self.state().jobs.get(id).cloned();
        if let Some(task) = running {
            task.context.cancel();
            block_on(context.run(task.done.cancelled()))?;
        }
        let mut record = self.store.get(id)?;
        if record.terminal() {
            return Ok(record);
        }
        record.state = CANCELING.into();
        self.store.put(&record)?;
        if let Err(error) = self.cancel_worker(context, &record) {
            // Keep trying after this request ends.
            self.launch(&mut self.state(), &Context::background(), record.clone());
            if error.is(Kind::LogsPending) {
                return Ok(record);
            }
            return Err(error);
        }
        record.finish(CANCELED, CANCELED_EXIT);
        record.error.clear();
        self.store.put(&record)?;
        Ok(record)
    }

    /// Cancels on the assigned worker and collects the output it left.
    pub fn cancel_worker(&self, context: &Context, record: &Record) -> Result<()> {
        if record.worker.is_empty() {
            return Ok(());
        }
        let id = record.id();
        let canceled = if record.worker == "local" {
            self.local.cancel(context, id).map(drop)
        } else if let Some(worker) = self.find_worker(&record.worker) {
            worker.connect(context).and_then(|rpc| {
                rpc.limited(CANCEL_TIMEOUT)
                    .post(context, &format!("/jobs/{id}/cancel"))
            })
        } else {
            Err(Error::new("assigned worker is not configured"))
        };
        match canceled {
            // The reservation never reached the worker.
            Err(error) if error.api_status() == Some(404) && !record.submitted => Ok(()),
            Err(error) => Err(error),
            Ok(()) => self.copy_logs(context, record),
        }
    }

    /// Every receipt, newest submission first.
    pub fn list(&self) -> Result<Vec<Record>> {
        let mut records = self.store.list()?;
        records.sort_by(|a, b| b.created.cmp(&a.created).then_with(|| a.id().cmp(b.id())));
        Ok(records)
    }

    /// Probes every configured worker at once, in configuration order.
    pub fn list_workers(&self, context: &Context, budget: Option<Span>) -> Vec<WorkerReceipt> {
        let probe = |worker: &Transport| {
            let budget = budget.map_or(worker.timeout, Span::to_std);
            let probed = worker.health_within(context, &Request::default(), budget);
            let (health, error) = match probed {
                Ok(health) => (health, String::new()),
                Err((health, error)) => (health, error.message().to_owned()),
            };
            WorkerReceipt {
                name: worker.config.name.clone(),
                health,
                error,
            }
        };
        std::thread::scope(|scope| {
            let threads: Vec<_> = self
                .workers
                .iter()
                .map(|worker| scope.spawn(|| probe(worker)))
                .collect();
            threads
                .into_iter()
                .map(|thread| {
                    thread
                        .join()
                        .unwrap_or_else(|p| std::panic::resume_unwind(p))
                })
                .collect()
        })
    }
}

fn release(transport: &Transport, id: &str, error: Error) -> Error {
    let cleanup = Context::background().timeout(CONNECT_TIMEOUT);
    match transport.post(&cleanup, &format!("/jobs/{id}/cancel")) {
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
pub fn handler(coordinator: &Arc<Coordinator>, context: &Context) -> Handler {
    let (coordinator, context) = (coordinator.clone(), context.clone());
    Arc::new(move |request: &server::Request| route(&coordinator, &context, request))
}

fn route(coordinator: &Arc<Coordinator>, context: &Context, request: &server::Request) -> Response {
    let segments = request.segments();
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    let post = request.method == Method::POST;
    match segments[..] {
        ["jobs"] if request.is_read() => Response::result(coordinator.list()),
        ["jobs"] if post => match request.decode::<Request>() {
            Ok(input) => Response::result(coordinator.submit(context, &input)),
            Err(response) => response,
        },
        ["jobs", id] if request.is_read() && !id.is_empty() => {
            Response::result(coordinator.store.get(id))
        }
        ["jobs", id, "cancel"] if post && !id.is_empty() => {
            Response::result(coordinator.cancel(&request.context, id))
        }
        ["jobs", id, "log"] if request.is_read() && !id.is_empty() => {
            coordinator.store.serve_log(id, request)
        }
        ["workers"] if request.is_read() => workers(coordinator, request),
        ["jobs"] => Response::method_not_allowed("GET, HEAD, POST"),
        ["workers"] => Response::method_not_allowed("GET, HEAD"),
        ["jobs", id] | ["jobs", id, "log"] if !id.is_empty() => {
            Response::method_not_allowed("GET, HEAD")
        }
        ["jobs", id, "cancel"] if !id.is_empty() => Response::method_not_allowed("POST"),
        _ => Response::not_found(),
    }
}

fn workers(coordinator: &Coordinator, request: &server::Request) -> Response {
    let budget = match request.parameter("timeout") {
        "" => None,
        text => match Span::parse(text) {
            Ok(span) if span.is_positive() => Some(span),
            _ => return Response::failure(400, "timeout must be a positive duration"),
        },
    };
    Response::json(&coordinator.list_workers(&request.context, budget))
}

/// Serves a coordinator's API and its maintenance until the context ends.
pub fn serve(context: &Context, socket: &Path, coordinator: &Arc<Coordinator>) -> Result<()> {
    coordinator.retention.validate()?;
    super::retention::serve_maintained(
        context,
        socket,
        coordinator.retention.interval,
        &handler(coordinator, context),
        || coordinator.start(context),
        |context, now| coordinator.cleanup(context, now),
    )
}
