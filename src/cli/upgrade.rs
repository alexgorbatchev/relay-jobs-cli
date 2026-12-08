//! Host-local service upgrades from the executable already installed by the package manager.

mod native;

use super::{Session, args, configured_command, settings::Settings};
use crate::{
    context::{Context, block_on},
    durable,
    error::{Error, Kind, Result},
    job::{
        coordinator::DispatchStatus,
        model::{Health, PROTOCOL, Role, WorkerReceipt},
        rpc::Rpc,
        store::Lock,
    },
    paths, process,
};
use std::{
    ffi::OsString,
    fs::{self, OpenOptions},
    os::unix::{fs::OpenOptionsExt, process::CommandExt},
    path::Path,
    process::Stdio,
    time::Duration,
};

const DRAIN: Duration = Duration::from_secs(60);
const START: Duration = Duration::from_secs(30);
const TICK: Duration = Duration::from_millis(200);

pub(super) fn run(session: &mut Session, parsed: &args::Parsed) -> Result<()> {
    let home = paths::home()?;
    let target = native::target(&home);
    let directory = target.parent().expect("the managed binary has a directory");
    let candidate = directory.join("upgrade-candidate");
    let lock_path = directory.join("upgrade.lock");
    let executable = session.executable()?;
    if parsed.is_set("apply") {
        let inherited = rustix::fs::fstat(std::io::stdin()).ok();
        let expected = rustix::fs::stat(&lock_path).ok();
        if executable != candidate
            && fs::canonicalize(&candidate).ok().as_ref() != Some(&executable)
        {
            return Err(Error::new("upgrade apply requires the staged executable"));
        }
        if !inherited.zip(expected).is_some_and(|(actual, expected)| {
            (actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino)
        }) {
            return Err(Error::new("upgrade apply requires the installer lock"));
        }
        let result = apply(&session.context, &home, &target, &executable, parsed);
        let _ = fs::remove_file(&candidate);
        result?;
        return session.out.print("Service upgrade complete\n");
    }

    if !native::installed(&home)? {
        return session
            .out
            .print("No managed Relay Jobs services on this host\n");
    }
    let lock = acquire(&lock_path)?;
    if !parsed.is_set("detach") {
        apply(&session.context, &home, &target, &executable, parsed)?;
        return session.out.print("Service upgrade complete\n");
    }

    let payload = read(&executable)?;
    durable::write_file(&candidate, &payload, 0o755)?;
    let log_path = directory.join("upgrade.log");
    let started = start_detached(&candidate, &log_path, parsed, &lock);
    if started.is_err() {
        let _ = fs::remove_file(&candidate);
    }
    started?;
    session.out.print(&format!(
        "Service upgrade started. Log at {}\n",
        paths::display(&log_path.to_string_lossy())
    ))
}

pub(super) fn acquire(path: &Path) -> Result<Lock> {
    Lock::try_acquire(path).map_err(|error| {
        if error.is(Kind::LockBusy) {
            Error::new("a Relay Jobs service upgrade or installation is already in progress")
        } else {
            error
        }
    })
}

fn start_detached(
    candidate: &Path,
    log_path: &Path,
    parsed: &args::Parsed,
    lock: &Lock,
) -> Result<()> {
    let log = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(log_path)
        .map_err(|error| Error::path("open", log_path, &error))?;
    let errors = log.try_clone().map_err(|error| Error::system(&error))?;
    let held = lock.share().map_err(|error| Error::system(&error))?;
    let mut command = process::command(candidate.as_os_str(), &paths::search_path())?;
    command
        .args(["service", "upgrade", "--apply"])
        // Manager subprocesses open their own stdin, so they cannot retain this lock.
        .stdin(Stdio::from(held))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(errors));
    for name in ["config", "socket"] {
        if let Some(value) = parsed.text(name).filter(|value| !value.is_empty()) {
            command
                .arg(format!("--{name}"))
                .arg(paths::absolute(Path::new(value))?);
        }
    }
    // SAFETY: setsid is an async-signal-safe system call with no captured state.
    unsafe {
        command.pre_exec(|| {
            rustix::process::setsid()?;
            Ok(())
        });
    }
    process::spawn(&mut command, candidate.as_os_str())
        .map(drop)
        .map_err(|error| process::start_error(candidate.as_os_str(), &error))
}

struct Service {
    role: Role,
    name: String,
    pid: u32,
    settings: Settings,
    // Only macOS needs to migrate a previously loaded LaunchAgent.
    #[cfg(target_os = "macos")]
    migration: Option<std::path::PathBuf>,
}

impl Service {
    fn rpc(&self) -> Rpc {
        Rpc::new(&self.settings.paths.socket)
    }
}

fn service_settings(role: Role, argv: Vec<OsString>, parsed: &args::Parsed) -> Result<Settings> {
    let root = configured_command()?;
    let (commands, arguments) = args::find(&root, &argv);
    let mut daemon = args::parse(&commands, arguments)?;
    if daemon.path != [role.name(), "serve"] {
        return Err(Error::new("service must run relay-jobs <role> serve"));
    }
    if let Some(value) = parsed.flags.get("config") {
        daemon.flags.insert("config".into(), value.clone());
    }
    if role == Role::Coordinator
        && let Some(value) = parsed.flags.get("socket")
    {
        daemon.flags.insert("socket".into(), value.clone());
    }
    Settings::resolve(&daemon)
}

fn apply(
    context: &Context,
    home: &Path,
    target: &Path,
    executable: &Path,
    parsed: &args::Parsed,
) -> Result<()> {
    let services = native::discover(&context.timeout(START), home, target, parsed)?;
    let payload = read(executable)?;
    if fs::read(target).is_ok_and(|old| old == payload) && !native::needs_restart(&services, target)
    {
        return Ok(());
    }
    let preflight = context.timeout(START);
    let worker = services.iter().find(|service| service.role == Role::Worker);
    if let Some(worker) = worker {
        let health: Health = worker.rpc().get(&preflight, "/health")?;
        compatible("local worker", health.protocol)?;
    }
    let coordinator = services
        .iter()
        .find(|service| service.role == Role::Coordinator);
    // Compare with workers that can answer before cutover. Offline workers
    // were already unavailable and are screened by the scheduler when they return.
    let mut online = Vec::new();
    let mut resume = false;
    if let Some(coordinator) = coordinator {
        let rpc = coordinator.rpc();
        let status: DispatchStatus = rpc.get(&preflight, "/dispatch").map_err(|error| {
            error
                .context("running coordinator must support dispatch pause before automatic upgrade")
        })?;
        for worker in workers(&preflight, coordinator)? {
            if worker.health.protocol != 0 {
                compatible(&worker.name, worker.health.protocol)?;
                online.push(worker.name);
            }
        }
        resume = !status.paused;
        rpc.post(&preflight, "/dispatch/pause")?;
        let drain = context.timeout(DRAIN);
        let settled = until(&drain, || {
            let status: DispatchStatus = rpc.get(&drain, "/dispatch")?;
            status.ready.then_some(()).ok_or_else(|| {
                Error::new(format!("{} dispatches still settling", status.in_flight))
            })
        });
        if let Err(error) = settled {
            if resume {
                let recovery = Context::background().timeout(START);
                rpc.post(&recovery, "/dispatch/resume")
                    .map_err(|failure| error.clone().join(failure).context("restore dispatch"))?;
            }
            return Err(error.context("upgrade deferred before binary replacement"));
        }
    }

    let cutover = context.timeout(START);
    let result = (|| {
        durable::write_file(target, &payload, 0o755)?;
        // On a combined host restore the local worker before verifying the coordinator.
        for service in services.iter().rev() {
            native::restart(&cutover, service, target)?;
            let rpc = service.rpc();
            match service.role {
                Role::Worker => until(&cutover, || {
                    let health: Health = rpc.get(&cutover, "/health")?;
                    compatible("local worker", health.protocol)
                })?,
                Role::Coordinator => until(&cutover, || {
                    let status: DispatchStatus = rpc.get(&cutover, "/dispatch")?;
                    if !status.ready {
                        return Err(Error::new(
                            "coordinator did not restart with dispatch paused",
                        ));
                    }
                    let workers = workers(&cutover, service)?;
                    for worker in &workers {
                        if worker.health.protocol != 0 {
                            compatible(&worker.name, worker.health.protocol)?;
                        }
                    }
                    for name in &online {
                        if !workers
                            .iter()
                            .any(|worker| worker.name == *name && worker.error.is_empty())
                        {
                            return Err(Error::new(format!("worker {name} has not recovered")));
                        }
                    }
                    Ok(())
                })?,
            }
        }
        if resume && let Some(coordinator) = coordinator {
            coordinator.rpc().post(&cutover, "/dispatch/resume")?;
        }
        Ok(())
    })();
    result.map_err(|error: Error| {
        if coordinator.is_some() {
            error.context("service cutover failed; check coordinator dispatch before resuming")
        } else {
            error.context("worker service cutover failed")
        }
    })
}

fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).map_err(|error| Error::path("read", path, &error))
}

fn compatible(name: &str, protocol: i64) -> Result<()> {
    if protocol == PROTOCOL {
        return Ok(());
    }
    Err(Error::new(format!(
        "{name} uses protocol {protocol}; this build uses {PROTOCOL}; coordinate the protocol upgrade"
    )))
}

fn workers(context: &Context, coordinator: &Service) -> Result<Vec<WorkerReceipt>> {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("timeout", &coordinator.settings.worker_timeout.to_string())
        .finish();
    coordinator
        .rpc()
        .unlimited()
        .get(context, &format!("/workers?{query}"))
}

fn until(context: &Context, mut check: impl FnMut() -> Result<()>) -> Result<()> {
    loop {
        match check() {
            Ok(()) => return Ok(()),
            Err(error) => {
                if block_on(async { context.run(tokio::time::sleep(TICK)).await }).is_err() {
                    return Err(error);
                }
            }
        }
    }
}
