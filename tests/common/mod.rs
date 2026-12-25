//! Fixtures: isolated workers, coordinators, sockets and native units.
#![allow(dead_code)]

use relay_jobs::{
    context::Context,
    error::{Kind, Result},
    job::{
        backend,
        config::{Config, Retention, WorkerConfig},
        coordinator::Coordinator,
        model::{PREPARED, Paths, Record, Request, Spec, new_id, valid_id},
        rpc::Rpc,
        server::{self, Handler},
        store::Store,
        transport::Transport,
        worker::{self, Worker},
    },
    paths,
};
use std::{
    ffi::{OsStr, OsString},
    fs,
    ops::Deref,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{Arc, LazyLock},
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tempfile::TempDir;

pub const BINARY: &str = env!("CARGO_BIN_EXE_relay-jobs");

/// Waits for background work on a machine that may be busy.
pub const PATIENCE: Duration = Duration::from_secs(60);

static NATIVE: LazyLock<bool> = LazyLock::new(|| {
    let mut probe = if cfg!(target_os = "macos") {
        let mut probe = Command::new("/bin/launchctl");
        probe.arg("print").arg(format!("user/{}", rustix_uid()));
        probe
    } else {
        let mut probe = Command::new("systemctl");
        probe.args(["--user", "show-environment"]);
        probe
    };
    probe
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
});

fn rustix_uid() -> u32 {
    use std::os::unix::fs::MetadataExt;
    fs::metadata("/proc/self")
        .or_else(|_| fs::metadata(std::env::temp_dir()))
        .expect("a directory this user owns")
        .uid()
}

/// Whether the native manager is reachable. Lifecycle tests need it.
pub fn native_manager() -> bool {
    if !*NATIVE {
        eprintln!("skipped: needs the native user service manager");
    }
    *NATIVE
}

pub fn root_user() -> bool {
    Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|output| output.stdout == b"0\n")
}

/// Where scratch files live: in memory where programs can also run from there.
/// Requests have fixed limits, which a disk that stalls for seconds exceeds.
static SCRATCH: LazyLock<PathBuf> = LazyLock::new(|| {
    if memory_runs_programs() {
        "/dev/shm".into()
    } else {
        std::env::temp_dir()
    }
});

#[cfg(target_os = "linux")]
fn memory_runs_programs() -> bool {
    rustix::fs::statvfs("/dev/shm")
        .is_ok_and(|info| !info.f_flag.contains(rustix::fs::StatVfsMountFlags::NOEXEC))
        && tempfile::tempdir_in("/dev/shm").is_ok()
}

#[cfg(not(target_os = "linux"))]
fn memory_runs_programs() -> bool {
    false
}

/// A scratch directory.
pub fn scratch() -> TempDir {
    tempfile::tempdir_in(&*SCRATCH).unwrap()
}

/// A scratch directory whose sockets fit the kernel's address limit.
pub fn short_dir() -> TempDir {
    let root = if SCRATCH.starts_with("/dev/shm") {
        &SCRATCH
    } else {
        Path::new("/tmp")
    };
    tempfile::Builder::new()
        .prefix("rjt-")
        .tempdir_in(root)
        .unwrap()
}

pub fn write_tool(path: &Path, script: &str) {
    let draft = path.with_extension("draft");
    fs::write(&draft, script).unwrap();
    fs::set_permissions(&draft, fs::Permissions::from_mode(0o755)).unwrap();
    copy_program(&draft, path);
    fs::remove_file(draft).unwrap();
}

/// Copies an executable. A child this process starts meanwhile would hold a
/// file it writes open and keep it from running, so another process writes it.
pub fn copy_program(from: &Path, to: &Path) {
    let copied = Command::new("cp").args([from, to]).status().unwrap();
    assert!(copied.success());
}

/// A search path whose `systemd-run` gives supervisors a scratch home, so they
/// never read the real user's configuration.
pub fn isolated_search(dir: &Path) -> OsString {
    let shims = dir.join("shims");
    fs::create_dir_all(&shims).unwrap();
    let current = paths::search_path();
    if let Ok(real) = paths::look_path(OsStr::new("systemd-run"), &current) {
        let home = dir.join("home");
        fs::create_dir_all(&home).unwrap();
        let mut settings = format!("--setenv=HOME='{}'", home.display());
        for name in ["CONFIG", "STATE", "CACHE", "DATA"] {
            settings.push_str(&format!(
                " --setenv=XDG_{name}_HOME='{}/{name}'",
                home.display()
            ));
        }
        if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
            settings.push_str(&format!(" --setenv=LLVM_PROFILE_FILE='{profile}'"));
        }
        write_tool(
            &shims.join("systemd-run"),
            &format!("#!/bin/sh\nexec '{}' {settings} \"$@\"\n", real.display()),
        );
    }
    prepend(&shims, &current)
}

pub fn prepend(directory: &Path, search: &OsStr) -> OsString {
    let mut joined = OsString::from(directory);
    joined.push(":");
    joined.push(search);
    joined
}

pub fn rsync() -> String {
    paths::look_path(OsStr::new("rsync"), &paths::search_path())
        .expect("rsync is required for tests")
        .to_string_lossy()
        .into_owned()
}

/// A worker with its own state, cache and sources. Dropping it stops whatever
/// native units it left behind.
pub struct TestWorker {
    pub worker: Arc<Worker>,
    pub dir: TempDir,
}

impl Deref for TestWorker {
    type Target = Arc<Worker>;

    fn deref(&self) -> &Self::Target {
        &self.worker
    }
}

impl Drop for TestWorker {
    fn drop(&mut self) {
        stop_executions(&self.worker.store, &self.worker.search);
    }
}

pub fn test_worker_with(slots: i64, change: impl FnOnce(&mut Worker, &Path)) -> TestWorker {
    let dir = scratch();
    let mut worker = Worker::new(
        Store::new(dir.path().join("state")),
        dir.path().join("cache"),
        BINARY.into(),
        slots,
    );
    worker.rsync = rsync();
    worker.search = isolated_search(dir.path());
    change(&mut worker, dir.path());
    TestWorker {
        worker: Arc::new(worker),
        dir,
    }
}

pub fn test_worker(slots: i64) -> TestWorker {
    test_worker_with(slots, |_, _| {})
}

/// Stops units a test left behind. Only jobs that may own a unit are queried,
/// so tests that never start one run without a native manager.
pub fn stop_executions(store: &Store, search: &OsStr) {
    if !*NATIVE {
        return;
    }
    let Ok(entries) = fs::read_dir(store.dir.join("jobs")) else {
        return;
    };
    let context = Context::background().timeout(PATIENCE);
    for entry in entries.flatten() {
        let id = entry.file_name().to_string_lossy().into_owned();
        if !valid_id(&id) {
            continue;
        }
        let record = store.get(&id);
        match &record {
            Err(error) if error.is(Kind::NotFound) => continue,
            Ok(record) if record.state == PREPARED => continue,
            _ => {}
        }
        let finished = record.is_ok_and(|record| record.terminal() && record.state != "lost");
        if !finished && backend::execution_active(&context, store, &id, search).unwrap_or_default()
        {
            let _ = backend::stop_execution(&context, store, &id, search);
        }
        let _ = backend::finish_execution(&context, store, &id);
    }
}

/// A request from a new source directory, which lives as long as the fixture.
pub struct Source {
    pub dir: TempDir,
}

impl Source {
    pub fn new() -> Self {
        Self { dir: scratch() }
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn request(&self, command: &[&str]) -> Request {
        Request {
            id: new_id(),
            source: self.path().to_str().unwrap().to_owned(),
            display_name: None,
            spec: Spec {
                command: command.iter().map(|part| (*part).to_owned()).collect(),
                ..Spec::default()
            },
        }
    }
}

/// A handler served on its own socket until dropped.
pub struct Endpoint {
    pub socket: PathBuf,
    context: Context,
    thread: Option<JoinHandle<Result<()>>>,
    _dir: TempDir,
}

impl Endpoint {
    pub fn new(handler: Handler) -> Self {
        Self::service(handler.into())
    }

    pub fn service(service: server::Service) -> Self {
        Self::serving(move |context, socket| server::serve(context, socket, &service, || Ok(())))
    }

    pub fn worker(worker: &Arc<Worker>) -> Self {
        Self::new(worker::handler(worker))
    }

    pub fn serving(run: impl FnOnce(&Context, &Path) -> Result<()> + Send + 'static) -> Self {
        let dir = short_dir();
        let socket = dir.path().join("api");
        let context = Context::background();
        let thread = std::thread::spawn({
            let (context, socket) = (context.clone(), socket.clone());
            move || run(&context, &socket)
        });
        let mut endpoint = Self {
            socket,
            context,
            thread: Some(thread),
            _dir: dir,
        };
        let deadline = Instant::now() + PATIENCE;
        while !connects(&endpoint.socket) {
            if endpoint
                .thread
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
            {
                let result = endpoint.thread.take().unwrap().join().unwrap();
                panic!("the socket failed to start: {result:?}");
            }
            assert!(Instant::now() < deadline, "the socket did not start");
            std::thread::sleep(Duration::from_millis(1));
        }
        endpoint
    }

    pub fn socket_text(&self) -> String {
        self.socket.to_str().unwrap().to_owned()
    }

    /// Stops serving and reports how it ended.
    pub fn stop(mut self) -> Result<()> {
        self.context.cancel();
        self.thread.take().unwrap().join().unwrap()
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.context.cancel();
        if let Some(thread) = self.thread.take() {
            let result = thread.join().unwrap();
            if !std::thread::panicking() {
                result.unwrap();
            }
        }
    }
}

/// A client whose requests a loaded machine still answers in time.
pub fn patient_rpc(socket: impl Into<PathBuf>) -> Rpc {
    Rpc::new(socket).limited(PATIENCE)
}

/// A transport whose requests a loaded machine still answers in time.
pub fn patient_transport(
    config: WorkerConfig,
    timeout: Option<Duration>,
    search: OsString,
) -> Transport {
    let mut transport = Transport::new(config, timeout, search);
    transport.request_limit = PATIENCE;
    transport
}

pub fn connects(socket: &Path) -> bool {
    std::os::unix::net::UnixStream::connect(socket).is_ok()
}

pub fn worker_config(name: &str, socket: &str, labels: &[&str]) -> WorkerConfig {
    WorkerConfig {
        name: name.into(),
        socket: socket.into(),
        labels: labels.iter().map(|label| (*label).to_owned()).collect(),
        ..WorkerConfig::default()
    }
}

/// Configuration with an availability budget that a loaded machine keeps.
pub fn workers_config(workers: Vec<WorkerConfig>) -> Config {
    let mut config = Config {
        workers,
        ..Config::default()
    };
    config.coordinator.worker_timeout = Some("30s".into());
    config
}

/// A coordinator that is closed, with its fallback executions stopped, when it
/// is dropped.
pub struct TestCoordinator {
    pub coordinator: Arc<Coordinator>,
    pub context: Context,
    search: OsString,
    _tools: TempDir,
}

impl Deref for TestCoordinator {
    type Target = Arc<Coordinator>;

    fn deref(&self) -> &Self::Target {
        &self.coordinator
    }
}

impl Drop for TestCoordinator {
    fn drop(&mut self) {
        self.coordinator.close();
        stop_executions(&self.coordinator.local.store, &self.search);
    }
}

pub fn coordinator_with(
    state: &Path,
    config: &Config,
    binary: &str,
    retention: Retention,
) -> TestCoordinator {
    // The parent of a state directory can be the system temp directory.
    // Keep each supervisor script and scratch home private to this fixture.
    let tools = scratch();
    let search = isolated_search(tools.path());
    let paths = Paths {
        state: state.to_owned(),
        ..Paths::default()
    };
    let mut coordinator =
        Coordinator::new(&paths, config, binary.into(), retention, search.clone());
    for worker in &mut coordinator.workers {
        // A request that times out may still take effect, which tests would
        // otherwise see on a loaded machine.
        worker.request_limit = Duration::from_secs(30);
    }
    TestCoordinator {
        coordinator: Arc::new(coordinator),
        context: Context::background(),
        search,
        _tools: tools,
    }
}

pub fn coordinator(state: &Path, workers: Vec<WorkerConfig>) -> TestCoordinator {
    coordinator_with(
        state,
        &workers_config(workers),
        BINARY,
        Retention::default(),
    )
}

/// Polls until a receipt reaches one of the states.
pub fn wait(mut get: impl FnMut() -> Result<Record>, states: &[&str]) -> Record {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let record = get().unwrap();
        if states.contains(&record.state.as_str()) {
            return record;
        }
        assert!(Instant::now() < deadline, "timed out: {record:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !ready() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Reserves and starts a request.
pub fn start(worker: &Worker, request: &Request) -> Record {
    let record = worker.prepare(request).unwrap();
    worker.start(&Context::background(), &request.id).unwrap();
    record
}

/// The executable with a scratch home and nothing inherited from the user.
pub struct Cli {
    pub home: TempDir,
    pub search: OsString,
}

impl Cli {
    pub fn new() -> Self {
        let home = short_dir();
        let search = isolated_search(home.path());
        Self { home, search }
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.home.path().join(name)
    }

    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .env_clear()
            .env("HOME", self.home.path())
            .env("PATH", &self.search)
            .current_dir(self.home.path())
            .stdin(Stdio::null());
        for name in [
            "XDG_RUNTIME_DIR",
            "DBUS_SESSION_BUS_ADDRESS",
            "LLVM_PROFILE_FILE",
            "TMPDIR",
        ] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    /// Runs in agent mode.
    pub fn agent(&self, args: &[&str]) -> Output {
        self.command(args).env("AGENT", "1").output().unwrap()
    }

    /// Starts a service and waits for its socket.
    pub fn serve(&self, socket: &Path, args: &[&str]) -> Service {
        let child = self
            .command(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut service = Service(Some(child));
        let deadline = Instant::now() + PATIENCE;
        while !connects(socket) {
            if service.0.as_mut().unwrap().try_wait().unwrap().is_some() {
                let output = service.0.take().unwrap().wait_with_output().unwrap();
                panic!("the service exited: {output:?}");
            }
            assert!(Instant::now() < deadline, "the service did not listen");
            std::thread::sleep(Duration::from_millis(2));
        }
        service
    }
}

pub struct Service(Option<std::process::Child>);

impl Service {
    /// Takes charge of a service that was started another way.
    pub fn started(child: std::process::Child) -> Self {
        Self(Some(child))
    }

    pub fn signal(&self, signal: &str) {
        let pid = self.0.as_ref().unwrap().id();
        signal_process(pid, signal);
    }

    /// Asks the service to stop and collects its output.
    pub fn stop(mut self) -> Output {
        self.signal("TERM");
        self.0.take().unwrap().wait_with_output().unwrap()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            signal_process(child.id(), "TERM");
            child.wait().unwrap();
        }
    }
}

pub fn signal_process(pid: u32, signal: &str) {
    Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .unwrap();
}

pub fn text(data: &[u8]) -> String {
    String::from_utf8_lossy(data).into_owned()
}
