//! Native launchd supervision.
#![cfg(target_os = "macos")]

mod common;

use common::*;
use relay_jobs::{
    context::Context,
    error::Kind,
    job::{
        backend::{command_unit, finish_execution, stop_execution, unit},
        model::{Record, new_id},
        store::{Lock, Store},
        worker::Worker,
    },
    launchd,
};
use std::{
    ffi::OsStr,
    fs,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

fn background() -> Context {
    Context::background()
}

fn finished(worker: &Worker, id: &str) -> Record {
    wait(
        || worker.status(&background(), id),
        &["succeeded", "failed", "canceled", "lost"],
    )
}

#[test]
fn executions_survive_a_new_agent() {
    assert!(native_manager(), "the launchd user domain is required");
    let worker = test_worker(2);
    let source = Source::new();
    let script = "printf start; sleep 2; printf end; printf error >&2; printf x >> marker; exit 7";
    let request = source.request(&["/bin/sh", "-c", script]);
    let record = start(&worker, &request);
    // Replace the API agent while the supervisor and its command run.
    let replacement = Worker::new(worker.store.clone(), worker.cache.clone(), BINARY.into(), 2);
    replacement.start(&background(), &request.id).unwrap();
    let done = finished(&replacement, &request.id);
    assert_eq!((done.state.as_str(), done.exit_code), ("failed", 7));
    for (path, want) in [
        (worker.store.path(&request.id, "stdout"), "startend"),
        (worker.store.path(&request.id, "stderr"), "error"),
        (Path::new(&record.workspace).join("marker"), "x"),
    ] {
        assert_eq!(fs::read_to_string(path).unwrap(), want);
    }
}

#[test]
fn cancellation_and_supervisor_loss_stop_descendants() {
    assert!(native_manager(), "the launchd user domain is required");
    for lost in [false, true] {
        let worker = test_worker(1);
        let source = Source::new();
        let request = source.request(&["/bin/sh", "-c", "sleep 120 & echo $! > child.pid; wait"]);
        let record = start(&worker, &request);
        let pid_file = Path::new(&record.workspace).join("child.pid");
        wait_for("the child", || {
            fs::read(&pid_file).is_ok_and(|pid| pid.ends_with(b"\n"))
        });
        let pid = fs::read_to_string(&pid_file).unwrap().trim().to_owned();
        let target = |label: &str| format!("{}/{label}", launchd::domain());
        for label in [unit(&request.id), command_unit(&request.id)] {
            let output = Command::new("/bin/launchctl")
                .args(["print", &target(&label)])
                .output()
                .unwrap();
            let dump = text(&output.stdout);
            assert!(dump.contains("\n\tspawn type = daemon (3)\n"), "{dump}");
        }
        let want = if lost {
            let status = Command::new("/bin/launchctl")
                .args(["kill", "SIGKILL", &target(&unit(&request.id))])
                .status()
                .unwrap();
            assert!(status.success());
            "lost"
        } else {
            worker.cancel(&background(), &request.id).unwrap();
            // Cancellation returns only after the workspace is released.
            worker.store.workspace_lock(&request.source).unwrap();
            "canceled"
        };
        assert_eq!(finished(&worker, &request.id).state, want);
        wait_for("the child to end", || {
            !Command::new("kill")
                .args(["-0", &pid])
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        });
    }
}

#[test]
fn stopping_waits_for_the_supervisor() {
    let dir = scratch();
    let store = Store::new(dir.path());
    let id = new_id();
    let held = Lock::try_acquire(&store.path(&id, "execution.lock")).unwrap();
    let short = background().timeout(Duration::from_millis(500));
    let error = stop_execution(&short, &store, &id, OsStr::new(""))
        .result
        .unwrap_err();
    assert!(error.is(Kind::DeadlineExceeded), "{error}");
    std::thread::scope(|scope| {
        let released = scope.spawn(|| finish_execution(&background(), &store, &id));
        std::thread::sleep(Duration::from_millis(75));
        drop(held);
        released.join().unwrap().unwrap();
    });
    let broken = new_id();
    fs::write(dir.path().join("jobs").join(&broken), "").unwrap();
    let error = stop_execution(&background(), &store, &broken, OsStr::new(""))
        .result
        .unwrap_err();
    assert!(!error.is(Kind::LockBusy), "{error}");
}

#[test]
fn a_job_finishing_during_a_status_query_is_unloaded() {
    assert!(native_manager(), "the launchd user domain is required");
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["/usr/bin/true"]);
    start(&worker, &request);
    let loaded = || launchd::inspect(&background(), &unit(&request.id)).unwrap();
    wait_for("the supervisor to exit", || {
        let state = loaded();
        !state.active && state.exit_code.is_some()
    });
    // Make the query start on a running receipt and find the final one under the
    // receipt lock, as when the job completes between its two reads.
    let done = worker.store.get(&request.id).unwrap();
    assert!(done.terminal(), "{}", done.state);
    let mut running = done.clone();
    running.state = "running".into();
    worker.store.put(&running).unwrap();
    let lock = worker.store.record_lock(&request.id).unwrap();
    std::thread::scope(|scope| {
        let query = scope.spawn(|| worker.status(&background(), &request.id));
        std::thread::sleep(Duration::from_millis(500));
        worker.store.put(&done).unwrap();
        drop(lock);
        assert_eq!(query.join().unwrap().unwrap().state, "succeeded");
    });
    assert!(!loaded().exists, "the supervisor is still loaded");
}

#[test]
fn completed_jobs_report_their_state() {
    let dir = scratch();
    let context = background().timeout(PATIENCE);
    let marker = dir.path().join("done");
    let plist = dir.path().join("job.plist");
    let spec = launchd::Spec {
        label: format!("com.relay-jobs.probe.{}", new_id()),
        arguments: vec!["/usr/bin/touch".into(), marker.to_str().unwrap().to_owned()],
        ..launchd::Spec::default()
    };
    launchd::write(&context, &plist, &spec).unwrap();
    launchd::start(&context, &plist).1.unwrap();
    let mut state = launchd::State::default();
    wait_for("the job", || {
        state = launchd::inspect(&context, &spec.label).unwrap();
        !state.active && state.exit_code.is_some()
    });
    launchd::stop(&context, &spec.label).1.unwrap();
    assert_eq!(state.exit_code, Some(0));
    assert!(marker.exists());
}

#[test]
fn service_installation_needs_linux() {
    let cli = Cli::new();
    let output = cli.run(&["service", "install", "--role", "worker", "--binary", BINARY]);
    assert_eq!(output.status.code(), Some(1));
    assert!(text(&output.stderr).contains("service install requires Linux"));
    assert!(!cli.path(".local/share/relay-jobs").exists());
}
