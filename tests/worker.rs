//! Reservations, execution, the worker API and synchronization.

mod common;

use common::*;
use relay_jobs::{
    context::{Context, block_on},
    duration::Span,
    error::Kind,
    job::{
        execution::execute,
        model::{Health, Record, Request, new_id},
        store::Store,
        sync::{Streams, sync_guard, sync_receive, sync_workspace},
        transport::Transport,
        worker::Worker,
    },
    json, process,
    timestamp::Timestamp,
};
#[cfg(target_os = "linux")]
use relay_jobs::{job::store::Lock, paths};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

fn background() -> Context {
    Context::background()
}

fn ago(seconds: i64) -> Timestamp {
    Timestamp::utc().plus(Span::from_secs(-seconds))
}

/// A reservation whose start was already recorded.
fn starting(worker: &Worker, request: &Request) -> Record {
    let mut record = worker.prepare(request).unwrap();
    record.state = "starting".into();
    worker.store.put(&record).unwrap();
    record
}

#[test]
fn a_reservation_requires_the_workers_actual_platform() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut request = source.request(&["true"]);
    let native = std::env::consts::OS;
    let other = if cfg!(target_os = "linux") {
        "macos"
    } else {
        "linux"
    };
    request.spec.platform = Some(other.into());
    let error = worker.prepare(&request).unwrap_err();
    assert_eq!(error.api_status(), Some(400));
    assert_eq!(
        error.message(),
        format!("job requires platform {other}; this worker runs on {native}")
    );
    assert!(
        worker
            .store
            .get(&request.id)
            .unwrap_err()
            .is(Kind::NotFound)
    );
    request.spec.platform = Some(native.into());
    assert_eq!(worker.prepare(&request).unwrap().request, request);
}

#[test]
fn reservations_are_exclusive_and_repeatable() {
    let worker = test_worker(2);
    let (first, second, third) = (Source::new(), Source::new(), Source::new());
    let request = first.request(&["true"]);
    let record = worker.prepare(&request).unwrap();
    assert_eq!(worker.prepare(&request).unwrap().id(), record.id());
    let mut changed = request.clone();
    changed.spec.command = vec!["false".into()];
    let error = worker.prepare(&changed).unwrap_err();
    assert_eq!(error.message(), "job ID already belongs to another request");
    let same_source = first.request(&["true"]);
    let error = worker.prepare(&same_source).unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(409), "workspace busy")
    );
    worker.prepare(&second.request(&["true"])).unwrap();
    let error = worker.prepare(&third.request(&["true"])).unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(409), "worker busy")
    );
    let canceled = worker.cancel(&background(), &request.id).unwrap();
    assert_eq!(
        (canceled.state.as_str(), canceled.exit_code),
        ("canceled", 130)
    );
    worker.prepare(&same_source).unwrap();
    for error in [
        worker.start(&background(), "bad").unwrap_err(),
        worker.cancel(&background(), "bad").unwrap_err(),
        worker.collect_logs("bad").unwrap_err(),
    ] {
        assert_eq!(error.api_status(), Some(400));
    }
    assert!(worker.prepare(&Request::default()).is_err());
    let missing = worker.cancel(&background(), &new_id()).unwrap_err();
    assert!(missing.is(Kind::NotFound));
}

#[test]
fn concurrent_reservations_admit_one() {
    let worker = test_worker(8);
    let source = Source::new();
    let admitted = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                if worker.prepare(&source.request(&["true"])).is_ok() {
                    admitted.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });
    assert_eq!(admitted.into_inner(), 1);
}

#[test]
fn empty_collections_stay_idempotent_after_persistence() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    worker.prepare(&request).unwrap();
    let mut changed = request;
    changed.spec.env = BTreeMap::from([("CHANGED".into(), "value".into())]);
    assert!(worker.prepare(&changed).is_err());
}

#[test]
fn leases_renew_expire_and_never_start_late() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let first = worker.prepare(&request).unwrap();
    let renewed = worker.prepare(&request).unwrap();
    assert!(renewed.lease_until > first.lease_until);
    let expire = || {
        let mut record = renewed.clone();
        record.state = "prepared".into();
        record.lease_until = ago(60);
        worker.store.put(&record).unwrap();
    };
    expire();
    let status = worker.status(&background(), &request.id).unwrap();
    assert_eq!(status.state, "canceled");
    expire();
    let error = worker.start(&background(), &request.id).unwrap_err();
    assert_eq!(error.message(), "source-sync reservation expired");
    expire();
    assert_eq!(worker.prepare(&request).unwrap().state, "canceled");
    // An expired reservation gives way to the next one for its workspace.
    expire();
    worker.reservations().take();
    let next = source.request(&["true"]);
    worker.prepare(&next).unwrap();
}

#[test]
fn executions_keep_bytes_and_happen_once() {
    // Shells differ in the status they give a failed exec. Keep the host's.
    let missing = Command::new("sh")
        .args(["-c", "exec /does/not/exist"])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .code()
        .unwrap();
    for (name, script, code) in [
        (
            "binary",
            r"printf '\357\273\277 \000\377\n'; printf '\000err \r\n' >&2; exit 37",
            37,
        ),
        ("success", "printf '%s' \"$VALUE\"; pwd", 0),
        ("missing", "exec /does/not/exist", missing),
        ("sysexits status", "exit 78", 78),
        ("signal", "kill -TERM $$", 143),
    ] {
        let worker = test_worker(1);
        let source = Source::new();
        let mut request = source.request(&["sh", "-c", script]);
        request.spec.env = BTreeMap::from([("VALUE".into(), "env".into())]);
        let record = starting(&worker, &request);
        execute(&background(), &worker.store, &request.id).unwrap();
        let finished = worker.store.get(&request.id).unwrap();
        assert_eq!(finished.exit_code, code, "{name}: {finished:?}");
        let state = if code == 0 { "succeeded" } else { "failed" };
        assert_eq!(finished.state, state);
        let out = fs::read(worker.store.path(&request.id, "stdout")).unwrap();
        match name {
            "binary" => assert_eq!(out, b"\xef\xbb\xbf \0\xff\n"),
            "success" => assert!(out.starts_with(b"env")),
            _ => {}
        }
        // Even restoring an old starting record cannot replay the marker.
        worker.store.put(&record).unwrap();
        let replay = execute(&background(), &worker.store, &request.id).unwrap_err();
        assert!(replay.is(Kind::AlreadyExists), "{replay}");
    }
}

#[test]
fn commands_run_in_the_job_environment() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut request = source.request(&["custom-tool", "argument"]);
    request.spec.cwd = "sub".into();
    request.spec.env = BTreeMap::from([("PATH".into(), "tools:/usr/bin:/bin".into())]);
    let record = starting(&worker, &request);
    let tools = std::path::Path::new(&record.workspace).join("sub/tools");
    fs::create_dir_all(&tools).unwrap();
    write_tool(
        &tools.join("custom-tool"),
        "#!/bin/sh\nprintf '%s %s' \"$1\" \"${PWD##*/}\"",
    );
    execute(&background(), &worker.store, &request.id).unwrap();
    let out = fs::read(worker.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(text(&out), "argument sub");

    // A program named by a relative path is relative to the job's directory.
    if cfg!(target_os = "macos") {
        return;
    }
    let relative = Source::new();
    let request = relative.request(&["./tool"]);
    let record = starting(&worker, &request);
    write_tool(
        &std::path::Path::new(&record.workspace).join("tool"),
        "#!/bin/sh\nprintf '%s' \"$0\"",
    );
    execute(&background(), &worker.store, &request.id).unwrap();
    let out = fs::read(worker.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(text(&out), "./tool");
}

#[test]
fn scripts_without_an_interpreter_do_not_run() {
    if cfg!(target_os = "macos") {
        return;
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["./script"]);
    let record = starting(&worker, &request);
    write_tool(
        &std::path::Path::new(&record.workspace).join("script"),
        "echo ran\n",
    );
    execute(&background(), &worker.store, &request.id).unwrap();
    let finished = worker.store.get(&request.id).unwrap();
    assert_eq!(
        (finished.state.as_str(), finished.exit_code),
        ("failed", 125)
    );
    assert_eq!(finished.error, "fork/exec ./script: exec format error");
}

#[test]
fn workspace_paths_have_one_spelling() {
    let worker = test_worker_with(2, |worker, dir| {
        worker.cache = format!("{}/x/./a/../cache//", dir.display()).into();
    });
    let source = Source::new();
    let request = source.request(&["true"]);
    let record = worker.prepare(&request).unwrap();
    let clean = worker
        .dir
        .path()
        .join("x/cache/workspaces")
        .join(relay_jobs::job::model::workspace_key(&request.source));
    assert_eq!(record.workspace, clean.to_str().unwrap());
    // Receipts with that spelling are recognized, and so is their workspace.
    let error = worker.prepare(&source.request(&["true"])).unwrap_err();
    assert_eq!(error.message(), "workspace busy");
    worker.cancel(&background(), &request.id).unwrap();
    let future = Timestamp::utc().plus(Span::from_hours(24 * 40));
    worker.cleanup(&background(), future).outcome().unwrap();
    assert!(!clean.exists());
}

#[test]
fn unrunnable_commands_fail_with_infrastructure_status() {
    type Setup = fn(&Worker, &mut Record);
    let cases: [(&str, Setup, &str); 6] = [
        (
            "missing cwd",
            |_, record| record.request.spec.cwd = "missing".into(),
            "lstat ",
        ),
        (
            "escaping symlink",
            |_, record| {
                std::os::unix::fs::symlink(
                    std::env::temp_dir(),
                    std::path::Path::new(&record.workspace).join("escape"),
                )
                .unwrap();
                record.request.spec.cwd = "escape".into();
            },
            "cwd escapes workspace",
        ),
        (
            "missing program",
            |_, record| {
                record.request.spec.command = vec!["relay-jobs-no-such-executable".into()];
            },
            "executable file not found in $PATH",
        ),
        (
            "unstartable program",
            |_, record| record.request.spec.command = vec!["./missing".into()],
            "missing",
        ),
        (
            "stdout directory",
            |worker, record| {
                fs::create_dir_all(worker.store.path(record.id(), "stdout")).unwrap();
            },
            "stdout",
        ),
        (
            "stderr directory",
            |worker, record| {
                fs::create_dir_all(worker.store.path(record.id(), "stderr")).unwrap();
            },
            "stderr",
        ),
    ];
    for (name, setup, reason) in cases {
        let worker = test_worker(1);
        let source = Source::new();
        let mut record = worker.prepare(&source.request(&["true"])).unwrap();
        setup(&worker, &mut record);
        record.state = "starting".into();
        worker.store.put(&record).unwrap();
        execute(&background(), &worker.store, record.id()).unwrap();
        let finished = worker.store.get(record.id()).unwrap();
        assert_eq!(finished.timings.execution_ms, None, "{name}");
        assert_eq!(
            (finished.state.as_str(), finished.exit_code),
            ("failed", 125),
            "{name}"
        );
        assert!(
            finished.error.contains(reason),
            "{name}: {}",
            finished.error
        );
    }
}

#[test]
fn interrupted_executions_are_canceled() {
    for script in [
        "sleep 60",
        // A command that ignores the request is killed after a grace period.
        "trap '' TERM; while :; do sleep 0.1; done",
        "trap 'exit 0' TERM; while :; do sleep 0.1; done",
    ] {
        let worker = test_worker(1);
        let source = Source::new();
        let request = source.request(&["sh", "-c", &format!("echo up; {script}")]);
        starting(&worker, &request);
        let context = background();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let out = worker.store.path(&request.id, "stdout");
                wait_for("the command", || {
                    fs::read(&out).is_ok_and(|out| !out.is_empty())
                });
                context.cancel();
            });
            execute(&context, &worker.store, &request.id).unwrap();
        });
        let finished = worker.store.get(&request.id).unwrap();
        assert_eq!(
            (finished.state.as_str(), finished.exit_code),
            ("canceled", 130)
        );
        // The workspace is free and the finished job cannot run again.
        worker.store.workspace_lock(&request.source).unwrap();
        execute(&background(), &worker.store, &request.id).unwrap();
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    starting(&worker, &request);
    let ended = background();
    ended.cancel();
    execute(&ended, &worker.store, &request.id).unwrap();
    assert_eq!(worker.store.get(&request.id).unwrap().state, "canceled");
    assert!(execute(&background(), &worker.store, "bad").is_err());
    let missing = execute(&background(), &worker.store, &new_id()).unwrap_err();
    assert!(missing.is(Kind::NotFound));
}

#[test]
fn descendants_end_with_their_command() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["sh", "-c", "sleep 300 >/dev/null 2>&1 & echo $!"]);
    starting(&worker, &request);
    execute(&background(), &worker.store, &request.id).unwrap();
    let out = text(&fs::read(worker.store.path(&request.id, "stdout")).unwrap());
    let pid = out.trim().to_owned();
    wait_for("the descendant to end", || {
        !Command::new("kill")
            .args(["-0", &pid])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    });
}

#[test]
fn unwritable_receipts_never_start_work() {
    if root_user() {
        return;
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    drop(worker.store.record_lock(&request.id).unwrap());
    let job = worker.store.path(&request.id, "");
    let mode = |mode| fs::set_permissions(&job, fs::Permissions::from_mode(mode)).unwrap();
    mode(0o500);
    assert!(worker.start(&background(), &request.id).is_err());
    assert!(worker.prepare(&request).is_err());
    mode(0o700);
    record.state = "starting".into();
    worker.store.put(&record).unwrap();
    let guard = worker.store.workspace_lock(&request.source).unwrap();
    assert!(
        execute(&background(), &worker.store, &request.id)
            .unwrap_err()
            .is(Kind::LockBusy)
    );
    drop(guard);
    record.state = "prepared".into();
    worker.store.put(&record).unwrap();
    let guard = worker.store.workspace_lock(&request.source).unwrap();
    assert!(sync_guard(&worker.store, &request.id).is_err());
    // A held workspace also refuses a new reservation.
    let error = worker.prepare(&source.request(&["true"])).unwrap_err();
    assert_eq!(error.message(), "workspace executing");
    drop(guard);
}

#[test]
fn damaged_state_stays_visible() {
    let source = Source::new();
    let request = source.request(&["true"]);
    let dir = scratch();
    let blocked = dir.path().join("blocked");
    fs::write(&blocked, "").unwrap();
    let broken = Worker::new(Store::new(&blocked), dir.path().into(), BINARY.into(), 1);
    assert!(broken.prepare(&request).is_err());
    assert!(broken.health(&background(), "", &[]).is_err());
    let uncached = Worker::new(
        Store::new(dir.path().join("state")),
        blocked,
        BINARY.into(),
        1,
    );
    assert!(uncached.prepare(&request).is_err());
    let store = Store::new(dir.path().join("corrupt"));
    fs::create_dir_all(store.path(&request.id, "")).unwrap();
    fs::write(store.path(&request.id, "record.json"), "corrupt").unwrap();
    let corrupt = Worker::new(store, dir.path().into(), BINARY.into(), 1);
    let error = corrupt.prepare(&request).unwrap_err();
    assert!(error.message().starts_with("decode "), "{error}");
    assert!(corrupt.prepare(&source.request(&["true"])).is_err());
    // A damaged active receipt fails health rather than releasing its slot.
    let worker = test_worker(1);
    let next = source.request(&["true"]);
    worker.prepare(&next).unwrap();
    fs::write(worker.store.path(&next.id, "record.json"), "corrupt").unwrap();
    let mut active = worker.reservations();
    assert!(worker.active_records(&mut active).is_err());
}

#[test]
fn lock_failures_are_reported() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    let lock = worker.store.path(&request.id, "job.lock");
    let _ = fs::remove_file(&lock);
    fs::create_dir(&lock).unwrap();
    assert!(worker.prepare(&request).is_err());
    assert!(worker.start(&background(), &request.id).is_err());
    assert!(worker.cancel(&background(), &request.id).is_err());
    assert!(execute(&background(), &worker.store, &request.id).is_err());
}

#[test]
fn a_serving_worker_reports_cpu_use_on_scheduling_probes() {
    let worker = test_worker(1);
    let served = worker.worker.clone();
    let endpoint = Endpoint::serving(move |context, socket| {
        relay_jobs::job::worker::serve(context, socket, &served)
    });
    let rpc = patient_rpc(&endpoint.socket);
    let context = background().timeout(PATIENCE);
    wait_for("host CPU sample", || {
        let health: Health = rpc.get(&context, "/health?source=%2Fcheckout").unwrap();
        health.cpu_percent.is_some_and(|percent| percent <= 100)
    });
    let health: Health = rpc.get(&context, "/health").unwrap();
    assert_eq!(health.cpu_percent, None);
    endpoint.stop().unwrap();
}

#[test]
fn the_api_serves_jobs_and_logs() {
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket);
    let context = background();
    let source = Source::new();
    let request = source.request(&["true"]);
    let record: Record = rpc
        .call(&context, hyper::Method::POST, "/jobs", Some(&request))
        .unwrap();
    assert_eq!(record.state, "prepared");
    let data = b"\0\xff\n".repeat(400_000);
    fs::write(worker.store.path(&request.id, "stdout"), &data).unwrap();
    let mut out = Vec::new();
    loop {
        let (count, result) = rpc.log(&context, &request.id, "stdout", out.len() as u64, &mut out);
        result.unwrap();
        if count == 0 {
            break;
        }
    }
    assert_eq!(out, data);
    let size = rpc.log_size(&context, &request.id, "stdout").unwrap();
    assert_eq!(size, data.len() as u64);
    assert_eq!(rpc.log_size(&context, &request.id, "stderr").unwrap(), 0);
    let (_, invalid) = rpc.log(&context, &request.id, "invalid", 0, &mut out);
    assert_eq!(invalid.unwrap_err().message(), "read invalid: HTTP 400");
    let (_, truncated) = rpc.log(&context, &request.id, "stdout", 1 << 40, &mut out);
    assert!(truncated.unwrap_err().message().ends_with("HTTP 409"));
    let target = format!(
        "/health?source={}&requires=missing-tool-relay-jobs&requires=sh",
        request.source
    );
    let health: Health = rpc.get(&context, &target).unwrap();
    assert_eq!(health.missing, ["missing-tool-relay-jobs"]);
    assert!(health.warm && health.busy == 1 && health.slots == 1);
    let _: Record = rpc.get(&context, &format!("/jobs/{}", request.id)).unwrap();
    rpc.post(&context, &format!("/jobs/{}/cancel", request.id))
        .unwrap();
    for (target, status) in [
        (format!("/jobs/{}", new_id()), 404),
        ("/jobs/bad".into(), 500),
        ("/jobs/".into(), 404),
        ("/nowhere".into(), 404),
        ("/jobs".into(), 405),
        (format!("/jobs/{}/start", request.id), 405),
    ] {
        let error = rpc.get::<Record>(&context, &target).unwrap_err();
        assert_eq!(error.api_status(), Some(status), "{target}: {error}");
    }
    for (target, status) in [
        ("/jobs/bad/start", 400),
        ("/jobs/bad/cancel", 400),
        ("/jobs/bad/collected", 400),
        ("/health", 405),
        ("/jobs/bad", 405),
        ("/jobs/bad/log", 405),
    ] {
        let error = rpc.post(&context, target).unwrap_err();
        assert_eq!(error.api_status(), Some(status), "{target}: {error}");
    }
    for body in [
        serde_json::json!({"unknown": true}),
        serde_json::json!({"id": 3}),
        serde_json::json!({"id": "x".repeat(2 << 20)}),
    ] {
        let error = rpc
            .call::<_, Record>(&context, hyper::Method::POST, "/jobs", Some(&body))
            .unwrap_err();
        assert_eq!(error.api_status(), Some(400), "{error}");
    }
}

#[test]
fn unreadable_logs_never_look_empty() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket);
    let path = worker.store.path(&request.id, "stdout");
    let read = || {
        let (_, result) = rpc.log(&background(), &request.id, "stdout", 0, &mut Vec::new());
        result.unwrap_err().message().to_owned()
    };
    fs::create_dir(&path).unwrap();
    assert_eq!(read(), "read stdout: HTTP 500");
    fs::remove_dir(&path).unwrap();
    if !root_user() {
        fs::write(&path, "bytes").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o0)).unwrap();
        assert_eq!(read(), "read stdout: HTTP 500");
    }
    for query in [
        "stream=stdout&offset=bad",
        "stream=stdout&offset=-1",
        "stream=x",
    ] {
        let target = format!("/jobs/{}/log?{query}", request.id);
        let error = rpc.get::<Record>(&background(), &target).unwrap_err();
        assert_eq!(error.api_status(), Some(400));
    }
    assert!(rpc.log_size(&background(), &new_id(), "stdout").is_err());
    let error = rpc
        .log_size(&background(), "bad\nID", "stdout")
        .unwrap_err();
    assert!(error.message().contains("invalid control character"));
}

#[test]
fn a_disconnected_client_stops_its_query() {
    let worker = test_worker_with(1, |worker, dir| {
        let tools = dir.join("slow");
        fs::create_dir(&tools).unwrap();
        write_tool(
            &tools.join("systemctl"),
            &format!(
                "#!/bin/sh\necho $$ > '{}/pid'\nexec sleep 60\n",
                dir.display()
            ),
        );
        write_tool(&tools.join("launchctl"), "#!/bin/sh\nexec sleep 60\n");
        worker.search = prepend(&tools, &worker.search);
    });
    if cfg!(target_os = "macos") {
        return;
    }
    let source = Source::new();
    let mut record = worker.prepare(&source.request(&["true"])).unwrap();
    record.state = "running".into();
    worker.store.put(&record).unwrap();
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket).unlimited();
    let pid_file = worker.dir.path().join("pid");
    let context = background();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            wait_for("the query", || {
                fs::read(&pid_file).is_ok_and(|pid| pid.ends_with(b"\n"))
            });
            context.cancel();
        });
        let error = rpc
            .get::<Record>(&context, &format!("/jobs/{}", record.id()))
            .unwrap_err();
        assert!(error.is(Kind::Canceled));
    });
    let pid = text(&fs::read(&pid_file).unwrap()).trim().to_owned();
    wait_for("the abandoned query to stop", || {
        !std::path::Path::new(&format!("/proc/{pid}")).exists()
    });
    // Let cleanup use the real manager.
    record.state = "canceled".into();
    worker.store.put(&record).unwrap();
}

fn transport(worker: &Worker) -> Transport {
    patient_transport(Default::default(), None, worker.search.clone())
}

#[test]
fn synchronization_transfers_every_change() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut request = source.request(&["true"]);
    request.spec.exclude = vec!["cache/".into()];
    let input = source.path().join("input");
    write_tool(&input, "AAAA");
    fs::write(source.path().join("deleted"), "delete").unwrap();
    let record = worker.prepare(&request).unwrap();
    let transport = transport(&worker);
    block_on(transport.sync(&background(), &record)).unwrap();
    let workspace = std::path::Path::new(&record.workspace);
    let copied = workspace.join("input");
    let modified = fs::metadata(&copied).unwrap().modified().unwrap();
    fs::create_dir_all(workspace.join("cache")).unwrap();
    fs::write(workspace.join("cache/dep"), "preserve").unwrap();
    // The same size and time must still transfer a change.
    fs::write(&input, "BBBB").unwrap();
    fs::File::options()
        .write(true)
        .open(&input)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    fs::remove_file(source.path().join("deleted")).unwrap();
    fs::write(source.path().join("added"), "new").unwrap();
    fs::set_permissions(&input, fs::Permissions::from_mode(0o644)).unwrap();
    block_on(transport.sync(&background(), &record)).unwrap();
    assert_eq!(fs::read(&copied).unwrap(), b"BBBB");
    assert_eq!(fs::metadata(&copied).unwrap().mode() & 0o777, 0o644);
    assert!(workspace.join("added").exists());
    assert!(!workspace.join("deleted").exists());
    assert!(workspace.join("cache/dep").exists());
    fs::remove_dir_all(source.path()).unwrap();
    assert!(block_on(transport.sync(&background(), &record)).is_err());
}

#[test]
fn a_local_transfer_keeps_the_workspace_locked_if_its_parent_dies() {
    // The stand-in outlives nothing it was not given: it inherits the guard.
    let worker = test_worker_with(1, |worker, dir| {
        let tools = dir.join("slow");
        fs::create_dir(&tools).unwrap();
        write_tool(
            &tools.join("rsync"),
            &format!(
                "#!/bin/sh\n: > '{0}/up'\nwhile [ ! -e '{0}/go' ]; do sleep 0.02; done\n",
                dir.display()
            ),
        );
        worker.search = prepend(&tools, &worker.search);
    });
    let source = Source::new();
    let record = worker.prepare(&source.request(&["true"])).unwrap();
    let transport = transport(&worker);
    std::thread::scope(|scope| {
        let sync = scope.spawn(|| block_on(transport.sync(&background(), &record)));
        wait_for("the transfer", || worker.dir.path().join("up").exists());
        let busy = worker.store.workspace_lock(&record.request.source);
        assert!(busy.unwrap_err().is(Kind::LockBusy));
        fs::write(worker.dir.path().join("go"), "").unwrap();
        sync.join().unwrap().unwrap();
    });
    worker.store.workspace_lock(&record.request.source).unwrap();
}

fn receiver_args(values: &[&str]) -> Vec<OsString> {
    process::arguments(values.iter().copied())
}

fn quiet() -> Streams {
    Streams {
        input: Stdio::null(),
        output: Stdio::null(),
        errors: Stdio::null(),
    }
}

#[test]
fn receivers_require_an_active_reservation() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    let receive = |id: &str, args: &[&str]| {
        sync_receive(
            &background(),
            &worker.store,
            id,
            &receiver_args(args),
            quiet(),
        )
        .unwrap_err()
        .message()
        .to_owned()
    };
    for args in [
        &[][..],
        &["--sender", ".", "x"],
        &["--server", "--sender", "x"],
        &["--server"],
    ] {
        assert_eq!(
            receive(&request.id, args),
            "reserved sync requires an rsync receiver"
        );
    }
    record.lease_until = ago(60);
    worker.store.put(&record).unwrap();
    assert_eq!(
        receive(&request.id, &["--server", "-r", "."]),
        "source-sync reservation is not active"
    );
    assert!(receive(&new_id(), &["--server", "-r", "."]).starts_with("open "));
}

#[test]
fn receivers_run_the_rsync_the_worker_verified() {
    for recorded in ["", "rsync", "absolute", "failing", "missing"] {
        let tools = scratch();
        let marker = tools.path().join("args");
        let path = tools.path().join("rsync");
        let exit = if recorded == "failing" { "exit 12" } else { "" };
        write_tool(
            &path,
            &format!(
                "#!/bin/sh\nprintf '%s ' \"$@\" > '{}'\n{exit}\n",
                marker.display()
            ),
        );
        let worker = test_worker_with(1, |worker, _| {
            worker.rsync = match recorded {
                "absolute" | "failing" => path.to_str().unwrap().into(),
                "missing" => "/missing/rsync".into(),
                other => other.into(),
            };
        });
        let source = Source::new();
        let request = source.request(&["true"]);
        worker.prepare(&request).unwrap();
        let result = sync_receive(
            &background(),
            &worker.store,
            &request.id,
            &receiver_args(&["--server", "-r", "."]),
            quiet(),
        );
        match recorded {
            "absolute" => {
                result.unwrap();
                assert_eq!(fs::read(&marker).unwrap(), b"--server -r . ");
            }
            "failing" => assert_eq!(
                result.unwrap_err().message(),
                "rsync receiver: exit status 12"
            ),
            "missing" => assert!(
                result
                    .unwrap_err()
                    .message()
                    .starts_with("rsync receiver: fork/exec /missing/rsync")
            ),
            _ => assert_eq!(
                result.unwrap_err().message(),
                "source-sync reservation has no verified rsync"
            ),
        }
    }
}

#[test]
fn a_transfer_outlives_its_expired_reservation() {
    let marks = scratch();
    let started = marks.path().join("started");
    let worker = test_worker_with(1, |worker, dir| {
        let receiver = dir.join("receiver");
        write_tool(
            &receiver,
            &format!(
                "#!/bin/sh\n: > '{}'\nexec '{}' \"$@\"\n",
                started.display(),
                worker.rsync
            ),
        );
        worker.rsync = receiver.to_str().unwrap().to_owned();
    });
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    let context = background();
    let (input, writer) = std::io::pipe().unwrap();
    std::thread::scope(|scope| {
        // A real receiver waits for its peer's input while holding the lock.
        let receiver = scope.spawn(|| {
            let streams = Streams {
                input: input.into(),
                ..quiet()
            };
            let args = receiver_args(&["--server", "-r", ".", &record.workspace.clone()]);
            sync_receive(&context, &worker.store, &request.id, &args, streams)
        });
        wait_for("the receiver", || started.exists());
        record.lease_until = ago(60);
        worker.store.put(&record).unwrap();
        let status = worker.status(&background(), &request.id).unwrap();
        assert_eq!(status.state, "canceled");
        let next = source.request(&["true"]);
        assert!(worker.prepare(&next).is_err());
        context.cancel();
        drop(writer);
        let error = receiver.join().unwrap().unwrap_err();
        assert!(error.message().starts_with("rsync receiver: "), "{error}");
        // The lock lasts until every rsync process that shared it has exited.
        wait_for("the workspace", || worker.prepare(&next).is_ok());
    });
}

#[test]
fn reservations_renew_while_synchronizing() {
    for mode in ["renew", "reconnect", "unavailable", "canceled", "lost"] {
        let worker = test_worker(1);
        let source = Source::new();
        let request = source.request(&["true"]);
        let record = worker.prepare(&request).unwrap();
        let handler = relay_jobs::job::worker::handler(&worker);
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let endpoint_calls = calls.clone();
        let endpoint = Endpoint::new(std::sync::Arc::new(move |request| {
            use relay_jobs::job::server::Response;
            let call = endpoint_calls.fetch_add(1, Ordering::SeqCst);
            match mode {
                "reconnect" if call == 1 => Response {
                    hang_up: true,
                    ..Response::json(&())
                },
                "unavailable" => Response::failure(503, "worker unavailable"),
                "canceled" => Response::json(&Record {
                    state: "canceled".into(),
                    ..Record::default()
                }),
                // The reservation is lost only once the transfer runs.
                "lost" if call > 0 => Response::failure(503, "worker unavailable"),
                _ => handler(request),
            }
        }));
        let mut config = worker_config("w", &endpoint.socket_text(), &[]);
        config.labels.clear();
        let search = if matches!(mode, "lost" | "reconnect") {
            let tools = worker.dir.path().join("slow");
            fs::create_dir(&tools).unwrap();
            let script = if mode == "lost" {
                "#!/bin/sh\nexec sleep 60\n".into()
            } else {
                format!("#!/bin/sh\nsleep 1\nexec '{}' \"$@\"\n", worker.rsync)
            };
            write_tool(&tools.join("rsync"), &script);
            prepend(&tools, &worker.search)
        } else {
            worker.search.clone()
        };
        let transport = patient_transport(config, Some(PATIENCE), search);
        let started = Instant::now();
        let result = block_on(sync_workspace(
            &background(),
            &transport,
            &record,
            Duration::from_millis(1),
        ));
        assert!(started.elapsed() < Duration::from_secs(30));
        if matches!(mode, "renew" | "reconnect") {
            result.unwrap();
            let renewed = worker.store.get(&request.id).unwrap();
            assert!(renewed.lease_until > record.lease_until);
            if mode == "reconnect" {
                assert!(calls.load(Ordering::SeqCst) > 2);
            }
        } else {
            let error = result.unwrap_err();
            assert!(error.message().contains("reservation"), "{error}");
        }
    }
}

#[test]
fn native_lifecycle_survives_a_new_agent() {
    if !native_manager() {
        return;
    }
    let worker = test_worker(2);
    let source = Source::new();
    let request = source.request(&["sh", "-c", "printf started; sleep .2; printf done; exit 37"]);
    start(&worker, &request);
    worker.start(&background(), &request.id).unwrap();
    // A new agent reads the running unit and the final receipt from disk.
    let mut replacement = Worker::new(worker.store.clone(), worker.cache.clone(), BINARY.into(), 2);
    replacement.search.clone_from(&worker.search);
    let finished = wait(
        || replacement.status(&background(), &request.id),
        &["failed"],
    );
    assert_eq!(finished.exit_code, 37);
    let out = fs::read(worker.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(out, b"starteddone");

    let slow_source = Source::new();
    let slow = slow_source.request(&["sh", "-c", "sleep 300 & echo $!; wait"]);
    start(&worker, &slow);
    wait(|| worker.store.get(&slow.id), &["running"]);
    let out = worker.store.path(&slow.id, "stdout");
    wait_for("the child", || {
        fs::read(&out).is_ok_and(|out| out.ends_with(b"\n"))
    });
    let pid = text(&fs::read(&out).unwrap()).trim().to_owned();
    let canceled = worker.cancel(&background(), &slow.id).unwrap();
    assert_eq!(canceled.state, "canceled");
    // Cancellation returns only after the supervisor released the workspace.
    worker.store.workspace_lock(&slow.source).unwrap();
    wait_for("the child to end", || {
        !Command::new("kill")
            .args(["-0", &pid])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    });

    // An execution whose unit vanished is lost and never replayed.
    let lost_source = Source::new();
    let mut lost = worker.prepare(&lost_source.request(&["true"])).unwrap();
    lost.state = "running".into();
    worker.store.put(&lost).unwrap();
    let record = worker.status(&background(), lost.id()).unwrap();
    assert_eq!((record.state.as_str(), record.exit_code), ("lost", 125));
    // Requests within a second reuse the last answer.
    let canceling_source = Source::new();
    let mut canceling = worker
        .prepare(&canceling_source.request(&["true"]))
        .unwrap();
    canceling.state = "canceling".into();
    worker.store.put(&canceling).unwrap();
    let record = worker.status(&background(), canceling.id()).unwrap();
    assert_eq!((record.state.as_str(), record.exit_code), ("canceled", 130));
}

#[test]
fn a_refused_start_is_uncertain_and_not_retried() {
    if !native_manager() {
        return;
    }
    let worker = test_worker_with(1, |worker, _| worker.binary = "/does/not/exist".into());
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    let error = worker.start(&background(), &request.id).unwrap_err();
    assert!(
        error
            .message()
            .starts_with("execution submission uncertain: "),
        "{error}"
    );
    let record = worker.store.get(&request.id).unwrap();
    assert_eq!(record.state, "starting");
    assert_eq!(record.error, error.message());
    assert_eq!(
        worker.start(&background(), &request.id).unwrap().state,
        "starting"
    );
    // The lost receipt keeps the reason.
    let lost = worker.status(&background(), &request.id).unwrap();
    assert_eq!(lost.state, "lost");
    assert!(lost.error.ends_with(error.message()), "{}", lost.error);
}

#[test]
fn an_interrupted_status_query_changes_nothing() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = worker.prepare(&source.request(&["true"])).unwrap();
    record.state = "running".into();
    worker.store.put(&record).unwrap();
    let ended = background();
    ended.cancel();
    let error = worker.status(&ended, record.id()).unwrap_err();
    assert!(error.is(Kind::Canceled));
    assert_eq!(worker.store.get(record.id()).unwrap().state, "running");
    record.state = "canceled".into();
    worker.store.put(&record).unwrap();
}

/// Puts a script named after a native tool first on a search path. It runs the
/// real tool as `$REAL`.
#[cfg(target_os = "linux")]
fn native_shim(dir: &std::path::Path, search: &std::ffi::OsStr, name: &str, script: &str) {
    let real = paths::look_path(name.as_ref(), search).unwrap();
    write_tool(
        &dir.join(name),
        &format!("#!/bin/sh\nREAL='{}'\n{script}", real.display()),
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_start_outlives_the_request_that_asked_for_it() {
    if !native_manager() {
        return;
    }
    let dir = scratch();
    let launch = dir.path().join("launch");
    let worker = test_worker_with(1, |worker, _| {
        native_shim(
            dir.path(),
            &worker.search,
            "systemd-run",
            &format!(
                "while [ ! -e '{}' ]; do sleep 0.02; done\nexec \"$REAL\" \"$@\"\n",
                launch.display()
            ),
        );
        worker.search = prepend(dir.path(), &worker.search);
    });
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    let caller = background();
    std::thread::scope(|scope| {
        let started = scope.spawn(|| worker.start(&caller, &request.id));
        wait_for("the submission", || {
            worker.store.get(&request.id).unwrap().state == "starting"
        });
        caller.cancel();
        fs::write(&launch, "").unwrap();
        started.join().unwrap().unwrap();
    });
    let record = wait(
        || worker.status(&background(), &request.id),
        &["succeeded", "lost"],
    );
    assert_eq!(record.state, "succeeded", "{}", record.error);
}

#[cfg(target_os = "linux")]
#[test]
fn status_during_a_start_does_not_lose_the_job() {
    if !native_manager() {
        return;
    }
    let dir = scratch();
    let file = |name: &str| dir.path().join(name);
    let path = |name: &str| file(name).to_str().unwrap().to_owned();
    let worker = test_worker_with(1, |worker, _| {
        native_shim(
            dir.path(),
            &worker.search,
            "systemd-run",
            &format!(
                ": > '{}'\nwhile [ ! -e '{}' ]; do sleep 0.02; done\nexec \"$REAL\" \"$@\"\n",
                path("entered"),
                path("launch")
            ),
        );
        native_shim(
            dir.path(),
            &worker.search,
            "systemctl",
            &format!(
                "if [ \"$2\" = show ] && [ -e '{probes}' ] && [ ! -e '{query}' ]; then\n: > '{second}'\nwhile [ ! -e '{query}' ]; do sleep 0.02; done\nfi\n\"$REAL\" \"$@\"\nstatus=$?\nif [ \"$2\" = show ]; then printf x >> '{probes}'; fi\nexit $status\n",
                probes = path("probes"),
                query = path("query"),
                second = path("second")
            ),
        );
        worker.search = prepend(dir.path(), &worker.search);
        worker.probe_timeout = PATIENCE;
    });
    let source = Source::new();
    // The workload outlives the answer, so a terminal receipt cannot stand in
    // for the query under the lock.
    let request = source.request(&[
        "sh",
        "-c",
        &format!(
            "while [ ! -e '{}' ]; do sleep 0.02; done; printf ran",
            path("work")
        ),
    ]);
    worker.prepare(&request).unwrap();
    let touch = |name: &str| fs::write(file(name), "").unwrap();
    std::thread::scope(|scope| {
        let started = scope.spawn(|| worker.start(&background(), &request.id));
        wait_for("the launcher", || file("entered").exists());
        let answered = scope.spawn(|| worker.status(&background(), &request.id));
        // The launcher is held until the first query has seen no unit, so the
        // status waits for the job lock with a stale answer.
        wait_for("the first query", || file("probes").exists());
        touch("launch");
        started.join().unwrap().unwrap();
        // Start has released the job lock, so the second query runs while the
        // status holds it.
        wait_for("the second query", || file("second").exists());
        let held = Lock::try_acquire(&worker.store.path(&request.id, "job.lock"));
        assert!(held.unwrap_err().is(Kind::LockBusy));
        touch("query");
        let record = answered.join().unwrap().unwrap();
        assert!(!record.terminal(), "{record:?}");
    });
    assert!(fs::read(file("probes")).unwrap().len() >= 2);
    touch("work");
    let record = wait(
        || worker.status(&background(), &request.id),
        &["succeeded", "lost"],
    );
    assert_eq!(record.state, "succeeded");
    let out = fs::read(worker.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(out, b"ran");
}

#[cfg(target_os = "linux")]
#[test]
fn a_slow_native_query_does_not_hold_the_job() {
    if !native_manager() {
        return;
    }
    let dir = scratch();
    let (count, slow) = (dir.path().join("count"), dir.path().join("slow"));
    let worker = test_worker_with(1, |worker, _| {
        native_shim(
            dir.path(),
            &worker.search,
            "systemctl",
            &format!(
                "if [ \"$2\" = show ] && [ -e '{count}' ]; then : > '{slow}'; exec sleep 60; fi\n\"$REAL\" \"$@\"\nstatus=$?\nif [ \"$2\" = show ]; then : > '{count}'; fi\nexit $status\n",
                count = count.display(),
                slow = slow.display()
            ),
        );
        worker.search = prepend(dir.path(), &worker.search);
        worker.probe_timeout = Duration::from_secs(5);
    });
    let source = Source::new();
    let mut record = worker.prepare(&source.request(&["true"])).unwrap();
    record.state = "running".into();
    worker.store.put(&record).unwrap();
    let path = worker.store.path(record.id(), "record.json");
    let receipt = fs::read(&path).unwrap();
    let began = Instant::now();
    let error = worker.status(&background(), record.id()).unwrap_err();
    assert!(error.is(Kind::DeadlineExceeded), "{error}");
    assert!(error.message().starts_with("query execution unit: "));
    assert!(slow.exists(), "the second query was not reached");
    assert_eq!(fs::read(&path).unwrap(), receipt);
    assert!(began.elapsed() < Duration::from_secs(30));
    drop(worker.store.record_lock(record.id()).unwrap());
    fs::remove_file(&count).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_failed_stop_keeps_the_job_unless_it_settled() {
    let worker = test_worker_with(1, |worker, dir| {
        let tools = dir.join("broken");
        fs::create_dir(&tools).unwrap();
        write_tool(
            &tools.join("systemctl"),
            "#!/bin/sh\nif [ \"$2\" = show ]; then echo ActiveState=active; exit 0; fi\necho refused\nexit 4\n",
        );
        worker.search = prepend(&tools, &worker.search);
    });
    let source = Source::new();
    let mut record = worker.prepare(&source.request(&["true"])).unwrap();
    record.state = "running".into();
    worker.store.put(&record).unwrap();
    let error = worker.cancel(&background(), record.id()).unwrap_err();
    assert_eq!(error.message(), "stop job: exit status 4: refused\n");
    assert_eq!(worker.store.get(record.id()).unwrap().state, "canceling");
    let other_source = Source::new();
    let mut other = other_source.request(&["true"]);
    other.id = new_id();
    record.request = other;
    record.state = "succeeded".into();
    worker.store.put(&record).unwrap();
    assert_eq!(
        worker.cancel(&background(), record.id()).unwrap().state,
        "succeeded"
    );
}

#[test]
fn stored_receipts_are_readable_without_the_tool() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    let path = worker.store.path(&request.id, "record.json");
    let value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(value["state"], "prepared");
    assert_eq!(value["sync_rsync"], rsync());
    let record: Record = json::read_file(&path).unwrap();
    assert!(!record.lease_expired());
    assert!(block_on(async { true }));
}
