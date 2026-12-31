//! Scheduling, recovery, cancellation and log collection.

mod common;

use common::*;
use relay_jobs::{
    context::{Context, block_on},
    duration::Span,
    error::Kind,
    job::{
        config::{Config, Retention},
        coordinator::{self, DispatchStatus, Seen, eligible},
        logs::MAX_LOG_BATCH,
        model::{
            Health, PROTOCOL, Record, Request, Spec, Summary, WorkerReceipt, new_id, workspace_key,
        },
        server::{self, Handler, Response},
        worker,
    },
    timestamp::Timestamp,
};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const MISSING: &str = "/missing/relay-jobs.sock";

fn background() -> Context {
    Context::background()
}

fn mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// The job ID in a request's path.
fn job_id(path: &str) -> String {
    path.split('/').nth(2).unwrap_or_default().to_owned()
}

fn hang_up() -> Response {
    Response {
        hang_up: true,
        ..Response::empty(500)
    }
}

#[test]
fn warm_workers_come_first_and_restarts_adopt_running_jobs() {
    if !native_manager() {
        return;
    }
    let (a, b) = (test_worker(1), test_worker(1));
    let (a_api, b_api) = (Endpoint::worker(&a), Endpoint::worker(&b));
    let state = scratch();
    let state = state.path().join("state");
    let workers = || {
        vec![
            worker_config("a", &a_api.socket_text(), &["linux"]),
            worker_config("b", &b_api.socket_text(), &["linux"]),
        ]
    };
    let first = coordinator(&state, workers());
    let source = Source::new();
    let mut request = source.request(&["sh", "-c", "printf exact; sleep .2"]);
    request.spec.labels = vec!["linux".into()];
    fs::create_dir_all(
        b.cache
            .join("workspaces")
            .join(workspace_key(&request.source)),
    )
    .unwrap();
    block_on(first.submit(&first.context, &request)).unwrap();
    block_on(first.submit(&first.context, &request)).unwrap();
    let record = wait(|| first.store.get(&request.id), &["succeeded"]);
    assert_eq!(record.worker, "b");
    let out = fs::read(first.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(out, b"exact");

    let mut second = request.clone();
    second.id = new_id();
    second.spec.command = vec![
        "sh".into(),
        "-c".into(),
        "echo run >> count; printf once; until [ -e go ]; do sleep .05; done".into(),
    ];
    block_on(first.submit(&first.context, &second)).unwrap();
    let running = wait(|| first.store.get(&second.id), &["running"]);
    drop(first);
    let resumed = coordinator(&state, workers());
    resumed.start(&resumed.context).unwrap();
    fs::write(Path::new(&running.workspace).join("go"), "").unwrap();
    let record = wait(|| resumed.store.get(&second.id), &["succeeded"]);
    assert_eq!(record.worker, "b");
    let count = fs::read(Path::new(&record.workspace).join("count")).unwrap();
    assert_eq!(count, b"run\n");

    // Missing tools are a configuration problem, never a reason to run locally.
    let other = Source::new();
    let mut bad = other.request(&["true"]);
    bad.spec.requires = vec!["nonexistent-relay-jobs-tool".into()];
    bad.spec.unavailable = "local".into();
    block_on(resumed.submit(&resumed.context, &bad)).unwrap();
    let record = wait(|| resumed.store.get(&bad.id), &["failed"]);
    assert!(record.error.contains("missing tools"), "{record:?}");
}

#[test]
fn offline_jobs_fail_or_fall_back_as_asked() {
    if !native_manager() {
        return;
    }
    let dir = scratch();
    let offline = coordinator(
        &dir.path().join("state"),
        vec![worker_config("down", MISSING, &[])],
    );
    for (policy, want) in [("fail", "failed"), ("local", "succeeded")] {
        let source = Source::new();
        let mut request = source.request(&["printf", "fallback"]);
        request.spec.unavailable = policy.into();
        if policy == "local" {
            request.spec.platform = Some(std::env::consts::OS.into());
        }
        block_on(offline.submit(&offline.context, &request)).unwrap();
        let record = wait(|| offline.store.get(&request.id), &[want]);
        if policy == "local" {
            assert_eq!(record.worker, "local");
            assert!(record.timings.queue_ms.is_some());
            assert_eq!(record.timings.sync_ms, None);
            assert!(record.timings.execution_ms.is_some());
            assert_eq!(record.workspace, request.source);
            let out = fs::read(offline.store.path(&request.id, "stdout")).unwrap();
            assert_eq!(out, b"fallback");
        } else {
            assert_eq!(record.timings, Default::default());
            assert_eq!(
                record.error,
                "no reachable worker; local fallback is disabled"
            );
        }
    }
}

#[test]
fn local_fallback_queues_and_cancels() {
    if !native_manager() {
        return;
    }
    let dir = scratch();
    let local = coordinator(
        &dir.path().join("state"),
        vec![worker_config("offline", MISSING, &[])],
    );
    let (first_source, second_source) = (Source::new(), Source::new());
    let mut first = first_source.request(&["sleep", "60"]);
    first.spec.unavailable = "local".into();
    block_on(local.submit(&local.context, &first)).unwrap();
    wait(|| local.store.get(&first.id), &["running"]);
    let mut second = second_source.request(&["printf", "queued fallback"]);
    second.spec.unavailable = "local".into();
    block_on(local.submit(&local.context, &second)).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(local.store.get(&second.id).unwrap().state, "queued");
    let canceled = block_on(local.cancel(&background(), &first.id)).unwrap();
    assert_eq!(canceled.state, "canceled");
    assert_eq!(
        canceled.updated,
        local.store.get(&first.id).unwrap().updated
    );
    assert!(canceled.timings.queue_ms.is_some());
    assert_eq!(canceled.timings.execution_ms, None);
    let record = wait(|| local.store.get(&second.id), &["succeeded"]);
    assert_eq!(record.worker, "local");
    assert!(record.timings.queue_ms.unwrap() >= 100);
}

#[test]
fn a_lost_start_reply_is_never_replayed() {
    if !native_manager() {
        return;
    }
    let (first, fallback) = (test_worker(1), test_worker(1));
    let handler = worker::handler(&first);
    let starter = first.worker.clone();
    let lossy = Endpoint::new(Arc::new(move |request| {
        if request.path.ends_with("/start") {
            starter
                .start(&Context::background(), &job_id(&request.path))
                .unwrap();
            return hang_up();
        }
        handler(request)
    }));
    let second = Endpoint::worker(&fallback);
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![
            worker_config("first", &lossy.socket_text(), &[]),
            worker_config("second", &second.socket_text(), &[]),
        ],
    );
    let source = Source::new();
    let mut request = source.request(&["sh", "-c", "printf execution >> count; sleep .1"]);
    request.spec.unavailable = "local".into();
    block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
    let record = wait(|| coordinator.store.get(&request.id), &["succeeded"]);
    assert_eq!(record.worker, "first");
    assert!(record.timings.queue_ms.is_some() && record.timings.sync_ms.is_some());
    assert!(record.timings.execution_ms.unwrap() >= 100);
    assert_eq!(
        record.timings.execution_ms,
        first.store.get(&request.id).unwrap().timings.execution_ms
    );
    let count = fs::read(Path::new(&record.workspace).join("count")).unwrap();
    assert_eq!(count, b"execution");
    assert!(
        fallback
            .store
            .get(&request.id)
            .unwrap_err()
            .is(Kind::NotFound)
    );
    assert!(!source.path().join("count").exists());
}

#[test]
fn dispatch_pause_waits_for_sync_and_start_and_survives_restart() {
    if !native_manager() {
        return;
    }
    let worker = test_worker(2);
    let starter = worker::handler(&worker);
    let start = Arc::new(AtomicBool::new(false));
    let worker_api = Endpoint::new(Arc::new({
        let start = start.clone();
        let renewals = AtomicUsize::new(0);
        let sync = worker.dir.path().join("sync");
        move |request| {
            if request.path == "/jobs" && renewals.fetch_add(1, Ordering::Relaxed) == 1 {
                wait_for("release source sync", || sync.exists());
            }
            if request.path.ends_with("/start") {
                wait_for("release start", || start.load(Ordering::Acquire));
            }
            starter(request)
        }
    }));
    let dir = scratch();
    let state = dir.path().join("state");
    let config = || vec![worker_config("worker", &worker_api.socket_text(), &[])];
    let client = Cli::new();
    let serve = |first: &TestCoordinator| {
        let owner = first.coordinator.clone();
        Endpoint::serving(move |context, socket| coordinator::serve(context, socket, &owner))
    };
    let first = coordinator(&state, config());
    let endpoint = serve(&first);
    let source = Source::new();
    let running = source.request(&[
        "sh",
        "-c",
        "printf begun; until [ -e go ]; do sleep .05; done; printf done",
    ]);
    block_on(first.submit(&first.context, &running)).unwrap();
    let syncing = wait(|| first.store.get(&running.id), &["syncing"]);
    assert!(syncing.timings.queue_ms.is_some());
    assert_eq!(syncing.timings.sync_ms, None);

    let rpc = relay_jobs::job::rpc::Rpc::new(&endpoint.socket);
    let status = || {
        rpc.get::<DispatchStatus>(&background(), "/dispatch")
            .unwrap()
    };
    let socket = endpoint.socket_text();
    let mut pausing = client
        .command(&["--socket", &socket, "coordinator", "pause", "--wait"])
        .env("AGENT", "1")
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    wait_for("dispatch pause", || status().paused);
    assert!(!status().ready);
    assert_eq!(status().in_flight, 1);
    let queued = Source::new();
    let queued_request = queued.request(&["printf", "after resume"]);
    let accepted = block_on(first.submit(&first.context, &queued_request)).unwrap();
    assert_eq!(accepted.state, "queued");
    assert_eq!(accepted.timings, Default::default());

    fs::write(worker.dir.path().join("sync"), "").unwrap();
    let starting = wait(|| first.store.get(&running.id), &["starting"]);
    assert_eq!(starting.timings.queue_ms, syncing.timings.queue_ms);
    assert!(starting.timings.sync_ms.is_some());
    assert_eq!(starting.timings.execution_ms, None);
    assert!(pausing.try_wait().unwrap().is_none());
    assert!(!status().ready);
    start.store(true, Ordering::Release);
    wait_for("pause command completed", || {
        pausing.try_wait().unwrap().is_some()
    });
    let paused = pausing.wait_with_output().unwrap();
    assert!(paused.status.success(), "{paused:?}");
    assert_json(&paused.stdout, true, true, 0);
    let record = wait(|| first.store.get(&running.id), &["running"]);
    assert_eq!(record.timings, starting.timings);
    assert_eq!(first.store.get(&queued_request.id).unwrap().state, "queued");
    endpoint.stop().unwrap();
    drop(first);

    let second = coordinator(&state, config());
    let endpoint = serve(&second);
    let socket = endpoint.socket_text();
    let paused = client.agent(&["--socket", &socket, "coordinator", "status"]);
    assert!(paused.status.success(), "{paused:?}");
    assert_json(&paused.stdout, true, true, 0);
    fs::write(Path::new(&record.workspace).join("go"), "").unwrap();
    let done = wait(|| second.store.get(&running.id), &["succeeded"]);
    assert_eq!(done.timings.queue_ms, starting.timings.queue_ms);
    assert_eq!(done.timings.sync_ms, starting.timings.sync_ms);
    assert!(done.timings.execution_ms.is_some());
    assert_eq!(
        fs::read(second.store.path(&running.id, "stdout")).unwrap(),
        b"begundone"
    );
    assert_eq!(
        second.store.get(&queued_request.id).unwrap().state,
        "queued"
    );

    let paused_ms = Timestamp::utc()
        .since(accepted.created)
        .to_std()
        .as_millis();
    let resumed = client.agent(&["--socket", &socket, "coordinator", "resume"]);
    assert!(resumed.status.success(), "{resumed:?}");
    let resumed: serde_json::Value = serde_json::from_slice(&resumed.stdout).unwrap();
    assert_eq!(resumed["paused"], false);
    assert_eq!(resumed["ready"], false);
    let done = wait(|| second.store.get(&queued_request.id), &["succeeded"]);
    assert!(u128::from(done.timings.queue_ms.unwrap()) >= paused_ms);
    assert!(done.timings.sync_ms.is_some() && done.timings.execution_ms.is_some());
    assert_eq!(
        fs::read(second.store.path(&queued_request.id, "stdout")).unwrap(),
        b"after resume"
    );
}

fn assert_json(output: &[u8], paused: bool, ready: bool, in_flight: usize) {
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(output).unwrap(),
        serde_json::json!({"paused": paused, "ready": ready, "in_flight": in_flight})
    );
}

#[test]
fn cancellation_survives_a_lost_connection_and_a_restart() {
    if !native_manager() {
        return;
    }
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let dir = scratch();
    let state = dir.path().join("state");
    let config = || vec![worker_config("worker", &endpoint.socket_text(), &[])];
    let first = coordinator(&state, config());
    let source = Source::new();
    let running = source.request(&["sleep", "60"]);
    block_on(first.submit(&first.context, &running)).unwrap();
    wait(|| first.store.get(&running.id), &["running"]);
    let queued = source.request(&["sleep", "60"]);
    block_on(first.submit(&first.context, &queued)).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(first.store.get(&queued.id).unwrap().state, "queued");
    let canceled = block_on(first.cancel(&background(), &queued.id)).unwrap();
    assert_eq!(canceled.state, "canceled");
    // Break the connection after execution began. The request stays durable.
    let offline = endpoint.socket.with_extension("offline");
    fs::rename(&endpoint.socket, &offline).unwrap();
    for worker in &first.workers {
        worker.close();
    }
    let error = loop {
        // A kept connection may still carry the first attempt.
        match block_on(first.cancel(&background(), &running.id)) {
            Err(error) => break Some(error),
            Ok(record) if record.state == "canceled" => break None,
            Ok(_) => {}
        }
    };
    if let Some(error) = error {
        assert!(error.is(Kind::Dial), "{error}");
        wait_for("the recorded failure", || {
            let record = first.store.get(&running.id).unwrap();
            record.state == "canceling" && record.error.starts_with("cancellation unconfirmed: ")
        });
    }
    drop(first);
    fs::rename(&offline, &endpoint.socket).unwrap();
    let resumed = coordinator(&state, config());
    resumed.start(&resumed.context).unwrap();
    wait(|| resumed.store.get(&running.id), &["canceled"]);
    let missing = block_on(resumed.cancel(&background(), &new_id())).unwrap_err();
    assert!(missing.is(Kind::NotFound));
    block_on(resumed.cancel(&background(), &queued.id)).unwrap();
}

#[test]
fn interrupted_synchronization_fails_without_running() {
    // The worker's own disk takes no part: a slow one only delays the reply.
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let endpoint = Endpoint::new({
        let requests = requests.clone();
        Arc::new(move |request| {
            requests.lock().unwrap().push(request.path.clone());
            Response::json(&Record::default())
        })
    });
    // It answers only after the coordinator's request has timed out.
    let late = Endpoint::new({
        let requests = requests.clone();
        Arc::new(move |request| {
            requests.lock().unwrap().push(request.path.clone());
            request.context.sleep(PATIENCE);
            hang_up()
        })
    });
    let dir = scratch();
    for (name, asked, answered) in [
        ("worker", true, true),
        ("removed", false, true),
        ("offline", false, false),
        ("late", true, false),
    ] {
        requests.lock().unwrap().clear();
        let mut coordinator = coordinator(
            &dir.path().join(name),
            vec![
                worker_config("worker", &endpoint.socket_text(), &[]),
                worker_config("offline", MISSING, &[]),
                worker_config("late", &late.socket_text(), &[]),
            ],
        );
        let workers = &mut Arc::get_mut(&mut coordinator.coordinator).unwrap().workers;
        if name == "late" {
            workers[2].request_limit = Duration::from_secs(5);
        }
        let source = Source::new();
        let record = Record {
            request: source.request(&["true"]),
            state: "syncing".into(),
            worker: name.into(),
            exit_code: -1,
            ..Record::default()
        };
        coordinator.store.put(&record).unwrap();
        coordinator.start(&coordinator.context).unwrap();
        let failed = wait(|| coordinator.store.get(record.id()), &["failed"]);
        assert_eq!(failed.exit_code, 125);
        assert_eq!(failed.timings, Default::default());
        let said = "coordinator interrupted source sync; command was not submitted";
        if answered {
            assert_eq!(failed.error, said, "{name}");
        } else {
            let unconfirmed = format!("{said}; reservation expires automatically: ");
            assert!(failed.error.starts_with(&unconfirmed), "{name}: {failed:?}");
        }
        // Only the assigned worker is asked, only to cancel, and only once.
        let expected = vec![format!("/jobs/{}/cancel", record.id()); usize::from(asked)];
        assert_eq!(*requests.lock().unwrap(), expected, "{name}");
    }
}

#[test]
fn a_reservation_without_a_start_request_resumes_on_its_worker() {
    if !native_manager() {
        return;
    }
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let source = Source::new();
    let request = source.request(&["printf", "adopted"]);
    let mut record = worker.prepare(&request).unwrap();
    record.state = "starting".into();
    record.worker = "worker".into();
    record.submitted = true;
    coordinator.store.put(&record).unwrap();
    // The fallback worker resumes its own reservations the same way.
    let local_source = Source::new();
    let local_request = local_source.request(&["printf", "adopted"]);
    let mut local = coordinator.local.prepare(&local_request).unwrap();
    local.state = "starting".into();
    local.worker = "local".into();
    local.submitted = true;
    coordinator.store.put(&local).unwrap();
    coordinator.start(&coordinator.context).unwrap();
    for id in [&request.id, &local_request.id] {
        wait(|| coordinator.store.get(id), &["succeeded"]);
        let out = fs::read(coordinator.store.path(id, "stdout")).unwrap();
        assert_eq!(out, b"adopted");
    }
}

#[test]
fn dispatch_failures_stay_on_one_side_of_execution() {
    if !native_manager() {
        return;
    }
    for mode_name in [
        "reserve rejected",
        "sync rejected",
        "cleanup reply lost",
        "reserve connection lost",
        "reservation refused",
        "busy at reservation",
        "local launch rejected",
    ] {
        let first = test_worker(1);
        let second = test_worker(1);
        let handler = worker::handler(&first);
        let cache = first.cache.clone();
        fs::create_dir_all(&cache).unwrap();
        let refusals = AtomicUsize::new(0);
        let endpoint = Endpoint::new(Arc::new(move |request| {
            if request.path == "/jobs" {
                match mode_name {
                    "reserve rejected" => {
                        mode(&cache, 0o500);
                        let response = handler(request);
                        mode(&cache, 0o700);
                        return response;
                    }
                    "reserve connection lost" => return hang_up(),
                    "reservation refused" => {
                        return Response::json(&Record {
                            state: "canceled".into(),
                            ..Record::default()
                        });
                    }
                    "busy at reservation" if refusals.fetch_add(1, Ordering::SeqCst) == 0 => {
                        return Response::failure(409, "worker busy");
                    }
                    _ => {}
                }
            }
            if request.path.ends_with("/cancel") && mode_name == "cleanup reply lost" {
                return hang_up();
            }
            handler(request)
        }));
        let second_endpoint = Endpoint::worker(&second);
        let mut workers = vec![worker_config("first", &endpoint.socket_text(), &[])];
        if mode_name == "reserve connection lost" {
            workers.push(worker_config("second", &second_endpoint.socket_text(), &[]));
        }
        let source = Source::new();
        let mut request = source.request(&["printf", "selected"]);
        if mode_name == "local launch rejected" {
            workers[0].socket = MISSING.into();
            request.spec.unavailable = "local".into();
        }
        let denied = ["sync rejected", "cleanup reply lost"].contains(&mode_name);
        if denied {
            if root_user() {
                continue;
            }
            request.spec.unavailable = "local".into();
        }
        let dir = scratch();
        let binary = if mode_name == "local launch rejected" {
            "/nonexistent/relay-jobs"
        } else {
            BINARY
        };
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &workers_config(workers),
            binary,
            Retention::default(),
        );
        if denied {
            mode(source.path(), 0o000);
        }
        block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
        let want = match mode_name {
            "reserve connection lost" | "busy at reservation" => "succeeded",
            "local launch rejected" => "lost",
            _ => "failed",
        };
        let record = wait(|| coordinator.store.get(&request.id), &[want]);
        mode(source.path(), 0o700);
        if denied {
            assert!(record.timings.queue_ms.is_some() && record.timings.sync_ms.is_some());
            assert_eq!(record.timings.execution_ms, None);
        }
        match mode_name {
            "reserve connection lost" => assert_eq!(record.worker, "second"),
            "cleanup reply lost" => {
                assert!(record.error.contains("reservation cleanup"), "{record:?}");
            }
            "reservation refused" => {
                assert_eq!(record.error, "worker reservation is canceled");
            }
            "reserve rejected" => assert!(record.error.starts_with("reserve worker: ")),
            _ => {}
        }
        assert!(!(denied && record.worker == "local"), "{record:?}");
        drop(coordinator);
        let _ = first.cancel(&background(), &request.id);
    }
}

#[test]
fn ssh_configuration_failures_never_run_locally() {
    let dir = scratch();
    let mut worker = worker_config("bad", "/missing", &[]);
    worker.host = "builder".into();
    let tools = dir.path().join("tools");
    fs::create_dir(&tools).unwrap();
    write_tool(
        &tools.join("ssh"),
        "#!/bin/sh\necho 'Host key verification failed.' >&2\nexit 255\n",
    );
    // Only this coordinator's search path sees the stand-in.
    let paths = relay_jobs::job::model::Paths {
        state: dir.path().join("state"),
        ..Default::default()
    };
    let coordinator = Arc::new(coordinator::Coordinator::new(
        &paths,
        &workers_config(vec![worker]),
        BINARY.into(),
        Retention::default(),
        prepend(&tools, &relay_jobs::paths::search_path()),
    ));
    let source = Source::new();
    let mut request = source.request(&["true"]);
    request.spec.unavailable = "local".into();
    block_on(coordinator.submit(&background(), &request)).unwrap();
    let record = wait(|| coordinator.store.get(&request.id), &["failed"]);
    assert_eq!(
        record.error,
        "worker configuration: SSH configuration: Host key verification failed."
    );
    assert!(record.worker.is_empty());
    assert!(
        coordinator
            .local
            .store
            .get(&request.id)
            .unwrap_err()
            .is(Kind::NotFound)
    );
    coordinator.close();
}

#[test]
fn misconfigured_worker_does_not_fail_job_waiting_on_busy_worker() {
    let dir = scratch();
    let busy_api = Endpoint::new(slow(
        Duration::ZERO,
        Health {
            protocol: PROTOCOL,
            platform: "linux".into(),
            slots: 1,
            busy: 1,
            ..Health::default()
        },
    ));
    let mut bad = worker_config("bad", "/missing", &[]);
    bad.host = "builder".into();
    let tools = dir.path().join("tools");
    fs::create_dir(&tools).unwrap();
    write_tool(
        &tools.join("ssh"),
        "#!/bin/sh\necho 'Permission denied (publickey).' >&2\nexit 255\n",
    );
    let paths = relay_jobs::job::model::Paths {
        state: dir.path().join("state"),
        ..Default::default()
    };
    let coordinator = Arc::new(coordinator::Coordinator::new(
        &paths,
        &workers_config(vec![
            worker_config("busy", &busy_api.socket_text(), &[]),
            bad,
        ]),
        BINARY.into(),
        Retention::default(),
        prepend(&tools, &relay_jobs::paths::search_path()),
    ));
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    record.request.spec.platform = Some("linux".into());
    let (options, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(options.is_empty());
    assert!(busy);

    // When no matching worker is busy, the misconfiguration still fails the job.
    record.request.spec.platform = Some("macos".into());
    let error = block_on(coordinator.candidates(&background(), &record, &mut Seen::default()))
        .err()
        .expect("expected worker configuration error");
    assert_eq!(
        error.message(),
        "worker configuration: SSH configuration: Permission denied (publickey)."
    );
    coordinator.close();
}

#[test]
fn the_api_validates_and_reports() {
    let worker = test_worker(1);
    let worker_api = Endpoint::worker(&worker);
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &worker_api.socket_text(), &[])],
    );
    let context = background();
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let rpc = patient_rpc(&api.socket);
    let workers: Vec<WorkerReceipt> = rpc.get(&context, "/workers").unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(rpc.get::<Vec<Record>>(&context, "/jobs").unwrap(), []);
    let submit = |request: &Request| {
        rpc.call::<_, Record>(&context, hyper::Method::POST, "/jobs", Some(request))
    };
    let source = Source::new();
    let mut invalid = source.request(&["true"]);
    invalid.id = "bad".into();
    let error = submit(&invalid).unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(400), "invalid job ID")
    );
    let unknown = serde_json::json!({"unknown": true});
    let error = rpc
        .call::<_, Record>(&context, hyper::Method::POST, "/jobs", Some(&unknown))
        .unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(400), "json: unknown field \"unknown\"")
    );
    let mut missing = source.request(&["true"]);
    missing.source = "/nonexistent-rj-source".into();
    let error = submit(&missing).unwrap_err();
    assert_eq!(error.message(), "source must be an accessible directory");
    let mut unmatched = source.request(&["true"]);
    unmatched.spec.workers = vec!["unknown".into()];
    submit(&unmatched).unwrap();
    let failed = wait(
        || rpc.get(&context, &format!("/jobs/{}", unmatched.id)),
        &["failed"],
    );
    assert_eq!(failed.error, "no workers match this job");
    rpc.post(&context, &format!("/jobs/{}/cancel", unmatched.id))
        .unwrap();
    for (target, status) in [
        (format!("/jobs/{}", new_id()), 404),
        ("/nowhere".into(), 404),
        ("/jobs/".into(), 404),
    ] {
        let error = rpc.get::<Record>(&context, &target).unwrap_err();
        assert_eq!(error.api_status(), Some(status));
    }
    for (target, status) in [
        (format!("/jobs/{}/cancel", new_id()), 404),
        ("/workers".into(), 405),
        (format!("/jobs/{}", unmatched.id), 405),
        (format!("/jobs/{}/log", unmatched.id), 405),
    ] {
        let error = rpc.post(&context, &target).unwrap_err();
        assert_eq!(error.api_status(), Some(status), "{target}");
    }
    for target in ["/jobs".to_owned(), format!("/jobs/{}/cancel", unmatched.id)] {
        let method = hyper::Method::DELETE;
        let error = rpc
            .call::<(), Record>(&context, method, &target, None)
            .unwrap_err();
        assert_eq!(error.api_status(), Some(405));
    }
    let mut out = Vec::new();
    let (count, result) = rpc.log(&context, &unmatched.id, "stdout", 0, &mut out);
    result.unwrap();
    assert_eq!(count, 0);
    let mut conflict = unmatched.clone();
    conflict.spec.command = vec!["false".into()];
    let error = submit(&conflict).unwrap_err();
    assert_eq!(error.api_status(), Some(409));
    for value in ["0", "-1s", "invalid"] {
        let error = rpc
            .get::<Vec<WorkerReceipt>>(&context, &format!("/workers?timeout={value}"))
            .unwrap_err();
        assert_eq!(error.api_status(), Some(400));
    }
    for value in ["0", "-1", "many"] {
        let error = rpc
            .get::<Vec<Summary>>(&context, &format!("/jobs?limit={value}"))
            .unwrap_err();
        assert_eq!(error.api_status(), Some(400));
    }
    coordinator.close();
    let error = submit(&source.request(&["true"])).unwrap_err();
    assert_eq!(error.message(), "coordinator is stopping");
    let error = submit(&Request::default()).unwrap_err();
    assert_eq!(error.message(), "coordinator is stopping");
}

#[test]
fn listing_opens_only_the_receipts_it_returns() {
    const STORED: usize = 10_000;
    let dir = scratch();
    let coordinator = coordinator(&dir.path().join("state"), vec![]);
    let start = Timestamp::utc().plus(Span::from_hours(-24));
    let ids: Vec<String> = (0..STORED).map(|_| new_id()).collect();
    for (index, id) in ids.iter().enumerate() {
        let created = start.plus(Span::from_secs(index as i64));
        let mut record = Record {
            state: "succeeded".into(),
            created,
            updated: created,
            ..Record::default()
        };
        record.request.id.clone_from(id);
        // Written plainly: durable writes would dominate the test.
        fs::create_dir_all(coordinator.store.path(id, "")).unwrap();
        let text = serde_json::to_vec(&record).unwrap();
        fs::write(coordinator.store.path(id, "record.json"), text).unwrap();
    }
    coordinator.start(&coordinator.context).unwrap();
    // Any attempt to open an older receipt now fails the listing.
    for id in &ids[..STORED - 50] {
        fs::write(coordinator.store.path(id, "record.json"), "unread").unwrap();
    }
    let listed = |limit| -> Vec<String> {
        let jobs = coordinator.list(limit).unwrap();
        jobs.into_iter().map(|job| job.id).collect()
    };
    let newest: Vec<String> = ids.iter().rev().take(50).cloned().collect();
    assert_eq!(listed(Some(50)), newest);
    assert!(coordinator.list(None).is_err());

    // A job accepted later leads the list, also when it is submitted again.
    let source = Source::new();
    let request = source.request(&["true"]);
    for _ in 0..2 {
        block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
    }
    assert_eq!(listed(Some(2)), [request.id, newest[0].clone()]);
}

#[test]
fn coordinator_fixtures_own_their_supervisor_tools() {
    let dir = scratch();
    let first = coordinator(&dir.path().join("first"), vec![]);
    let second = coordinator(&dir.path().join("second"), vec![]);
    let tools =
        |fixture: &TestCoordinator| std::env::split_paths(&fixture.local.search).next().unwrap();
    let first_tools = tools(&first);
    let second_tools = tools(&second);
    assert_ne!(first_tools, second_tools);
    assert!(first_tools.is_dir());
    drop(first);
    assert!(!first_tools.exists());
    assert!(second_tools.is_dir());
}

#[test]
fn unreadable_state_stops_recovery_and_submission() {
    let dir = scratch();
    let source = Source::new();
    let request = source.request(&["true"]);
    let blocked = dir.path().join("blocked");
    fs::write(&blocked, "").unwrap();
    let unreadable = coordinator(&blocked, vec![]);
    assert!(block_on(unreadable.submit(&unreadable.context, &request)).is_err());
    assert!(unreadable.start(&unreadable.context).is_err());
    assert!(unreadable.list(None).is_err());
    let corrupt = coordinator(&dir.path().join("corrupt"), vec![]);
    fs::create_dir_all(corrupt.store.path(&request.id, "")).unwrap();
    fs::write(corrupt.store.path(&request.id, "record.json"), "corrupt").unwrap();
    assert!(block_on(corrupt.submit(&corrupt.context, &request)).is_err());
    if root_user() {
        return;
    }
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let coordinator = coordinator(
        &dir.path().join("readonly"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let mut record = Record {
        request: source.request(&["true"]),
        state: "queued".into(),
        ..Record::default()
    };
    coordinator.store.put(&record).unwrap();
    let job = coordinator.store.path(record.id(), "");
    mode(&job, 0o500);
    let mut assigned = record.clone();
    let error = block_on(coordinator.assign(&background(), &mut assigned, &mut Seen::default()))
        .unwrap_err();
    assert!(error.is(Kind::PermissionDenied), "{error}");
    record.request.spec.workers = vec!["none".into()];
    // The monitor repeats what it could not save.
    let monitor = std::thread::spawn({
        let (coordinator, record) = (coordinator.coordinator.clone(), record.clone());
        move || block_on(coordinator.run(background(), record))
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(!monitor.is_finished());
    mode(&job, 0o700);
    assert_eq!(monitor.join().unwrap().state, "failed");
    assert_eq!(coordinator.store.get(record.id()).unwrap().state, "failed");
    let ended = background();
    ended.cancel();
    let error =
        block_on(coordinator.assign(&ended, &mut record, &mut Seen::default())).unwrap_err();
    assert!(error.is(Kind::Canceled));
    // An ended monitor leaves the receipt as it was.
    block_on(coordinator.coordinator.clone().run(ended, record.clone()));
    assert_eq!(coordinator.store.get(record.id()).unwrap().state, "failed");
}

#[test]
fn labels_and_names_restrict_workers() {
    let worker = worker_config("worker", "/s", &["linux"]);
    let spec = |workers: &[&str], labels: &[&str]| Spec {
        workers: workers.iter().map(|s| (*s).to_owned()).collect(),
        labels: labels.iter().map(|s| (*s).to_owned()).collect(),
        ..Spec::default()
    };
    assert!(eligible(&worker, &spec(&[], &[])));
    assert!(eligible(&worker, &spec(&["worker"], &["linux"])));
    assert!(!eligible(&worker, &spec(&["other"], &[])));
    assert!(!eligible(&worker, &spec(&[], &["linux", "unmatched"])));
}

#[test]
fn only_workers_reporting_the_required_platform_are_eligible() {
    let endpoints: Vec<_> = [
        ("linux", "linux", 1),
        ("macos", "macos", 1),
        ("older", "", 0),
    ]
    .into_iter()
    .map(|(name, platform, busy)| {
        let health = Health {
            protocol: PROTOCOL,
            platform: platform.into(),
            slots: 1,
            busy,
            ..Health::default()
        };
        (name, Endpoint::new(slow(Duration::ZERO, health)))
    })
    .collect();
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        endpoints
            .iter()
            .map(|(name, api)| worker_config(name, &api.socket_text(), &[]))
            .collect(),
    );
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    let (options, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(busy);
    assert_eq!(options.len(), 1);
    assert_eq!(options[0].transport.config.name, "older");
    let other = if cfg!(target_os = "linux") {
        "macos"
    } else {
        "linux"
    };
    record.request.spec.platform = Some(other.into());
    let (options, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(options.is_empty() && busy);
    // The full worker on the other OS and the unverified older worker cannot
    // keep the job queued. Local execution must also match.
    record.request.spec.workers = endpoints
        .iter()
        .filter(|(name, _)| *name != other)
        .map(|(name, _)| (*name).into())
        .collect();
    record.request.spec.unavailable = "local".into();
    let error =
        block_on(coordinator.assign(&background(), &mut record, &mut Seen::default())).unwrap_err();
    assert_eq!(
        error.message(),
        format!(
            "no reachable worker reports platform {other}, and local fallback runs on {}",
            std::env::consts::OS
        )
    );
}

/// Collects output as a monitor does, which repeats a request that timed out.
fn collect(coordinator: &TestCoordinator, record: &Record) -> relay_jobs::error::Result<()> {
    loop {
        match block_on(coordinator.copy_logs(&background(), record)) {
            Err(error) if error.is(Kind::DeadlineExceeded) => {}
            collected => return collected,
        }
    }
}

#[test]
fn collection_is_bounded_and_fair() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    let data = b"\0\xff\xef\xbb\xbf\n".repeat(usize::try_from(MAX_LOG_BATCH).unwrap() / 6 + 100);
    fs::write(worker.store.path(&request.id, "stdout"), &data).unwrap();
    fs::write(
        worker.store.path(&request.id, "stderr"),
        "stderr gets a turn",
    )
    .unwrap();
    let endpoint = Endpoint::worker(&worker);
    let dir = scratch();
    let remote = coordinator(
        &dir.path().join("remote"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    record.worker = "worker".into();
    record.state = "running".into();
    remote.store.put(&record).unwrap();
    let pending = collect(&remote, &record).unwrap_err();
    assert!(pending.is(Kind::LogsPending));
    let copy = |name| fs::read(remote.store.path(&request.id, name)).unwrap();
    assert_eq!(copy("stderr"), b"stderr gets a turn");
    collect(&remote, &record).unwrap();
    assert!(copy("stdout") == data, "chunked collection changed bytes");
    // A pending collection keeps a canceled job's request open.
    fs::remove_file(remote.store.path(&request.id, "stdout")).unwrap();
    let canceling = block_on(remote.cancel(&background(), &request.id)).unwrap();
    assert_eq!(canceling.state, "canceling");
    wait(|| remote.store.get(&request.id), &["canceled"]);

    let local = coordinator(&dir.path().join("local"), vec![]);
    record.worker = "local".into();
    local.local.store.put(&record).unwrap();
    local.store.put(&record).unwrap();
    fs::write(local.local.store.path(&request.id, "stdout"), &data).unwrap();
    fs::write(local.local.store.path(&request.id, "stderr"), "local err").unwrap();
    let pending = block_on(local.copy_logs(&background(), &record)).unwrap_err();
    assert!(pending.is(Kind::LogsPending));
    block_on(local.copy_logs(&background(), &record)).unwrap();
    assert!(fs::read(local.store.path(&request.id, "stdout")).unwrap() == data);
    fs::remove_file(local.local.store.path(&request.id, "stdout")).unwrap();
    block_on(local.copy_logs(&background(), &record)).unwrap();

    let mut absent = record.clone();
    absent.request.id = new_id();
    absent.worker = "worker".into();
    assert!(block_on(remote.copy_logs(&background(), &absent)).is_err());
    absent.worker = "removed".into();
    let error = block_on(remote.status(&background(), &absent)).unwrap_err();
    assert_eq!(
        error.message(),
        "assigned worker \"removed\" is absent from configuration"
    );
    let error = block_on(remote.cancel_worker(&background(), &absent)).unwrap_err();
    assert_eq!(error.message(), "assigned worker is not configured");
    record.state = "canceled".into();
    local.store.put(&record).unwrap();
    local.local.store.put(&record).unwrap();
}

#[test]
fn unreadable_worker_output_is_an_error() {
    if root_user() {
        return;
    }
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        state: "running".into(),
        worker: "worker".into(),
        ..Record::default()
    };
    coordinator.store.put(&record).unwrap();
    assert!(block_on(coordinator.copy_logs(&background(), &record)).is_err());
    record.worker = "local".into();
    coordinator.local.store.put(&record).unwrap();
    let path = coordinator.local.store.path(record.id(), "stdout");
    fs::write(&path, "bytes").unwrap();
    mode(&path, 0);
    assert!(block_on(coordinator.copy_logs(&background(), &record)).is_err());
    let copy = coordinator.store.path(record.id(), "stdout");
    fs::remove_file(&copy).unwrap();
    fs::create_dir(&copy).unwrap();
    assert!(block_on(coordinator.copy_logs(&background(), &record)).is_err());
    record.state = "canceled".into();
    coordinator.local.store.put(&record).unwrap();
}

fn slow(delay: Duration, health: Health) -> Handler {
    Arc::new(move |request| {
        if request.context.sleep(delay) {
            Response::json(&health)
        } else {
            hang_up()
        }
    })
}

#[test]
fn listing_probes_concurrently_in_configuration_order() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let handler: Handler = {
        let (active, peak) = (active.clone(), peak.clone());
        Arc::new(move |request| {
            peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            request.context.sleep(PATIENCE);
            active.fetch_sub(1, Ordering::SeqCst);
            hang_up()
        })
    };
    let slow = Endpoint::new(handler);
    let healthy = test_worker(2);
    let fast = Endpoint::worker(&healthy);
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![
            worker_config("slow-a", &slow.socket_text(), &[]),
            worker_config("healthy", &fast.socket_text(), &[]),
            worker_config("slow-b", &slow.socket_text(), &[]),
        ],
    );
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let rpc = patient_rpc(&api.socket);
    let began = Instant::now();
    let out: Vec<WorkerReceipt> = rpc.get(&background(), "/workers?timeout=5s").unwrap();
    assert!(began.elapsed() < Duration::from_secs(10));
    let names: Vec<_> = out.iter().map(|worker| worker.name.as_str()).collect();
    assert_eq!(names, ["slow-a", "healthy", "slow-b"]);
    assert!(out[0].error.ends_with("context deadline exceeded"));
    assert!(out[1].error.is_empty() && out[1].health.slots == 2);
    assert!(!out[2].error.is_empty());
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[test]
fn scheduling_uses_the_configured_availability_budget() {
    for (timeout, available) in [("50ms", false), ("30s", true)] {
        let health = Health {
            protocol: PROTOCOL,
            slots: 2,
            ..Health::default()
        };
        let endpoint = Endpoint::new(slow(Duration::from_millis(500), health));
        let mut config =
            workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
        config.coordinator.worker_timeout = Some(timeout.into());
        let dir = scratch();
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &config,
            BINARY,
            Retention::default(),
        );
        let source = Source::new();
        let record = Record {
            request: source.request(&["true"]),
            ..Record::default()
        };
        let (candidates, busy) =
            block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
        assert!(!busy);
        assert_eq!(candidates.len() == 1, available);
    }
}

#[test]
fn waiting_jobs_share_the_answer_of_a_full_worker() {
    let probes = Arc::new(AtomicUsize::new(0));
    let busy = Arc::new(AtomicUsize::new(1));
    let endpoint = Endpoint::new({
        let (probes, busy) = (probes.clone(), busy.clone());
        Arc::new(move |_| {
            probes.fetch_add(1, Ordering::SeqCst);
            Response::json(&Health {
                protocol: PROTOCOL,
                slots: 1,
                busy: i64::try_from(busy.load(Ordering::SeqCst)).unwrap(),
                ..Health::default()
            })
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let source = Source::new();
    let record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    let mut seen = Seen::default();
    let mut ask = || block_on(coordinator.candidates(&background(), &record, &mut seen)).unwrap();
    // The first attempt also learns whether the tools are there.
    let (candidates, full) = ask();
    assert!(candidates.is_empty() && full);
    let asked = probes.load(Ordering::SeqCst);
    let began = Instant::now();
    for _ in 0..500 {
        let (candidates, full) = ask();
        assert!(candidates.is_empty() && full);
    }
    let intervals = began.elapsed().as_millis() as usize / 25 + 2;
    let shared = probes.load(Ordering::SeqCst) - asked;
    assert!(
        shared <= intervals,
        "{shared} probes in {intervals} intervals"
    );
    // A free slot is noticed within an interval, and then offered to every job.
    busy.store(0, Ordering::SeqCst);
    wait_for("the free slot", || !ask().0.is_empty());
    assert!(!ask().0.is_empty() && !ask().0.is_empty());
}

#[test]
fn a_waiting_job_outlasts_a_worker_restart() {
    const FULL: usize = 0;
    const GONE: usize = 1;
    const DROPS_RESERVATIONS: usize = 2;
    let mode = Arc::new(AtomicUsize::new(FULL));
    let endpoint = Endpoint::new({
        let mode = mode.clone();
        Arc::new(move |request| match mode.load(Ordering::SeqCst) {
            FULL => one_slot(true),
            DROPS_RESERVATIONS if request.path == "/health" => one_slot(false),
            _ => hang_up(),
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    let mut seen = Seen::default();
    for state in [FULL, GONE, GONE, FULL, DROPS_RESERVATIONS, GONE] {
        mode.store(state, Ordering::SeqCst);
        // Past the interval in which a full worker is not asked again.
        std::thread::sleep(Duration::from_millis(30));
        block_on(coordinator.assign(&background(), &mut record, &mut seen)).unwrap();
        assert_eq!(
            seen.awaits_worker(),
            matches!(state, GONE | DROPS_RESERVATIONS)
        );
        assert!(record.worker.is_empty());
    }
    // A job that may run locally does so, and one that never reached the worker
    // cannot tell a restart from a worker that is not there.
    let mut fallback = record.clone();
    fallback.request.spec.unavailable = "local".into();
    let (candidates, busy) =
        block_on(coordinator.candidates(&background(), &fallback, &mut seen)).unwrap();
    assert!(candidates.is_empty() && !busy);
    let error =
        block_on(coordinator.assign(&background(), &mut record, &mut Seen::default())).unwrap_err();
    assert_eq!(
        error.message(),
        "no reachable worker; local fallback is disabled"
    );
}

#[test]
fn a_new_job_cannot_take_the_slot_an_older_job_is_waiting_for() {
    let worker_full = Arc::new(AtomicBool::new(true));
    let first = Endpoint::new({
        let worker_full = worker_full.clone();
        Arc::new(move |_| one_slot(worker_full.load(Ordering::SeqCst)))
    });
    let second = Endpoint::new(Arc::new(|_| one_slot(false)));
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![
            worker_config("first", &first.socket_text(), &[]),
            worker_config("second", &second.socket_text(), &[]),
        ],
    );
    let old_source = Source::new();
    let mut older = Record {
        request: old_source.request(&["true"]),
        ..Record::default()
    };
    older.request.spec.workers = vec!["first".into()];
    let (options, busy) =
        block_on(coordinator.candidates(&background(), &older, &mut Seen::default())).unwrap();
    assert!(options.is_empty() && busy);

    worker_full.store(false, Ordering::SeqCst);
    let new_source = Source::new();
    let newer = Record {
        request: new_source.request(&["true"]),
        ..Record::default()
    };
    let (options, _) =
        block_on(coordinator.candidates(&background(), &newer, &mut Seen::default())).unwrap();
    let workers: Vec<_> = options
        .iter()
        .map(|candidate| candidate.transport.config.name.as_str())
        .collect();
    assert_eq!(workers, ["second"]);

    wait_for("the older job to see the free slot", || {
        !block_on(coordinator.candidates(&background(), &older, &mut Seen::default()))
            .unwrap()
            .0
            .is_empty()
    });
}

#[test]
fn priority_jobs_take_the_slot_that_ordinary_jobs_wait_for() {
    let full = Arc::new(AtomicBool::new(true));
    let reserved = Arc::new(Mutex::new(Vec::new()));
    let endpoint = Endpoint::new({
        let (full, reserved) = (full.clone(), reserved.clone());
        Arc::new(move |request| {
            if request.path == "/health" {
                return one_slot(full.load(Ordering::SeqCst));
            }
            let asked = request.decode::<Request>().unwrap();
            reserved.lock().unwrap().push(asked.id);
            Response::failure(400, "reserved")
        })
    });
    let dir = scratch();
    let landing = scratch();
    let ordinary = Source::new();
    let mut config = workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
    config.coordinator.priority_sources = vec![landing.path().display().to_string()];
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &config,
        BINARY,
        Retention::default(),
    );
    // A source below a priority directory has priority; one that only starts
    // with the same text has not.
    let below = landing.path().join("checkout");
    let beside = landing.path().with_extension("other");
    fs::create_dir(&below).unwrap();
    fs::create_dir(&beside).unwrap();
    let submit = |source: Option<&Path>| {
        let mut request = ordinary.request(&["true"]);
        if let Some(source) = source {
            request.source = source.display().to_string();
        }
        block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
        // Long enough to have asked the worker and joined its line.
        std::thread::sleep(Duration::from_millis(150));
        request.id
    };
    let first = submit(None);
    let urgent = submit(Some(landing.path()));
    let second = submit(Some(&beside));
    let later_urgent = submit(Some(&below));
    full.store(false, Ordering::SeqCst);
    for id in [&first, &urgent, &second, &later_urgent] {
        wait(|| coordinator.store.get(id), &["failed"]);
    }
    fs::remove_dir(&beside).unwrap();
    assert_eq!(
        *reserved.lock().unwrap(),
        [urgent, later_urgent, first, second]
    );
}

#[test]
fn a_priority_job_whose_workspace_is_busy_lets_others_use_the_free_slot() {
    let landing = Source::new();
    let mut requests: Vec<_> = (0..4).map(|_| landing.request(&["true"])).collect();
    let blocked = requests[0].source.clone();
    let full = Arc::new(AtomicBool::new(true));
    let endpoint = Endpoint::new({
        let (full, blocked) = (full.clone(), blocked.clone());
        Arc::new(move |request| {
            if request.path == "/health" {
                // A probe takes longer than a refused job waits to ask again.
                std::thread::sleep(Duration::from_millis(60));
                return one_slot(full.load(Ordering::SeqCst));
            }
            if request.decode::<Request>().unwrap().source == blocked {
                return Response::failure(409, "workspace busy");
            }
            Response::failure(400, "reserved")
        })
    });
    let dir = scratch();
    let mut config = workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
    config.coordinator.priority_sources = vec![blocked];
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &config,
        BINARY,
        Retention::default(),
    );
    let source = Source::new();
    let ordinary = source.request(&["true"]);
    requests.push(ordinary.clone());
    for request in &requests {
        block_on(coordinator.submit(&coordinator.context, request)).unwrap();
    }
    // Every job has asked the full worker once and joined its line.
    std::thread::sleep(Duration::from_millis(500));
    let freed = Instant::now();
    full.store(false, Ordering::SeqCst);
    let record = loop {
        let record = coordinator.store.get(&ordinary.id).unwrap();
        if record.terminal() {
            break record;
        }
        assert!(freed.elapsed() < Duration::from_secs(5), "never tried");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(record.error.contains("reserved"), "{record:?}");
    for request in &requests[..4] {
        assert_eq!(coordinator.store.get(&request.id).unwrap().state, "queued");
    }
}

#[test]
fn a_priority_job_keeps_its_turn_while_a_finished_job_releases_the_workspace() {
    let landing = Source::new();
    let urgent = landing.request(&["true"]);
    let full = Arc::new(AtomicBool::new(true));
    let refusals = Arc::new(AtomicUsize::new(3));
    let reserved = Arc::new(Mutex::new(Vec::new()));
    let endpoint = Endpoint::new({
        let (full, reserved, urgent) = (full.clone(), reserved.clone(), urgent.id.clone());
        Arc::new(move |request| {
            if request.path == "/health" {
                return one_slot(full.load(Ordering::SeqCst));
            }
            let asked = request.decode::<Request>().unwrap().id;
            if asked == urgent
                && refusals
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
            {
                return Response::failure(409, "workspace executing");
            }
            reserved.lock().unwrap().push(asked);
            Response::failure(400, "reserved")
        })
    });
    let dir = scratch();
    let mut config = workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
    config.coordinator.priority_sources = vec![urgent.source.clone()];
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &config,
        BINARY,
        Retention::default(),
    );
    let source = Source::new();
    let ordinary = source.request(&["true"]);
    for request in [&ordinary, &urgent] {
        block_on(coordinator.submit(&coordinator.context, request)).unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    full.store(false, Ordering::SeqCst);
    for id in [&urgent.id, &ordinary.id] {
        wait(|| coordinator.store.get(id), &["failed"]);
    }
    assert_eq!(*reserved.lock().unwrap(), [urgent.id, ordinary.id]);
}

#[test]
fn canceling_the_oldest_waiter_releases_its_worker_turn() {
    let probes = Arc::new(AtomicUsize::new(0));
    let full = Arc::new(AtomicBool::new(true));
    let endpoint = Endpoint::new({
        let (probes, full) = (probes.clone(), full.clone());
        Arc::new(move |_| {
            probes.fetch_add(1, Ordering::SeqCst);
            one_slot(full.load(Ordering::SeqCst))
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let old_source = Source::new();
    let old_request = old_source.request(&["true"]);
    block_on(coordinator.submit(&coordinator.context, &old_request)).unwrap();
    // By the second probe the monitor has already recorded that it is waiting.
    wait_for("the oldest waiter to poll again", || {
        probes.load(Ordering::SeqCst) >= 2
    });
    let new_source = Source::new();
    let newer = Record {
        request: new_source.request(&["true"]),
        ..Record::default()
    };
    let (options, busy) =
        block_on(coordinator.candidates(&background(), &newer, &mut Seen::default())).unwrap();
    assert!(options.is_empty() && busy);

    let canceled = block_on(coordinator.cancel(&background(), &old_request.id)).unwrap();
    assert_eq!(canceled.state, "canceled");
    full.store(false, Ordering::SeqCst);
    wait_for("the next waiter to see the free slot", || {
        !block_on(coordinator.candidates(&background(), &newer, &mut Seen::default()))
            .unwrap()
            .0
            .is_empty()
    });
}

/// A worker's health with one slot.
fn one_slot(busy: bool) -> Response {
    Response::json(&Health {
        protocol: PROTOCOL,
        slots: 1,
        busy: i64::from(busy),
        ..Health::default()
    })
}

/// A running job as a worker and its coordinator record it.
fn running(request: Request) -> Record {
    Record {
        request,
        state: "running".into(),
        worker: "worker".into(),
        submitted: true,
        exit_code: -1,
        ..Record::default()
    }
}

fn empty_log() -> Response {
    let mut response = Response::empty(200);
    response.headers.push(("X-Log-Size", "0".into()));
    response
}

#[test]
fn slow_disks_delay_only_their_own_submissions() {
    let endpoint = Endpoint::new(Arc::new(|_| one_slot(true)));
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let source = Source::new();
    // Reading these receipts waits for a writer.
    let stuck: Vec<Request> = (0..12).map(|_| source.request(&["true"])).collect();
    let pipe = |request: &Request| coordinator.store.path(&request.id, "record.json");
    for request in &stuck {
        fs::create_dir_all(coordinator.store.path(&request.id, "")).unwrap();
        let made = std::process::Command::new("mkfifo")
            .arg(pipe(request))
            .status();
        assert!(made.unwrap().success());
    }
    let rpc = patient_rpc(&api.socket);
    let post = |request: &Request, limit| {
        let rpc = rpc.limited(limit);
        rpc.call::<_, Record>(&background(), hyper::Method::POST, "/jobs", Some(request))
    };
    std::thread::scope(|scope| {
        let waiting: Vec<_> = stuck
            .iter()
            .map(|request| scope.spawn(|| post(request, PATIENCE)))
            .collect();
        std::thread::sleep(Duration::from_millis(200));
        let prompt = Duration::from_secs(5);
        let other = source.request(&["true"]);
        let submitted = post(&other, prompt);
        let canceled = rpc
            .limited(prompt)
            .post(&background(), &format!("/jobs/{}/cancel", other.id));
        let unknown = rpc
            .limited(prompt)
            .get::<Record>(&background(), "/nowhere")
            .unwrap_err();
        for request in &stuck {
            drop(fs::OpenOptions::new().write(true).open(pipe(request)));
        }
        for waiting in waiting {
            assert!(waiting.join().unwrap().is_err());
        }
        submitted.unwrap();
        canceled.unwrap();
        assert_eq!(unknown.api_status(), Some(404));
    });
}

#[test]
fn a_worker_that_accepts_no_connection_does_not_hold_up_the_others() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let dir = short_dir();
    let socket = dir.path().join("wedged");
    let wedged = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    // SAFETY: the call only changes the backlog of a socket this test owns.
    unsafe { libc::listen(std::os::fd::AsRawFd::as_raw_fd(&wedged), 0) };
    let mut queued = Vec::new();
    while let Ok(stream) = block_on(tokio::net::UnixStream::connect(&socket)) {
        queued.push(stream);
    }
    let worker = test_worker(1);
    let healthy = Endpoint::worker(&worker);
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![
            worker_config("wedged", socket.to_str().unwrap(), &[]),
            worker_config("healthy", &healthy.socket_text(), &[]),
        ],
    );
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    let (candidates, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(!busy);
    let names: Vec<_> = candidates
        .iter()
        .map(|c| &c.transport.config.name)
        .collect();
    assert_eq!(names, ["healthy"]);
    // On its own it is unreachable.
    record.request.spec.workers = vec!["wedged".into()];
    let (candidates, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(candidates.is_empty() && !busy);
}

/// A worker that is full until it stops answering, with jobs waiting for it.
struct Hung {
    coordinator: TestCoordinator,
    _endpoint: Endpoint,
    ids: Vec<String>,
    _source: Source,
    _dir: tempfile::TempDir,
}

impl Hung {
    fn new(jobs: usize, timeout: &str) -> Self {
        let hung = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probing = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::new({
            let (hung, probing) = (hung.clone(), probing.clone());
            Arc::new(move |request| {
                if hung.load(Ordering::SeqCst) {
                    probing.fetch_add(1, Ordering::SeqCst);
                    request.context.sleep(PATIENCE);
                    return hang_up();
                }
                one_slot(true)
            })
        });
        let mut config =
            workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
        config.coordinator.worker_timeout = Some(timeout.into());
        let dir = scratch();
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &config,
            BINARY,
            Retention::default(),
        );
        let source = Source::new();
        let ids = (0..jobs)
            .map(|_| {
                let request = source.request(&["true"]);
                block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
                request.id
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        hung.store(true, Ordering::SeqCst);
        wait_for("a hung probe", || probing.load(Ordering::SeqCst) > 0);
        Self {
            coordinator,
            _endpoint: endpoint,
            ids,
            _source: source,
            _dir: dir,
        }
    }
}

#[test]
fn jobs_waiting_for_a_worker_that_hangs_give_up_together() {
    let waiting = Hung::new(40, "250ms");
    let began = Instant::now();
    for id in &waiting.ids {
        wait(|| waiting.coordinator.store.get(id), &["failed"]);
    }
    // One after another would take at least ten seconds.
    assert!(began.elapsed() < Duration::from_secs(5), "{began:?}");
}

#[test]
fn jobs_waiting_for_a_hung_worker_cancel_at_once() {
    let waiting = Hung::new(5, "30s");
    let began = Instant::now();
    for id in waiting.ids.iter().rev() {
        let canceled = block_on(waiting.coordinator.cancel(&background(), id)).unwrap();
        assert_eq!(canceled.state, "canceled");
    }
    assert!(began.elapsed() < Duration::from_secs(5), "{began:?}");
}

#[test]
fn a_job_reported_canceled_never_starts() {
    // Full, then answering slowly, and free after the slow answers.
    let probes = Arc::new(AtomicUsize::new(0));
    let free = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reserved = Arc::new(AtomicUsize::new(0));
    let endpoint = Endpoint::new({
        let (probes, free, reserved) = (probes.clone(), free.clone(), reserved.clone());
        let settled = settled.clone();
        Arc::new(move |request| {
            if !request.path.starts_with("/health") {
                reserved.fetch_add(1, Ordering::SeqCst);
                return hang_up();
            }
            if free.load(Ordering::SeqCst) {
                return one_slot(false);
            }
            if probes.fetch_add(1, Ordering::SeqCst) > 10 {
                // Long enough for cancellations that do not wait for this answer.
                let limit = Instant::now() + Duration::from_secs(15);
                while !settled.load(Ordering::SeqCst) && Instant::now() < limit {
                    std::thread::sleep(Duration::from_millis(10));
                }
                free.store(true, Ordering::SeqCst);
            }
            one_slot(true)
        })
    });
    let mut config = workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]);
    config.coordinator.worker_timeout = Some("30s".into());
    let dir = scratch();
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &config,
        BINARY,
        Retention::default(),
    );
    let source = Source::new();
    let requests: Vec<_> = (0..4).map(|_| source.request(&["true"])).collect();
    for request in &requests {
        block_on(coordinator.submit(&coordinator.context, request)).unwrap();
    }
    wait_for("a slow probe", || probes.load(Ordering::SeqCst) > 11);
    std::thread::scope(|scope| {
        for request in &requests {
            // The first client disconnects while the second is still waiting.
            let leaving = background().timeout(Duration::from_millis(20));
            let coordinator = &coordinator;
            scope.spawn(move || block_on(coordinator.cancel(&leaving, &request.id)));
            scope.spawn(move || {
                let second = block_on(coordinator.cancel(&background(), &request.id)).unwrap();
                assert_eq!(second.state, "canceled");
            });
        }
    });
    settled.store(true, Ordering::SeqCst);
    wait_for("a free worker", || free.load(Ordering::SeqCst));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(reserved.load(Ordering::SeqCst), 0);
    for request in &requests {
        assert_eq!(
            coordinator.store.get(&request.id).unwrap().state,
            "canceled"
        );
    }
}

#[test]
fn cancellations_of_one_job_do_not_overlap() {
    let (active, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let source = Source::new();
    let record = running(source.request(&["true"]));
    let endpoint = Endpoint::new({
        let (active, peak, record) = (active.clone(), peak.clone(), record.clone());
        Arc::new(move |request| {
            if request.path.ends_with("/cancel") {
                peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(200));
                active.fetch_sub(1, Ordering::SeqCst);
                return Response::json(&record);
            }
            if request.path.ends_with("/log") {
                return empty_log();
            }
            Response::json(&record)
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    coordinator.store.put(&record).unwrap();
    coordinator.start(&coordinator.context).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..3 {
            let (coordinator, id) = (&coordinator, record.id());
            scope.spawn(move || block_on(coordinator.cancel(&background(), id)).unwrap());
        }
    });
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    wait(|| coordinator.store.get(record.id()), &["canceled"]);
}

#[test]
fn a_failed_cancellation_leaves_a_monitor() {
    if root_user() {
        return;
    }
    let source = Source::new();
    let record = running(source.request(&["true"]));
    let endpoint = Endpoint::new({
        let record = record.clone();
        Arc::new(move |request| {
            if request.path.ends_with("/log") {
                return empty_log();
            }
            Response::json(&record)
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let job = coordinator.store.path(record.id(), "");
    // Unreadable first, then readable but not writable.
    for denied in [0o000, 0o500] {
        coordinator.store.put(&record).unwrap();
        coordinator.start(&coordinator.context).unwrap();
        mode(&job, denied);
        let failed = block_on(coordinator.cancel(&background(), record.id()));
        mode(&job, 0o700);
        failed.unwrap_err();
        wait(|| coordinator.store.get(record.id()), &["canceled"]);
    }
}

#[test]
fn a_submission_whose_receipt_is_already_there_is_monitored() {
    let dir = scratch();
    let coordinator = coordinator(&dir.path().join("state"), vec![]);
    let source = Source::new();
    let record = Record {
        request: source.request(&["true"]),
        state: "queued".into(),
        ..Record::default()
    };
    // As if saving it had failed only after it became visible.
    coordinator.store.put(&record).unwrap();
    let known = block_on(coordinator.submit(&coordinator.context, &record.request)).unwrap();
    assert_eq!(known.state, "queued");
    wait(|| coordinator.store.get(record.id()), &["failed"]);
}

#[test]
fn a_canceled_probe_does_not_lead_to_local_execution() {
    for closing in [true, false] {
        let probing = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::new({
            let probing = probing.clone();
            Arc::new(move |request| {
                probing.fetch_add(1, Ordering::SeqCst);
                request.context.sleep(PATIENCE);
                hang_up()
            })
        });
        let dir = scratch();
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &workers_config(vec![worker_config("worker", &endpoint.socket_text(), &[])]),
            "/nonexistent/relay-jobs",
            Retention::default(),
        );
        let source = Source::new();
        let mut request = source.request(&["true"]);
        request.spec.unavailable = "local".into();
        block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
        wait_for("the probe", || probing.load(Ordering::SeqCst) > 0);
        let end = if closing {
            coordinator.close();
            "queued"
        } else {
            block_on(coordinator.cancel(&background(), &request.id)).unwrap();
            "canceled"
        };
        assert_eq!(coordinator.store.get(&request.id).unwrap().state, end);
        let local = coordinator.local.store.get(&request.id).unwrap_err();
        assert!(local.is(Kind::NotFound));
    }
}

#[test]
fn a_failed_cancellation_still_saves_an_end_already_reached() {
    if root_user() {
        return;
    }
    let dir = scratch();
    let coordinator = coordinator(&dir.path().join("state"), vec![]);
    let source = Source::new();
    let record = Record {
        request: source.request(&["true"]),
        state: "queued".into(),
        ..Record::default()
    };
    coordinator.store.put(&record).unwrap();
    let job = coordinator.store.path(record.id(), "");
    // No worker matches, so it fails, and that cannot be saved.
    mode(&job, 0o500);
    coordinator.start(&coordinator.context).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    mode(&job, 0o000);
    let canceled = block_on(coordinator.cancel(&background(), record.id()));
    mode(&job, 0o700);
    canceled.unwrap_err();
    let failed = wait(
        || coordinator.store.get(record.id()),
        &["failed", "canceled"],
    );
    assert_eq!(failed.state, "failed");
    assert_eq!(failed.error, "no workers match this job");
}

#[test]
fn many_cancellations_occupy_no_threads() {
    // More than the blocking threads a service may have.
    const JOBS: usize = 520;
    // Few enough new connections at a time for the shortest accept queues.
    const AT_ONCE: usize = 64;
    relay_jobs::process::raise_file_limit();
    let arrived = Arc::new(AtomicUsize::new(0));
    let answers = Arc::new(tokio::sync::Semaphore::new(0));
    let source = Source::new();
    let template = running(source.request(&["true"]));
    let handler: server::TaskHandler = {
        let (arrived, answers) = (arrived.clone(), answers.clone());
        let template = template.clone();
        Arc::new(move |request| {
            let (arrived, answers) = (arrived.clone(), answers.clone());
            let template = template.clone();
            Box::pin(async move {
                if request.path.ends_with("/log") {
                    return empty_log();
                }
                arrived.fetch_add(1, Ordering::SeqCst);
                if let Ok(answer) = answers.acquire().await {
                    answer.forget();
                }
                Response::json(&template)
            })
        })
    };
    let endpoint = Endpoint::service(handler.into());
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let rpc = patient_rpc(&api.socket);
    let finished = Arc::new(AtomicUsize::new(0));
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        let mut record = template.clone();
        record.request.id = new_id();
        fs::create_dir_all(coordinator.store.path(record.id(), "")).unwrap();
        let receipt = serde_json::to_vec(&record).unwrap();
        fs::write(coordinator.store.path(record.id(), "record.json"), receipt).unwrap();
        let (rpc, finished) = (rpc.clone(), finished.clone());
        ids.push(record.request.id.clone());
        relay_jobs::context::runtime().spawn(async move {
            let target = format!("/jobs/{}/cancel", record.id());
            let _ = rpc.notify(&background(), &target).await;
            finished.fetch_add(1, Ordering::SeqCst);
        });
        if ids.len() % AT_ONCE == 0 || ids.len() == JOBS {
            wait_for("the cancellations to arrive", || {
                arrived.load(Ordering::SeqCst) >= ids.len()
            });
        }
    }
    // Every cancellation is under way at the same time; now they end.
    assert_eq!(finished.load(Ordering::SeqCst), 0);
    for answered in (0..JOBS).step_by(AT_ONCE) {
        let count = AT_ONCE.min(JOBS - answered);
        answers.add_permits(count);
        wait_for("the cancellations to finish", || {
            finished.load(Ordering::SeqCst) >= answered + count
        });
    }
    // A request that timed out on a loaded machine leaves its monitor to finish.
    answers.close();
    for id in ids {
        wait(|| coordinator.store.get(&id), &["canceled"]);
    }
}

#[test]
fn candidates_rank_cpu_then_warmth_occupancy_and_name() {
    let health = |warm, busy, cpu_percent| Health {
        protocol: PROTOCOL,
        slots: 4,
        warm,
        busy,
        cpu_percent,
        ..Health::default()
    };
    for (cpu, expected) in [
        (
            [Some(11), Some(32), Some(39), Some(34)],
            ["d", "b", "a", "c"],
        ),
        ([Some(11), Some(32), None, Some(34)], ["b", "a", "c", "d"]),
        ([None; 4], ["b", "a", "c", "d"]),
    ] {
        let [d, c, b, a] = cpu;
        let endpoints: Vec<_> = [
            ("d", health(false, 0, d)),
            ("c", health(true, 2, c)),
            ("b", health(true, 1, b)),
            ("a", health(true, 2, a)),
            ("full", health(true, 4, None)),
        ]
        .into_iter()
        .map(|(name, health)| (name, Endpoint::new(slow(Duration::ZERO, health))))
        .collect();
        let dir = scratch();
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &Config {
                coordinator: relay_jobs::job::config::CoordinatorSettings {
                    worker_timeout: Some("30s".into()),
                    ..Default::default()
                },
                ..workers_config(
                    endpoints
                        .iter()
                        .map(|(name, endpoint)| worker_config(name, &endpoint.socket_text(), &[]))
                        .collect(),
                )
            },
            BINARY,
            Retention::default(),
        );
        let source = Source::new();
        let record = Record {
            request: source.request(&["true"]),
            ..Record::default()
        };
        let (candidates, busy) =
            block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
        assert!(busy);
        let names: Vec<_> = candidates
            .iter()
            .map(|candidate| candidate.transport.config.name.as_str())
            .collect();
        assert_eq!(names, expected);
    }
}

#[test]
fn candidates_skip_workers_at_or_above_max_cpu_percent() {
    let health = |cpu_percent| Health {
        protocol: PROTOCOL,
        slots: 2,
        warm: false,
        busy: 0,
        cpu_percent,
        ..Health::default()
    };
    let endpoints = [
        ("over", Some(75), Some(75)),
        ("hot", Some(95), Some(80)),
        ("under", Some(74), Some(75)),
        ("unknown", None, Some(75)),
        ("uncapped", Some(99), None),
    ]
    .into_iter()
    .map(|(name, cpu, limit)| {
        let endpoint = Endpoint::new(slow(Duration::ZERO, health(cpu)));
        let mut config = worker_config(name, &endpoint.socket_text(), &[]);
        config.max_cpu_percent = limit;
        (endpoint, config)
    })
    .collect::<Vec<_>>();
    let dir = scratch();
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &Config {
            coordinator: relay_jobs::job::config::CoordinatorSettings {
                worker_timeout: Some("30s".into()),
                ..Default::default()
            },
            ..workers_config(endpoints.iter().map(|(_, cfg)| cfg.clone()).collect())
        },
        BINARY,
        Retention::default(),
    );
    let source = Source::new();
    let record = Record {
        request: source.request(&["true"]),
        ..Record::default()
    };
    let (candidates, busy) =
        block_on(coordinator.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(busy);
    let names: Vec<_> = candidates
        .iter()
        .map(|candidate| candidate.transport.config.name.as_str())
        .collect();
    assert_eq!(names, ["uncapped", "under", "unknown"]);

    // When every matching worker is over its CPU limit, the job stays queued rather than failing.
    let mut only_hot = worker_config("hot", &endpoints[1].0.socket_text(), &[]);
    only_hot.max_cpu_percent = Some(80);
    let single = coordinator_with(
        &dir.path().join("state-single"),
        &Config {
            coordinator: relay_jobs::job::config::CoordinatorSettings {
                worker_timeout: Some("30s".into()),
                ..Default::default()
            },
            ..workers_config(vec![only_hot])
        },
        BINARY,
        Retention::default(),
    );
    let (candidates, busy) =
        block_on(single.candidates(&background(), &record, &mut Seen::default())).unwrap();
    assert!(candidates.is_empty());
    assert!(busy);
}

#[test]
fn job_waits_while_worker_is_over_max_cpu_percent_and_starts_once_quiet() {
    let cpu = Arc::new(std::sync::atomic::AtomicU8::new(92));
    let reserved = Arc::new(Mutex::new(Vec::<String>::new()));
    let endpoint = Endpoint::new({
        let (cpu, reserved) = (cpu.clone(), reserved.clone());
        Arc::new(move |request| {
            if request.path == "/health" {
                return Response::json(&Health {
                    protocol: PROTOCOL,
                    slots: 2,
                    busy: 0,
                    warm: false,
                    cpu_percent: Some(cpu.load(Ordering::SeqCst)),
                    ..Health::default()
                });
            }
            let asked = request.decode::<Request>().unwrap();
            reserved.lock().unwrap().push(asked.id);
            Response::failure(400, "reserved")
        })
    });
    let dir = scratch();
    let mut cfg = worker_config("worker", &endpoint.socket_text(), &[]);
    cfg.max_cpu_percent = Some(75);
    let coordinator = coordinator_with(
        &dir.path().join("state"),
        &workers_config(vec![cfg]),
        BINARY,
        Retention::default(),
    );
    let source = Source::new();
    let request = source.request(&["true"]);
    block_on(coordinator.submit(&coordinator.context, &request)).unwrap();
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(coordinator.store.get(&request.id).unwrap().state, "queued");
    assert!(reserved.lock().unwrap().is_empty());
    cpu.store(60, Ordering::SeqCst);
    wait(|| coordinator.store.get(&request.id), &["failed"]);
    assert_eq!(*reserved.lock().unwrap(), [request.id]);
}

#[test]
fn services_run_until_stopped_and_refuse_a_second_instance() {
    let dir = scratch();
    let coordinator = coordinator(&dir.path().join("state"), vec![]);
    let served = coordinator.coordinator.clone();
    let endpoint =
        Endpoint::serving(move |context, socket| coordinator::serve(context, socket, &served));
    let second = coordinator::serve(&background(), &endpoint.socket, &coordinator).unwrap_err();
    assert_eq!(
        second.message(),
        "service already running or lock unavailable: resource temporarily unavailable"
    );
    let socket = endpoint.socket.clone();
    endpoint.stop().unwrap();
    assert!(!socket.exists());
    let mut invalid = coordinator_with(
        &dir.path().join("invalid"),
        &Config::default(),
        BINARY,
        Retention {
            interval: Span::ZERO,
            ..Retention::default()
        },
    );
    let invalid = &mut invalid.coordinator;
    assert!(coordinator::serve(&background(), &socket, invalid).is_err());
}
