//! Expiry of collected output and idle workspaces.

mod common;

use common::*;
use hyper::Method;
use relay_jobs::{
    context::{Context, block_on},
    duration::Span,
    error::Kind,
    job::{
        config::Retention,
        coordinator,
        logs::MAX_LOG_BATCH,
        model::{Artifact, Record, new_id},
        server::Response,
        store::Store,
        sync::sync_guard,
        worker::{self, Worker},
    },
    timestamp::Timestamp,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;

fn background() -> Context {
    Context::background()
}

fn now() -> Timestamp {
    Timestamp::utc()
}

fn later(seconds: i64) -> Timestamp {
    now().plus(Span::from_secs(seconds))
}

/// A finished job with output, as an earlier run left it.
fn retained(worker: &Worker, source: &Source, state: &str, age: i64) -> Record {
    let request = source.request(&["true"]);
    let workspace = worker.workspace(&request);
    fs::create_dir_all(&workspace).unwrap();
    let record = Record {
        state: state.into(),
        workspace: workspace.to_str().unwrap().to_owned(),
        created: later(-age),
        updated: later(-age),
        lease_until: later(HOUR),
        logs_collected: true,
        request,
        ..Record::default()
    };
    save(&worker.store, &record);
    for name in ["stdout", "stderr", "started", "job.lock"] {
        fs::write(worker.store.path(record.id(), name), name).unwrap();
    }
    record
}

fn save(store: &Store, record: &Record) {
    store.replace(record).unwrap();
}

fn assert_exists(path: &Path, want: bool) {
    assert_eq!(
        fs::symlink_metadata(path).is_ok(),
        want,
        "{}",
        path.display()
    );
}

fn clean(worker: &Worker) {
    worker.cleanup(&background(), now()).outcome().unwrap();
}

#[test]
fn workspace_cleanup_requires_an_idle_workspace_and_a_literal_directory() {
    let worker = test_worker(2);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", HOUR);
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket);
    let path = format!("/jobs/{}/cleanup", record.id());
    let apply = |dir: &str| {
        let input = json!({
            "source": record.request.source,
            "cleanup": {"workspace_dir": dir, "apply": true}
        });
        rpc.call::<_, Value>(&background(), Method::POST, &path, Some(&input))
    };
    let workspace = Path::new(&record.workspace);
    let cache = workspace.join("target");
    fs::create_dir_all(cache.join("debug")).unwrap();
    fs::write(cache.join("debug/tool"), "abc").unwrap();
    fs::write(workspace.join("file"), "untouched").unwrap();
    let external = source.path().join("target");
    fs::create_dir(&external).unwrap();
    fs::write(external.join("keep"), "untouched").unwrap();
    symlink(source.path(), workspace.join("linked")).unwrap();
    symlink(&external, cache.join("external")).unwrap();
    for dir in [
        "",
        ".",
        "..",
        "../target",
        "/target",
        "./target",
        "target/..",
        "t*",
        ".git",
        "src/.GIT/objects",
        "a//b",
        "a\nb",
    ] {
        assert_eq!(apply(dir).unwrap_err().api_status(), Some(400), "{dir:?}");
    }
    for dir in ["linked", "linked/target", "file", "target/external"] {
        assert!(apply(dir).is_err(), "{dir}");
    }
    let lock = worker.store.workspace_lock(&record.request.source).unwrap();
    assert_eq!(apply("target").unwrap_err().api_status(), Some(409));
    drop(lock);
    let other = worker.prepare(&source.request(&["true"])).unwrap();
    assert_eq!(apply("target").unwrap_err().api_status(), Some(409));
    assert_exists(&cache.join("debug/tool"), true);
    worker.cancel(&background(), other.id()).unwrap();
    let unrelated = Source::new();
    let running = worker.prepare(&unrelated.request(&["true"])).unwrap();
    let removed = apply("target").unwrap();
    assert_eq!(removed, json!({"files": 2, "directories": 2, "bytes": 3}));
    worker.cancel(&background(), running.id()).unwrap();
    assert_exists(&cache, false);
    assert_exists(&external.join("keep"), true);
    assert_exists(&workspace.join("file"), true);
    assert_eq!(worker.store.get(record.id()).unwrap(), record);
}

#[test]
fn cleanup_rejects_ambiguous_requests_and_protects_uncollected_worker_output() {
    let worker = test_worker_with(1, |worker, _| {
        worker.retention.logs = Span::ZERO;
        worker.retention.partials = Span::ZERO;
    });
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", HOUR);
    record.request.spec.artifacts = vec!["out".into()];
    record.artifacts = vec![Artifact {
        path: "out".into(),
        size: 4,
        ..Artifact::default()
    }];
    record.logs_collected = false;
    save(&worker.store, &record);
    let worker_api = Endpoint::worker(&worker);
    let dir = scratch();
    let coord = coordinator(
        dir.path(),
        vec![worker_config("build", &worker_api.socket_text(), &[])],
    );
    record.worker = "build".into();
    let id = record.id().to_owned();
    save(&coord.store, &record);
    for store in [&worker.store, &coord.store] {
        fs::create_dir_all(store.path(&id, "artifacts")).unwrap();
        fs::write(store.path(&id, "artifacts/0"), "data").unwrap();
    }
    let api = Endpoint::service(coordinator::handler(&coord, &coord.context));
    let rpc = patient_rpc(&api.socket);
    let path = format!("/jobs/{id}/cleanup");
    let post = |body: Value| rpc.call::<_, Value>(&background(), Method::POST, &path, Some(&body));
    let apply = || post(json!({"artifacts":true, "apply":true}));
    assert_eq!(
        rpc.get::<Value>(&background(), &path)
            .unwrap_err()
            .api_status(),
        Some(405)
    );
    for body in [
        json!({"apply": true}),
        json!({"artifacts": true, "workspace_dir": "target", "apply": true}),
        json!({"artifacts": true, "apply": true, "extra": true}),
        json!({"workspace_dir": "../outside", "apply": true}),
    ] {
        assert_eq!(post(body).unwrap_err().api_status(), Some(400));
    }
    let direct = patient_rpc(&worker_api.socket);
    assert_eq!(
        direct
            .get::<Value>(&background(), &path)
            .unwrap_err()
            .api_status(),
        Some(405)
    );
    let wrong = json!({"source": "/other", "cleanup": {"artifacts":true, "apply":true}});
    assert_eq!(
        direct
            .call::<_, Value>(&background(), Method::POST, &path, Some(&wrong))
            .unwrap_err()
            .api_status(),
        Some(409)
    );
    assert_eq!(apply().unwrap_err().api_status(), Some(409));
    worker.collect_logs(&id).unwrap();
    record.state = "running".into();
    save(&coord.store, &record);
    assert_eq!(apply().unwrap_err().api_status(), Some(409));
    record.state = "succeeded".into();
    save(&coord.store, &record);
    let guard = worker.store.record_lock(&id).unwrap();
    assert_eq!(apply().unwrap_err().api_status(), Some(409));
    drop(guard);
    for store in [&worker.store, &coord.store] {
        assert!(store.get(&id).unwrap().artifact_expiry().is_none());
        assert_exists(&store.path(&id, "artifacts/0"), true);
    }
    assert_eq!(post(json!({"artifacts":true})).unwrap()["files"], 2);
    // The monitor can still hold this lock to record the worker's
    // acknowledgment when a client first sees the finished job.
    let writing = coord.store.record_lock(&id).unwrap();
    std::thread::scope(|scope| {
        let removal = scope.spawn(apply);
        wait_for("worker copy removed", || {
            !worker.store.path(&id, "artifacts/0").exists()
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!removal.is_finished());
        assert_exists(&coord.store.path(&id, "artifacts/0"), true);
        drop(writing);
        assert_eq!(removal.join().unwrap().unwrap()["files"], 2);
    });
    let artifact = format!("/jobs/{id}/artifact?index=0&offset=0");
    for client in [&rpc, &direct] {
        assert_eq!(
            client
                .get::<Value>(&background(), &artifact)
                .unwrap_err()
                .api_status(),
            Some(410)
        );
    }
    // A crash between marking and unlinking is repaired with expiry disabled.
    fs::create_dir_all(worker.store.path(&id, "artifacts")).unwrap();
    fs::write(worker.store.path(&id, "artifacts/0"), "data").unwrap();
    clean(&worker);
    assert_exists(&worker.store.path(&id, "artifacts/0"), false);
    assert_exists(&worker.store.path(&id, "started"), true);
}

#[test]
fn cleanup_keeps_downloads_when_the_worker_is_unreachable_and_rejects_linked_jobs() {
    let home = scratch();
    let offline = home.path().join("offline.sock");
    let coord = coordinator(
        home.path(),
        vec![worker_config("offline", offline.to_str().unwrap(), &[])],
    );
    let endpoint = Endpoint::service(coordinator::handler(&coord, &coord.context));
    let rpc = patient_rpc(&endpoint.socket);
    let source = Source::new();
    let mut record = Record {
        request: source.request(&["true"]),
        worker: "offline".into(),
        state: "succeeded".into(),
        artifacts: vec![Artifact {
            path: "out".into(),
            size: 4,
            ..Artifact::default()
        }],
        ..Record::default()
    };
    record.request.spec.artifacts.push("out".into());
    let id = record.id().to_owned();
    let path = format!("/jobs/{id}/cleanup");
    let apply = || {
        let body = json!({"artifacts": true, "apply": true});
        rpc.call::<_, Value>(&background(), Method::POST, &path, Some(&body))
    };
    let job = coord.store.path(&id, "");
    assert_eq!(apply().unwrap_err().api_status(), Some(404));
    assert_exists(&job, false);
    save(&coord.store, &record);
    fs::create_dir(job.join("artifacts")).unwrap();
    let copy = job.join("artifacts/0");
    fs::write(&copy, "data").unwrap();
    assert!(apply().is_err());
    assert_eq!(fs::read(&copy).unwrap(), b"data");
    assert_eq!(coord.store.get(&id).unwrap(), record);

    record.worker.clear();
    save(&coord.store, &record);
    let outside = home.path().join("elsewhere");
    fs::rename(&job, &outside).unwrap();
    symlink(&outside, &job).unwrap();
    assert!(apply().is_err());
    assert_exists(&outside.join("artifacts/0"), true);
    fs::remove_file(&job).unwrap();
    fs::rename(&outside, &job).unwrap();
    fs::remove_dir_all(job.join("artifacts")).unwrap();
    assert_eq!(apply().unwrap()["files"], 0);
    assert!(coord.store.get(&id).unwrap().artifacts_expired);
}

#[test]
fn partial_cleanup_only_reclaims_abandoned_artifact_files() {
    let worker = test_worker_with(1, |worker, _| worker.retention.logs = Span::ZERO);
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", HOUR);
    record.request.spec.artifacts = vec!["tool".into(), "report".into()];
    record.artifacts = vec![
        Artifact {
            path: "tool".into(),
            ..Artifact::default()
        },
        Artifact {
            path: "report".into(),
            error: "interrupted".into(),
            ..Artifact::default()
        },
    ];
    save(&worker.store, &record);
    let dir = worker.store.path(record.id(), "artifacts");
    fs::create_dir(&dir).unwrap();
    let abandoned = ["1.part", ".write-123", "1"];
    let preserved = ["0", "2.part", "unrelated.part", ".write-note", "01.part"];
    for name in abandoned.into_iter().chain(preserved) {
        fs::write(dir.join(name), b"data").unwrap();
    }
    fs::create_dir(dir.join(".write-3")).unwrap();
    symlink(dir.join("0"), dir.join(".write-4")).unwrap();
    let future = later(DAY);
    let pass = || worker.cleanup(&background(), future).outcome().unwrap();
    clean(&worker);
    let lock = worker.store.workspace_lock(&record.request.source).unwrap();
    pass();
    drop(lock);
    let lock = worker.store.record_lock(record.id()).unwrap();
    pass();
    drop(lock);
    record.logs_collected = false;
    save(&worker.store, &record);
    pass();
    for name in abandoned {
        assert_exists(&dir.join(name), true);
    }
    record.logs_collected = true;
    save(&worker.store, &record);
    pass();
    pass();
    for name in abandoned {
        assert_exists(&dir.join(name), false);
    }
    for name in preserved.into_iter().chain([".write-3", ".write-4"]) {
        assert_exists(&dir.join(name), true);
    }
    assert_eq!(worker.store.get(record.id()).unwrap(), record);
    assert_exists(&worker.store.path(record.id(), "stdout"), true);
}

#[test]
fn coordinator_preserves_resumable_transfers_and_honors_partial_retention() {
    let dir = scratch();
    let source = Source::new();
    let retention = Retention {
        logs: Span::ZERO,
        partials: Span::from_hours(1),
        ..Retention::default()
    };
    let open = |settings| coordinator_with(dir.path(), &Default::default(), BINARY, settings);
    let coord = open(retention);
    let mut record = Record {
        request: source.request(&["true"]),
        state: "running".into(),
        updated: later(-2 * HOUR),
        ..Record::default()
    };
    record.request.spec.artifacts.push("tool".into());
    save(&coord.store, &record);
    let directory = coord.store.path(record.id(), "artifacts");
    fs::create_dir(&directory).unwrap();
    let partial = directory.join("0.part");
    fs::write(&partial, "resumable").unwrap();
    coord.cleanup(&background(), now()).outcome().unwrap();
    assert_exists(&partial, true);
    record.finish("canceled", 130);
    save(&coord.store, &record);
    drop(coord);
    let off = open(Retention {
        partials: Span::ZERO,
        ..retention
    });
    off.cleanup(&background(), now()).outcome().unwrap();
    assert_exists(&partial, true);
    drop(off);
    let coord = open(retention);
    let result = coord.cleanup(&background(), now());
    result.outcome().unwrap();
    assert_eq!(result.partials, 1);
    assert_exists(&partial, false);
    assert_eq!(coord.store.get(record.id()).unwrap(), record);
}

#[test]
fn cleanup_finishes_detached_directories_even_when_idle_expiry_is_off() {
    let worker = test_worker_with(1, |worker, _| worker.retention.workspaces = Span::ZERO);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", 40 * DAY);
    let root = worker.cache.join("workspaces");
    let detached = root.join(format!("{}.gc-{}", new_id(), new_id()));
    fs::create_dir(&detached).unwrap();
    clean(&worker);
    assert_exists(Path::new(&record.workspace), true);
    assert_exists(&detached, false);
    let actual = worker.cache.join("moved");
    fs::rename(&root, &actual).unwrap();
    symlink(&actual, &root).unwrap();
    fs::create_dir(&detached).unwrap();
    assert!(worker.cleanup(&background(), now()).outcome().is_err());
    assert_exists(&detached, true);
}

#[test]
fn workers_expire_only_collected_unlocked_and_old_data() {
    let cases = [
        // name, age, collected, locked, disabled, logs kept, workspace kept
        ("expired", 40 * DAY, true, false, false, false, false),
        ("recent", HOUR, true, false, false, true, true),
        ("uncollected", 40 * DAY, false, false, false, true, false),
        ("native lock", 40 * DAY, true, true, false, true, true),
        ("disabled", 40 * DAY, true, false, true, true, true),
    ];
    for (name, age, collected, locked, disabled, logs, workspace) in cases {
        let worker = test_worker_with(1, |worker, _| {
            if disabled {
                worker.retention.logs = Span::ZERO;
                worker.retention.workspaces = Span::ZERO;
            }
        });
        let source = Source::new();
        let mut record = retained(&worker, &source, "succeeded", age);
        record.logs_collected = collected;
        save(&worker.store, &record);
        let guard = locked.then(|| worker.store.workspace_lock(&record.request.source).unwrap());
        clean(&worker);
        assert_exists(Path::new(&record.workspace), workspace);
        for file in ["stdout", "stderr"] {
            assert_exists(&worker.store.path(record.id(), file), logs);
        }
        for file in ["started", "record.json", "job.lock"] {
            assert_exists(&worker.store.path(record.id(), file), true);
        }
        let kept = worker.store.get(record.id()).unwrap();
        assert_eq!(kept.logs_expired, !logs, "{name}");
        assert_eq!(kept.updated, record.updated, "{name}");
        drop(guard);
        if logs {
            continue;
        }
        let endpoint = Endpoint::worker(&worker);
        let rpc = patient_rpc(&endpoint.socket);
        let target = format!("/jobs/{}/log?stream=stdout&offset=0", record.id());
        let error = rpc.get::<Record>(&background(), &target).unwrap_err();
        assert_eq!(error.api_status(), Some(410));
        // Old IDs stay terminal after their output and workspace are gone.
        assert_eq!(worker.prepare(&record.request).unwrap().state, "succeeded");
        assert!(worker.start(&background(), record.id()).unwrap().terminal());
        clean(&worker);
    }
}

#[test]
fn unfinished_and_recent_jobs_protect_their_workspace() {
    for state in [
        "queued",
        "prepared",
        "syncing",
        "starting",
        "running",
        "canceling",
        "unknown",
    ] {
        let worker = test_worker(1);
        let source = Source::new();
        let mut record = retained(&worker, &source, state, 40 * DAY);
        let (removed, outcome) = worker.clean_workspaces(&background(), now());
        outcome.unwrap();
        assert_eq!(removed, 0);
        assert_exists(Path::new(&record.workspace), true);
        record.state = "canceled".into();
        save(&worker.store, &record);
    }
    let worker = test_worker(1);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", 40 * DAY);
    let mut recent = record.clone();
    recent.request.id = new_id();
    recent.updated = now();
    save(&worker.store, &recent);
    clean(&worker);
    assert_exists(Path::new(&record.workspace), true);
    // A reader's lock protects both streams from partial expiry.
    let lock = worker.store.record_lock(record.id()).unwrap();
    let expire = || {
        worker
            .store
            .expire_logs(record.id(), now(), Span::from_hours(1), false)
            .unwrap()
    };
    assert!(!expire());
    drop(lock);
    assert!(
        worker
            .store
            .expire_logs(&new_id(), now(), Span::from_hours(1), false)
            .is_err()
    );
    let blocked = worker.dir.path().join("blocked");
    fs::write(&blocked, "").unwrap();
    assert!(
        Store::new(&blocked)
            .expire_logs(record.id(), now(), Span::from_hours(1), false)
            .is_err()
    );
}

#[test]
fn output_is_acknowledged_only_once_it_is_durable() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", 8 * DAY);
    record.logs_collected = false;
    record.timings.execution_ms = Some(273);
    save(&worker.store, &record);
    let data = b"\0\xff\n".repeat(usize::try_from(MAX_LOG_BATCH).unwrap() / 3 + 1);
    fs::write(worker.store.path(record.id(), "stdout"), &data).unwrap();
    clean(&worker);
    assert_exists(&worker.store.path(record.id(), "stdout"), true);
    let endpoint = Endpoint::worker(&worker);
    let dir = scratch();
    let state = dir.path().join("state");
    let open = || {
        coordinator(
            &state,
            vec![worker_config("worker", &endpoint.socket_text(), &[])],
        )
    };
    let first = open();
    record.worker = "worker".into();
    // The worker finished between polls. Its clock is a day ahead, and the
    // coordinator has not seen the command start or measured its runtime.
    record.state = "starting".into();
    record.timings.queue_ms = Some(3000);
    record.timings.sync_ms = Some(0);
    record.timings.execution_ms = None;
    record.submitted = true;
    record.created = later(-9 * DAY);
    let submitted = record.created;
    first.store.put(&record).unwrap();
    assert!(!block_on(first.observe(&background(), &mut record)).unwrap());
    let kept = worker.store.get(record.id()).unwrap();
    assert!(!kept.logs_collected);
    // Rebuild the coordinator from disk while collection is incomplete.
    drop(first);
    let second = open();
    let mut record = second.store.get(record.id()).unwrap();
    assert!(block_on(second.observe(&background(), &mut record)).unwrap());
    let persisted = second.store.get(record.id()).unwrap();
    assert_eq!(persisted.created, submitted);
    assert_eq!(persisted.timings.queue_ms, Some(3000));
    assert_eq!(persisted.timings.sync_ms, Some(0));
    assert_eq!(persisted.timings.execution_ms, Some(273));
    assert!(worker.store.get(record.id()).unwrap().logs_collected);
    let copy = second.store.path(record.id(), "stdout");
    assert!(fs::read(&copy).unwrap() == data);
    clean(&worker);
    assert_exists(&worker.store.path(record.id(), "stdout"), false);
    assert_exists(&copy, true);
    let future = later(8 * DAY);
    second.cleanup(&background(), future).outcome().unwrap();
    assert_exists(&copy, false);
    let old = block_on(second.submit(&second.context, &record.request)).unwrap();
    assert!(old.terminal() && old.logs_expired);
    assert_eq!(old.timings, persisted.timings);
    assert_eq!(old.updated, persisted.updated);
    second.cleanup(&background(), future).outcome().unwrap();
}

#[test]
fn workspace_removal_stays_inside_the_cache() {
    let worker = test_worker(1);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", 40 * DAY);
    let outside = scratch();
    let keep = outside.path().join("keep");
    fs::write(&keep, "keep").unwrap();
    let workspace = Path::new(&record.workspace);
    symlink(outside.path(), workspace.join("external")).unwrap();
    let root = worker.cache.join("workspaces");
    let unknown = root.join(new_id());
    let trash = root.join(format!("{}.gc-{}", new_id(), new_id()));
    fs::create_dir_all(&unknown).unwrap();
    fs::create_dir_all(trash.join("nested")).unwrap();
    fs::write(root.join(format!("{}.gc-{}", new_id(), new_id())), "file").unwrap();
    let (removed, outcome) = worker.clean_workspaces(&background(), now());
    outcome.unwrap();
    assert_eq!(removed, 2);
    assert_exists(&keep, true);
    assert_exists(&unknown, true);
    assert_exists(&trash, false);
    assert_exists(workspace, false);
    // A missing workspace needs nothing; a symlink in its place is refused.
    worker.clean_workspaces(&background(), now()).1.unwrap();
    symlink(outside.path(), workspace).unwrap();
    let error = worker.clean_workspaces(&background(), now()).1.unwrap_err();
    assert!(error.message().starts_with("refuse cleanup"), "{error}");
    assert_exists(&keep, true);

    let local = test_worker_with(1, |worker, _| worker.local = true);
    let source = Source::new();
    let record = retained(&local, &source, "succeeded", 40 * DAY);
    clean(&local);
    assert_exists(Path::new(&record.request.source), true);

    let empty = test_worker(1);
    empty.clean_workspaces(&background(), now()).1.unwrap();
    let file = empty.dir.path().join("file");
    fs::write(&file, "").unwrap();
    let broken = Worker::new(empty.store.clone(), file, BINARY.into(), 1);
    assert!(broken.clean_workspaces(&background(), now()).1.is_err());
}

#[test]
fn workspace_cleanup_removes_readonly_trees_without_touching_symlink_targets() {
    let worker = test_worker(1);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", 40 * DAY);
    let outside = scratch();
    let external = outside.path().join("external");
    fs::create_dir(&external).unwrap();
    let keep = external.join("keep");
    fs::write(&keep, "keep").unwrap();
    fs::set_permissions(&external, fs::Permissions::from_mode(0o555)).unwrap();

    let workspace = Path::new(&record.workspace);
    let readonly = workspace.join("readonly");
    let nested = readonly.join("nested");
    let locked = readonly.join("locked");
    fs::create_dir_all(&nested).unwrap();
    fs::create_dir_all(&locked).unwrap();
    fs::write(nested.join("file"), "data").unwrap();
    fs::write(locked.join("hidden"), "data").unwrap();
    symlink(&external, readonly.join("link")).unwrap();
    fs::set_permissions(nested.join("file"), fs::Permissions::from_mode(0o444)).unwrap();
    fs::set_permissions(&nested, fs::Permissions::from_mode(0o555)).unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
    fs::set_permissions(&readonly, fs::Permissions::from_mode(0o555)).unwrap();

    let (removed, outcome) = worker.clean_workspaces(&background(), now());
    outcome.unwrap();
    assert_eq!(removed, 1);
    assert_exists(workspace, false);
    assert_exists(&keep, true);
    assert_eq!(
        fs::metadata(&external).unwrap().permissions().mode() & 0o777,
        0o555
    );
    fs::set_permissions(&external, fs::Permissions::from_mode(0o755)).unwrap();

    // Explicit --workspace-dir cleanup also removes read-only subtrees.
    let explicit_source = Source::new();
    let explicit = retained(&worker, &explicit_source, "succeeded", HOUR);
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket);
    let target = Path::new(&explicit.workspace).join("target");
    let sub = target.join("readonly");
    fs::create_dir_all(&sub).unwrap();
    fs::write(sub.join("artifact"), "abc").unwrap();
    fs::set_permissions(sub.join("artifact"), fs::Permissions::from_mode(0o444)).unwrap();
    fs::set_permissions(&sub, fs::Permissions::from_mode(0o555)).unwrap();
    let path = format!("/jobs/{}/cleanup", explicit.id());
    let input = json!({
        "source": explicit.request.source,
        "cleanup": {"workspace_dir": "target", "apply": true}
    });
    let counts: Value = rpc
        .call(&background(), Method::POST, &path, Some(&input))
        .unwrap();
    assert_eq!(counts, json!({"files": 1, "directories": 2, "bytes": 3}));
    assert_exists(&target, false);
}

#[test]
fn unexpected_receipts_stop_workspace_cleanup() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", 40 * DAY);
    let workspace = record.workspace.clone();
    record.workspace = "/elsewhere".into();
    save(&worker.store, &record);
    let outcome = worker.cleanup(&background(), now()).outcome();
    let error = outcome.unwrap_err();
    assert!(error.message().contains("unexpected path"), "{error}");
    assert_exists(Path::new(&workspace), true);
    record.request.spec.command.clear();
    save(&worker.store, &record);
    let error = worker.clean_workspaces(&background(), now()).1.unwrap_err();
    assert!(error.message().starts_with("workspace receipt "), "{error}");
}

#[test]
fn failures_are_reported_and_retried() {
    let worker = test_worker(1);
    let source = Source::new();
    let record = retained(&worker, &source, "succeeded", 40 * DAY);
    // The receipt's notice survives a failed deletion, which is retried later.
    let stderr = worker.store.path(record.id(), "stderr");
    fs::remove_file(&stderr).unwrap();
    fs::create_dir(&stderr).unwrap();
    fs::write(stderr.join("keep"), "").unwrap();
    let error = worker.cleanup(&background(), now()).outcome().unwrap_err();
    assert!(
        error
            .message()
            .starts_with("1 cleanup failures; first: expire "),
        "{error}"
    );
    assert!(worker.store.get(record.id()).unwrap().logs_expired);
    fs::remove_dir_all(&stderr).unwrap();
    clean(&worker);
    assert_exists(&worker.store.path(record.id(), "record.json"), true);
    let broken = new_id();
    fs::create_dir_all(worker.store.path(&broken, "")).unwrap();
    fs::write(worker.store.path(&broken, "started"), "").unwrap();
    assert!(worker.cleanup(&background(), now()).outcome().is_err());
    assert_exists(&worker.store.path(&broken, "started"), true);
    let endpoint = Endpoint::worker(&worker);
    let rpc = patient_rpc(&endpoint.socket);
    for id in ["bad".to_owned(), new_id()] {
        let target = format!("/jobs/{id}/collected");
        assert!(rpc.post(&background(), &target).is_err());
    }
    let active = test_worker(1);
    let source = Source::new();
    let record = retained(&active, &source, "prepared", HOUR);
    let error = active.collect_logs(record.id()).unwrap_err();
    assert_eq!(error.api_status(), Some(409));
    let ended = background();
    ended.cancel();
    let error = active.cleanup(&ended, now()).outcome().unwrap_err();
    assert!(error.is(Kind::Canceled));
    let dir = scratch();
    let state = dir.path().join("state");
    let coordinator = coordinator(&state, vec![]);
    let mut finished = record.clone();
    finished.state = "succeeded".into();
    save(&coordinator.store, &finished);
    let error = coordinator.cleanup(&ended, now()).outcome().unwrap_err();
    assert!(error.is(Kind::Canceled));
    fs::write(coordinator.store.path(finished.id(), "record.json"), "x").unwrap();
    assert!(coordinator.cleanup(&background(), now()).outcome().is_err());
}

#[test]
fn a_held_transfer_lock_outlasts_its_reservation() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = worker.prepare(&source.request(&["true"])).unwrap();
    let guard = sync_guard(&worker.store, record.id()).unwrap().0;
    record.lease_until = later(-1);
    worker.store.put(&record).unwrap();
    let future = later(40 * DAY);
    worker.cleanup(&background(), future).outcome().unwrap();
    assert_exists(Path::new(&record.workspace), true);
    let kept = worker.store.get(record.id()).unwrap();
    assert_eq!(kept.state, "canceled");
    drop(guard);
    worker.cleanup(&background(), future).outcome().unwrap();
    assert_exists(Path::new(&record.workspace), false);
}

#[test]
fn running_executions_are_never_cleaned() {
    if !native_manager() {
        return;
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["/bin/sh", "-c", "printf live; sleep 300"]);
    let record = start(&worker, &request);
    wait(|| worker.store.get(&request.id), &["running"]);
    let future = later(40 * DAY);
    let status = || worker.status(&background(), &request.id);
    worker.cleanup(&background(), future).outcome().unwrap();
    assert_exists(Path::new(&record.workspace), true);
    assert_exists(&worker.store.path(&request.id, "started"), true);
    assert!(worker.collect_logs(&request.id).is_err());
    assert_eq!(status().unwrap().state, "running");
    worker.cancel(&background(), &request.id).unwrap();
    worker.collect_logs(&request.id).unwrap();
    worker.cleanup(&background(), future).outcome().unwrap();
    assert_exists(Path::new(&record.workspace), false);
    assert_exists(&worker.store.path(&request.id, "started"), true);
    relay_jobs::job::execution::execute(&background(), &worker.store, &request.id).unwrap();
    let kept = worker.store.get(&request.id).unwrap();
    assert_eq!(kept.state, "canceled");
    assert!(kept.logs_expired);
}

#[test]
fn services_clean_at_startup_and_regularly() {
    let retention = Retention {
        logs: Span::from_hours(1),
        partials: Span::from_hours(1),
        workspaces: Span::from_hours(1),
        interval: Span::from_millis(10),
    };
    for role in ["worker", "coordinator"] {
        let worker = test_worker_with(1, |worker, _| worker.retention = retention);
        let source = Source::new();
        let old = retained(&worker, &source, "succeeded", 2 * HOUR);
        let dir = scratch();
        let coordinator = coordinator_with(
            &dir.path().join("state"),
            &Default::default(),
            BINARY,
            retention,
        );
        let store = if role == "worker" {
            worker.store.clone()
        } else {
            save(&coordinator.store, &old);
            fs::write(coordinator.store.path(old.id(), "stdout"), "copy").unwrap();
            coordinator.store.clone()
        };
        let endpoint = if role == "worker" {
            let served = worker.worker.clone();
            Endpoint::serving(move |context, socket| worker::serve(context, socket, &served))
        } else {
            let served = coordinator.coordinator.clone();
            Endpoint::serving(move |context, socket| coordinator::serve(context, socket, &served))
        };
        let expired = |id: &str| store.get(id).is_ok_and(|record| record.logs_expired);
        wait_for("the first pass", || expired(old.id()));
        // A job added after startup expires through a later pass.
        let another = Source::new();
        let later = retained(&worker, &another, "succeeded", 2 * HOUR);
        if role == "coordinator" {
            save(&store, &later);
        }
        wait_for("a later pass", || expired(later.id()));
        let rpc = patient_rpc(&endpoint.socket);
        let want = "job logs expired by retention policy (HTTP 410)";
        let error = rpc.log_size(&background(), old.id(), "stdout").unwrap_err();
        assert_eq!(error.message(), want);
        let (_, result) = rpc.log(&background(), old.id(), "stdout", 0, &mut Vec::new());
        assert_eq!(result.unwrap_err().message(), want);
    }
    let invalid = test_worker_with(1, |worker, _| worker.retention.interval = Span::ZERO);
    assert!(worker::serve(&background(), Path::new("/unused"), &invalid).is_err());
}

#[test]
fn acknowledgments_are_retried() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", HOUR);
    record.logs_collected = false;
    save(&worker.store, &record);
    let dir = scratch();
    let state = dir.path().join("state");
    let first = coordinator(&state, vec![]);
    record.worker = "missing".into();
    first.store.put(&record).unwrap();
    assert!(first.cleanup(&background(), now()).outcome().is_err());
    drop(first);
    let endpoint = Endpoint::worker(&worker);
    let second = coordinator(
        &state,
        vec![worker_config("missing", &endpoint.socket_text(), &[])],
    );
    second.cleanup(&background(), now()).outcome().unwrap();
    assert!(worker.store.get(record.id()).unwrap().logs_collected);
    // The fallback's output is acknowledged and expired without its source.
    let local_source = Source::new();
    let mut local = retained(&second.local, &local_source, "succeeded", 40 * DAY);
    local.worker = "local".into();
    local.logs_collected = false;
    save(&second.store, &local);
    second.cleanup(&background(), now()).outcome().unwrap();
    assert_exists(Path::new(&local.request.source), true);
    assert_exists(&second.local.store.path(local.id(), "stdout"), false);
}

#[test]
fn a_refused_acknowledgment_keeps_the_result() {
    let worker = test_worker(1);
    let source = Source::new();
    let mut record = retained(&worker, &source, "succeeded", HOUR);
    record.logs_collected = false;
    save(&worker.store, &record);
    let unavailable = Arc::new(AtomicBool::new(true));
    let handler = worker::handler(&worker);
    let endpoint = Endpoint::new({
        let unavailable = unavailable.clone();
        Arc::new(move |request| {
            if unavailable.load(Ordering::SeqCst) && request.path.ends_with("/collected") {
                return Response::failure(503, "collection acknowledgment unavailable");
            }
            handler(request)
        })
    });
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    record.state = "running".into();
    record.worker = "worker".into();
    record.submitted = true;
    coordinator.store.put(&record).unwrap();
    let last = block_on(
        coordinator
            .coordinator
            .clone()
            .run(background(), record.clone()),
    );
    assert_eq!(last.state, "succeeded");
    let finished = coordinator.store.get(record.id()).unwrap();
    assert_eq!(finished.state, "succeeded");
    assert!(finished.error.is_empty() && !finished.logs_collected);
    unavailable.store(false, Ordering::SeqCst);
    coordinator.cleanup(&background(), now()).outcome().unwrap();
    let acknowledged = coordinator.store.get(record.id()).unwrap();
    assert!(acknowledged.logs_collected);
    assert_eq!(acknowledged.updated, finished.updated);
}
