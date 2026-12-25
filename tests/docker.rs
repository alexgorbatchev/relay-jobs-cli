#![cfg(target_os = "linux")]

mod common;

use common::*;
use relay_jobs::{
    context::{Context, block_on},
    job::{
        backend,
        model::Request,
        server::{Handler, Response},
        worker::{self, Worker},
    },
};
use std::{
    fs,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
};

// The engine's contents and availability outlive any CLI process.
const ENGINE: &str = r#"#!/bin/sh
set -eu
if [ "$1" = --version ]; then
    echo 'Docker version 20.10.0, build test'
    exit
fi
cd "$(dirname "$0")/engine"
shift 4
[ ! -f unreachable ] || exit 1
if [ "$1" = info ]; then
    printf '%s linux null\n' "$(cat daemon)"
    exit
fi
shift
action=$1
shift
case "$action" in
    create)
        while [ "$#" -gt 1 ]; do
            case "$1" in
                --label) token=${2#*=}; shift ;;
                --entrypoint) entrypoint=$2; shift ;;
            esac
            shift
        done
        id=$token$token
        printf '%s' "$entrypoint" > "$id.created"
        [ ! -f lose-create ] || exit 1
        printf '%s\n' "$id"
        ;;
    start)
        id=$2
        if [ "$(cat "$id.created")" = short ]; then
            printf 'stdout\377'
            printf 'stderr\376' >&2
            touch "$id.exited"
            exit 23
        fi
        touch "$id.running"
        printf '%s\n' "$$" > "$id.client"
        exec sleep 300
        ;;
    inspect)
        if [ -f "$3.exited" ]; then echo 'exited 23'; else echo 'running 0'; fi
        ;;
    ls)
        token=${4#*=}
        token=${token#*=}
        id=$token$token
        [ ! -f "$id.created" ] || printf '%s\n' "$id"
        ;;
    rm)
        rm -f "$3.created" "$3.running" "$3.exited"
        [ ! -f lose-remove ] || exit 1
        ;;
    *) exit 2 ;;
esac
"#;

fn setup(worker: &mut Worker, dir: &Path) {
    let shims = dir.join("shims");
    fs::create_dir(shims.join("engine")).unwrap();
    fs::write(shims.join("engine/daemon"), "original").unwrap();
    write_tool(&shims.join("docker"), ENGINE);
    worker
        .enable_docker(&Context::background(), dir.join("docker.sock"))
        .unwrap();
}

fn managed(source: &Source, name: &str) -> Request {
    let mut request = source.request(&[name]);
    request.spec.docker_image = Some("local-image".into());
    request
}

fn identity(worker: &Worker, request: &Request) -> String {
    let identity: serde_json::Value =
        serde_json::from_slice(&fs::read(worker.store.path(&request.id, "docker.json")).unwrap())
            .unwrap();
    identity["id"].as_str().unwrap().to_owned()
}

#[test]
fn docker_client_loss_holds_both_slots_across_worker_restart_and_outage() {
    if !native_manager() {
        return;
    }
    let fixture = test_worker_with(2, setup);
    let engine = fixture.dir.path().join("shims/engine");
    let current = Arc::new(Mutex::new(fixture.worker.clone()));
    let (first, second, third) = (Source::new(), Source::new(), Source::new());
    let first = managed(&first, "long");
    let second = second.request(&["sleep", "300"]);
    let third = managed(&third, "short");
    let offline = Arc::new(AtomicBool::new(false));
    let queued_probes = Arc::new(AtomicUsize::new(0));
    let interrupted_probes = Arc::new(AtomicUsize::new(0));
    let route: Handler = {
        let current = current.clone();
        let (offline, queued_probes, interrupted_probes) = (
            offline.clone(),
            queued_probes.clone(),
            interrupted_probes.clone(),
        );
        let source = third.source.clone();
        Arc::new(move |request| {
            if request.path == "/health" && request.parameter("source") == source {
                queued_probes.fetch_add(1, Relaxed);
                if offline.load(Relaxed) {
                    interrupted_probes.fetch_add(1, Relaxed);
                    return Response {
                        hang_up: true,
                        ..Response::empty(500)
                    };
                }
            }
            let worker = current.lock().unwrap().clone();
            worker::handler(&worker)(request)
        })
    };
    let endpoint = Endpoint::new(route);
    let state = scratch();
    let coordinator = coordinator(
        &state.path().join("state"),
        vec![worker_config("worker", &endpoint.socket_text(), &[])],
    );
    let context = &coordinator.context;
    for request in [&first, &second] {
        block_on(coordinator.submit(context, request)).unwrap();
        wait(|| coordinator.store.get(&request.id), &["running"]);
    }
    wait_for("Docker client", || {
        let id = identity(&fixture, &first);
        fs::read_to_string(engine.join(format!("{id}.client")))
            .is_ok_and(|text| text.trim().parse::<i32>().is_ok())
    });
    let owned = identity(&fixture, &first);
    fs::write(engine.join("unrelated.running"), "").unwrap();
    let pid: i32 = fs::read_to_string(engine.join(format!("{owned}.client")))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    fs::write(engine.join("unreachable"), "").unwrap();
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(pid).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    assert!(engine.join(format!("{owned}.running")).exists());

    block_on(coordinator.submit(context, &third)).unwrap();
    wait(|| coordinator.store.get(&third.id), &["queued"]);
    assert_eq!(
        fixture.prepare(&third).unwrap_err().message(),
        "worker busy"
    );
    wait_for("queued job polling the full worker", || {
        queued_probes.load(Relaxed) >= 2
    });
    offline.store(true, Relaxed);
    wait_for(
        "queued job retrying the worker after a lost connection",
        || {
            interrupted_probes.load(Relaxed) >= 3
                || coordinator.store.get(&third.id).unwrap().terminal()
        },
    );
    assert_eq!(coordinator.store.get(&third.id).unwrap().state, "queued");

    // Lose the supervisor too, then restart worker state with the daemon
    // unreachable. A different daemon must not be accepted as proof.
    let stopped = backend::stop_execution(context, &fixture.store, &first.id, &fixture.search);
    assert!(stopped.result.is_ok(), "{}", stopped.text());
    let mut restarted = Worker::new(
        fixture.store.clone(),
        fixture.cache.clone(),
        BINARY.into(),
        2,
    );
    restarted.search = fixture.search.clone();
    restarted.rsync = fixture.rsync.clone();
    restarted
        .enable_docker(context, fixture.dir.path().join("docker.sock"))
        .unwrap();
    let restarted = Arc::new(restarted);
    *current.lock().unwrap() = restarted.clone();
    offline.store(false, Relaxed);
    assert_eq!(restarted.health(context, "", &[]).unwrap().busy, 2);
    wait_for("pending Docker cleanup", || {
        restarted
            .status(context, &first.id)
            .unwrap()
            .error
            .contains("cleanup pending")
    });

    fs::write(engine.join("daemon"), "replacement").unwrap();
    fs::remove_file(engine.join("unreachable")).unwrap();
    wait_for("engine identity mismatch", || {
        restarted
            .status(context, &first.id)
            .unwrap()
            .error
            .contains("different engine")
    });
    assert_eq!(restarted.health(context, "", &[]).unwrap().busy, 2);
    assert_eq!(coordinator.store.get(&third.id).unwrap().state, "queued");
    assert!(engine.join(format!("{owned}.running")).exists());

    fs::write(engine.join("daemon"), "original").unwrap();
    fs::write(engine.join("lose-remove"), "").unwrap();
    wait(|| coordinator.store.get(&first.id), &["lost"]);
    let completed = wait(|| coordinator.store.get(&third.id), &["failed"]);
    assert_eq!(completed.exit_code, 23);
    assert!(completed.timings.execution_ms.is_some());
    assert_eq!(
        fs::read(coordinator.store.path(&third.id, "stdout")).unwrap(),
        b"stdout\xff"
    );
    assert_eq!(
        fs::read(coordinator.store.path(&third.id, "stderr")).unwrap(),
        b"stderr\xfe"
    );
    assert!(!engine.join(format!("{owned}.running")).exists());
    assert!(engine.join("unrelated.running").exists());
}

#[test]
fn docker_cancel_and_ambiguous_create_require_cleanup() {
    if !native_manager() {
        return;
    }
    let fixture = test_worker_with(1, setup);
    let engine = fixture.dir.path().join("shims/engine");
    let source = Source::new();
    let context = Context::background();
    let request = managed(&source, "long");
    fixture.prepare(&request).unwrap();
    fixture.start(&context, &request.id).unwrap();
    wait(|| fixture.status(&context, &request.id), &["running"]);
    wait_for("running container", || {
        let id = identity(&fixture, &request);
        engine.join(format!("{id}.running")).exists()
    });
    let owned = identity(&fixture, &request);
    fs::write(engine.join("unreachable"), "").unwrap();
    let error = fixture.cancel(&context, &request.id).unwrap_err();
    assert!(error.message().contains("cleanup pending"));
    assert_eq!(fixture.store.get(&request.id).unwrap().state, "canceling");
    assert_eq!(fixture.health(&context, "", &[]).unwrap().busy, 1);
    assert!(engine.join(format!("{owned}.running")).exists());
    fs::remove_file(engine.join("unreachable")).unwrap();
    wait(|| fixture.status(&context, &request.id), &["canceled"]);
    assert!(!engine.join(format!("{owned}.running")).exists());

    fs::write(engine.join("lose-create"), "").unwrap();
    let request = managed(&source, "long");
    fixture.prepare(&request).unwrap();
    fixture.start(&context, &request.id).unwrap();
    let failed = wait(|| fixture.status(&context, &request.id), &["failed"]);
    assert_eq!(failed.exit_code, 125);
    assert!(failed.error.contains("Docker create"));
    assert!(identity(&fixture, &request).is_empty());
    assert!(!fs::read_dir(engine).unwrap().flatten().any(|entry| {
        entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "created")
    }));
}
