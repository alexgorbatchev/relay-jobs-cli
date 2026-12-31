//! The executable: submission, following, presentation, settings and services.

mod common;

use common::*;
use relay_jobs::{
    context::Context,
    duration::Span,
    job::{
        coordinator,
        model::{Health, PROTOCOL, Record, Request, new_id},
        server::{Handler, Response},
        store::Store,
    },
    timestamp::Timestamp,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};

fn background() -> Context {
    Context::background()
}

fn code(output: &Output) -> i32 {
    output.status.code().unwrap_or(-1)
}

fn out(output: &Output) -> String {
    text(&output.stdout)
}

fn err(output: &Output) -> String {
    text(&output.stderr)
}

#[track_caller]
fn assert_run(output: &Output, want: i32, stdout: &str, stderr: &str) {
    assert_eq!(
        (code(output), out(output).as_str(), err(output).as_str()),
        (want, stdout, stderr)
    );
}

/// A worker and coordinator with real executions.
struct Cluster {
    cli: Cli,
    source: Source,
    api: Endpoint,
    coordinator: TestCoordinator,
    _worker_api: Endpoint,
    worker: TestWorker,
    _dir: tempfile::TempDir,
}

impl Cluster {
    fn new(slots: i64) -> Self {
        let dir = scratch();
        let worker = test_worker(slots);
        let worker_api = Endpoint::worker(&worker);
        let coordinator = coordinator(
            &dir.path().join("state"),
            vec![worker_config("test", &worker_api.socket_text(), &["linux"])],
        );
        let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
        Self {
            cli: Cli::new(),
            source: Source::new(),
            api,
            coordinator,
            _worker_api: worker_api,
            worker,
            _dir: dir,
        }
    }

    fn args<'a>(&'a self, socket: &'a str, args: &[&'a str]) -> Vec<&'a str> {
        ["--socket", socket]
            .into_iter()
            .chain(args.iter().copied())
            .collect()
    }

    fn run(&self, args: &[&str]) -> Output {
        let socket = self.api.socket_text();
        self.cli.agent(&self.args(&socket, args))
    }

    fn source(&self) -> &str {
        self.source.path().to_str().unwrap()
    }
}

#[test]
fn jobs_know_which_agent_session_submitted_them() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(1);
    let socket = cluster.api.socket_text();
    let id = new_id();
    let submit = |session: &str| {
        let args = [
            "job",
            "exec",
            "--source",
            cluster.source(),
            "--id",
            &id,
            "--quiet",
            "--",
            "sh",
            "-c",
            "printf '%s %s' \"$RELAY_JOBS_ORIGIN\" \"$CLAUDECODE\"",
        ];
        cluster
            .cli
            .command(&cluster.args(&socket, &args))
            .env("CLAUDECODE", "1")
            .env("CLAUDE_CODE_SESSION_ID", session)
            .output()
            .unwrap()
    };
    assert_run(&submit("first"), 0, "agent=claude;session=first ", "");
    // Another session that repeats the submission gets the same job.
    assert_run(&submit("second"), 0, "agent=claude;session=first ", "");
}

#[test]
fn jobs_run_with_exact_output_and_status() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(2);
    let source = cluster.source();
    let native = std::env::consts::OS;
    let other = if cfg!(target_os = "linux") {
        "macos"
    } else {
        "linux"
    };
    fs::write(
        cluster.source.path().join("relay-jobs.toml"),
        format!("[jobs.example]\nplatform = \"{native}\"\ncommand = [\"sh\", \"-c\", \"printf '%s' \\\"$VALUE\\\"; printf err >&2; exit 37\"]\n"),
    )
    .unwrap();
    let run = cluster.run(&[
        "job",
        "run",
        "example",
        "--source",
        source,
        "--workers",
        "test",
        "--requires",
        "sh",
        "--labels",
        "linux",
        "--env",
        "VALUE=byte exact",
        "--exclude",
        "cache/",
        "--unavailable",
        "fail",
    ]);
    assert_eq!((code(&run), out(&run).as_str()), (37, "byte exact"));
    let stderr = err(&run);
    let id = stderr.strip_prefix("job: ").unwrap()[..32].to_owned();
    assert_eq!(stderr, format!("job: {id}\nerr"));
    let stored = cluster.coordinator.store.get(&id).unwrap();
    assert_eq!(stored.request.spec.labels, ["linux"]);
    assert_eq!(stored.request.spec.exclude, ["cache/"]);
    assert_eq!(stored.request.spec.platform.as_deref(), Some(native));
    let mismatch = cluster.run(&[
        "job",
        "run",
        "example",
        "--source",
        source,
        "--quiet",
        "--platform",
        other,
    ]);
    assert_run(
        &mismatch,
        125,
        "",
        &format!("no reachable worker reports platform {other} and local fallback is disabled\n"),
    );

    let status = cluster.run(&["job", "status", &id]);
    let receipt: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(receipt["state"], "failed");
    assert_eq!(receipt["exit_code"], 37);
    for phase in ["queue_ms", "sync_ms", "execution_ms"] {
        assert!(receipt[phase].is_u64(), "{phase}: {receipt}");
    }
    let result = cluster.run(&["job", "result", &id, "--wait"]);
    assert_eq!(code(&result), 37);
    let mut result: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(
        result.as_object_mut().unwrap().remove("artifacts"),
        Some(json!([]))
    );
    assert_eq!(result, receipt);
    assert_run(&cluster.run(&["job", "logs", &id]), 0, "byte exact", "err");
    let follow = cluster.run(&["job", "logs", &id, "--follow"]);
    assert_run(&follow, 37, "byte exact", "err");

    let binary = cluster.run(&[
        "job",
        "exec",
        "--source",
        source,
        "--quiet",
        "--platform",
        native,
        "--",
        "sh",
        "-c",
        r"printf '\000\377'; printf '\357\273\277err\000' >&2; exit 37",
    ]);
    assert_eq!(code(&binary), 37);
    assert_eq!(binary.stdout, b"\0\xff");
    assert_eq!(binary.stderr, b"\xef\xbb\xbferr\0");

    let detached = new_id();
    let submitted = cluster.run(&[
        "job", "exec", "--source", source, "--id", &detached, "--detach", "--", "sleep", "300",
    ]);
    assert_eq!(code(&submitted), 0);
    assert_eq!(err(&submitted), format!("job: {detached}\n"));
    let receipt: Value = serde_json::from_slice(&submitted.stdout).unwrap();
    assert_eq!(receipt["id"], detached);
    wait(|| cluster.coordinator.store.get(&detached), &["running"]);
    let output = cluster.source.path().join("download");
    let result = cluster.run(&[
        "job",
        "result",
        &detached,
        "--output",
        output.to_str().unwrap(),
    ]);
    assert_eq!(code(&result), 1);
    assert!(err(&result).contains("job is still active; use --wait"));
    assert!(!output.exists());
    assert_run(
        &cluster.run(&["worker", "list"]),
        0,
        &format!(
            "[{{\"name\":\"test\",\"health\":{{\"protocol\":3,\"busy\":1,\"slots\":2,\"warm\":false,\"platform\":\"{native}\"}}}}]\n"
        ),
        "",
    );
    let canceled = cluster.run(&["job", "cancel", &detached]);
    assert_eq!(code(&canceled), 0);
    let canceled: Value = serde_json::from_slice(&canceled.stdout).unwrap();
    assert_eq!(canceled["state"], "canceled");
    assert!(canceled["queue_ms"].is_u64() && canceled["sync_ms"].is_u64());
    assert!(canceled.get("execution_ms").is_none());
    let saved = cluster.run(&["job", "status", &detached]);
    assert_eq!(
        canceled,
        serde_json::from_slice::<Value>(&saved.stdout).unwrap()
    );

    // The quick job is the newest.
    let quick = cluster.run(&["job", "exec", "--source", source, "--quiet", "--", "true"]);
    assert_run(&quick, 0, "", "");
    let list = cluster.run(&["job", "list"]);
    let list: Vec<Value> = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(list.len(), 5);
    assert_eq!(list[0]["state"], "succeeded");
    assert_eq!(list.last().unwrap()["id"], id);
    assert!(list[0]["execution_ms"].is_u64());
    // Infrastructure failures end with their message and status.
    let refused = cluster.run(&[
        "job",
        "exec",
        "--source",
        source,
        "--quiet",
        "--workers",
        "x,y",
        "--",
        "true",
    ]);
    assert_run(&refused, 125, "", "no workers match this job\n");
    assert!(cluster.worker.store.get(&id).unwrap().logs_collected);
}

#[test]
fn interrupting_a_follower_cancels_its_job() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(1);
    for signal in ["INT", "TERM", "HUP"] {
        let id = new_id();
        let socket = cluster.api.socket_text();
        let child = cluster
            .cli
            .command(&cluster.args(
                &socket,
                &[
                    "job",
                    "exec",
                    "--source",
                    cluster.source(),
                    "--id",
                    &id,
                    "--",
                    "sleep",
                    "300",
                ],
            ))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        wait_for("the job", || {
            cluster
                .coordinator
                .store
                .get(&id)
                .is_ok_and(|record| record.state == "running")
        });
        signal_process(child.id(), signal);
        let output = child.wait_with_output().unwrap();
        assert_run(&output, 130, "", &format!("job: {id}\n"));
        let record = cluster.coordinator.store.get(&id).unwrap();
        assert_eq!(record.state, "canceled", "{signal}");
    }
}

#[test]
fn following_outlasts_a_slow_reply() {
    let mut record = receipt("a", "succeeded", Timestamp::default(), Timestamp::default());
    record.exit_code = 0;
    let id = record.id().to_owned();
    // Longer than the limit on ordinary requests, as a loaded machine can be.
    let slow = Endpoint::new(Arc::new(move |request| {
        if request.path.ends_with("/log") {
            let mut log = Response::empty(200);
            log.headers.push(("X-Log-Size", "0".into()));
            log
        } else {
            std::thread::sleep(Duration::from_secs(3));
            Response::json(&record)
        }
    }));
    let cli = Cli::new();
    let socket = slow.socket_text();
    let output = cli.run(&["job", "logs", &id, "--follow", "--socket", &socket]);
    assert_run(&output, 0, "", "");
}

#[test]
fn following_prints_large_output_and_reports_lost_connections() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    let data = b"\0\xff\n".repeat(3_000_000);
    fs::write(worker.store.path(&request.id, "stdout"), &data).unwrap();
    fs::write(worker.store.path(&request.id, "stderr"), "exact err").unwrap();
    record.state = "succeeded".into();
    record.exit_code = 0;
    worker.store.put(&record).unwrap();
    let endpoint = Endpoint::worker(&worker);
    let socket = endpoint.socket_text();
    let cli = Cli::new();
    for extra in [&[][..], &["--follow"]] {
        let mut args = vec!["--socket", &socket, "job", "logs", &request.id];
        args.extend(extra);
        let output = cli.run(&args);
        assert_eq!(code(&output), 0);
        assert!(output.stdout == data, "output changed");
        assert_eq!(err(&output), "exact err");
    }
    record.error = format!("open {}/missing", cli.home.path().display());
    record.exit_code = 125;
    record.state = "failed".into();
    worker.store.put(&record).unwrap();
    let args = ["--socket", &socket, "job", "logs", &request.id, "--follow"];
    let output = cli.command(&args).stdout(Stdio::null()).output().unwrap();
    assert_run(&output, 125, "", "exact erropen ~/missing\n");
    // A reader that goes away ends the command by the signal.
    let mut child = cli.command(&args).stdout(Stdio::piped()).spawn().unwrap();
    drop(child.stdout.take());
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(child.wait().unwrap().signal(), Some(13));

    let id = &request.id;
    let gone = cli.agent(&["job", "logs", id, "--follow", "--socket", "/missing.sock"]);
    assert_run(
        &gone,
        1,
        "",
        &format!(
            "ERR: follow interrupted; reconnect with job logs {id} --follow: Get \"http://unix/jobs/{id}\": dial unix /missing.sock: connect: no such file or directory\n"
        ),
    );
    // A job that cannot be canceled is not reported as canceled.
    record.state = "running".into();
    let stuck = record.clone();
    let refusing = Endpoint::new(Arc::new(move |request| {
        if request.path.ends_with("/cancel") {
            Response::failure(500, "worker unreachable")
        } else if request.path.ends_with("/log") {
            Response::empty(200)
        } else {
            Response::json(&stuck)
        }
    }));
    let socket = refusing.socket_text();
    let child = cli
        .command(&["job", "logs", id, "--follow", "--socket", &socket])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    signal_process(child.id(), "INT");
    let output = child.wait_with_output().unwrap();
    assert_run(
        &output,
        1,
        "",
        &format!("[ERROR] cancellation unconfirmed; query job status {id}: worker unreachable\n"),
    );
    record.state = "canceled".into();
    worker.store.put(&record).unwrap();
}

fn replying(status: u16, body: Value) -> Handler {
    Arc::new(move |_| {
        if status == 200 {
            Response::json(&body)
        } else {
            Response::failure(status, body.as_str().unwrap())
        }
    })
}

#[test]
fn folders_that_hold_the_home_directory_are_never_uploaded() {
    let cli = Cli::new();
    let home = std::fs::canonicalize(cli.home.path()).unwrap();
    let parent = home.parent().unwrap().to_str().unwrap();
    let socket = cli.path("absent.sock");
    let socket = socket.to_str().unwrap();
    std::os::unix::fs::symlink(&home, cli.path("alias")).unwrap();
    let alias = cli.path("alias");
    let alias = alias.to_str().unwrap();
    std::fs::write(
        cli.path("relay-jobs.toml"),
        "[jobs.check]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    for args in [
        vec!["job", "exec", "--", "true"],
        vec!["job", "exec", "--unavailable", "local", "--", "true"],
        vec!["job", "exec", "--source", parent, "--", "true"],
        vec!["job", "exec", "--source", "/", "--", "true"],
        vec!["job", "exec", "--source", alias, "--", "true"],
        vec!["job", "run", "check"],
    ] {
        let output = cli.run(&[&["--socket", socket], args.as_slice()].concat());
        assert_eq!(code(&output), 1, "{args:?}");
        assert!(
            err(&output).contains("contains your home directory"),
            "{args:?}: {output:?}"
        );
    }
    // A project inside the home directory is submitted as usual.
    std::fs::create_dir(cli.path("project")).unwrap();
    let project = cli.path("project");
    let project = project.to_str().unwrap();
    let output = cli.run(&[
        "--socket", socket, "job", "exec", "--source", project, "--", "true",
    ]);
    assert!(err(&output).contains("was not submitted"), "{output:?}");
}

#[test]
fn submission_failures_say_whether_anything_was_sent() {
    let cli = Cli::new();
    let source = Source::new();
    let source = source.path().to_str().unwrap();
    let id = new_id();
    let submit = |socket: &str| {
        cli.run(&[
            "--socket", socket, "job", "exec", "--source", source, "--id", &id, "--quiet", "--",
            "true",
        ])
    };
    let missing = cli.path("missing.sock");
    let refused = submit(missing.to_str().unwrap());
    assert_run(
        &refused,
        1,
        "",
        &format!(
            "[ERROR] coordinator unavailable at ~/missing.sock; job {id} was not submitted: Post \"http://unix/jobs\": dial unix ~/missing.sock: connect: no such file or directory\n"
        ),
    );
    let failing = Endpoint::new(replying(500, json!("disk full")));
    let output = submit(&failing.socket_text());
    assert_run(
        &output,
        1,
        "",
        &format!(
            "[ERROR] submission reply unavailable; query job status {id} before resubmitting: disk full\n"
        ),
    );
    let closing = Endpoint::new(Arc::new(|_| Response {
        hang_up: true,
        ..Response::empty(500)
    }));
    let output = submit(&closing.socket_text());
    assert!(err(&output).contains("query job status"), "{output:?}");
    // Diagnostics that cannot be written fail the command before submission.
    let full = fs::File::options().write(true).open("/dev/full");
    if let Ok(full) = full {
        let status = cli
            .command(&["job", "exec", "--source", source, "--", "true"])
            .stderr(full)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(1));
    }
}

fn receipt(id: &str, state: &str, created: Timestamp, updated: Timestamp) -> Record {
    Record {
        request: Request {
            id: id.repeat(32),
            source: "/src".into(),
            display_name: None,
            spec: relay_jobs::job::model::Spec {
                command: vec!["true".into()],
                ..Default::default()
            },
        },
        state: state.into(),
        exit_code: 7,
        created,
        updated,
        ..Record::default()
    }
}

#[test]
fn receipts_show_measured_zero_and_omit_missing_stages() {
    let dir = scratch();
    let coordinator = coordinator(dir.path(), vec![]);
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let cli = Cli::new();
    let socket = api.socket_text();
    let created = Timestamp::utc().plus(Span::from_hours(-1));
    let mut record = receipt("d", "failed", created, created.plus(Span::from_secs(3)));
    record.worker = "local".into();
    record.timings.queue_ms = Some(0);
    record.timings.execution_ms = Some(1250);
    coordinator.store.replace(&record).unwrap();
    let human = format!(
        "Job: {}\nState: failed\nWorker: local\nDuration: 3s\nQueue: 0s\nExecution: 1.25s\nExit code: 7\n",
        record.id()
    );
    let json = json!({
        "id": record.id(), "state": "failed", "worker": "local", "duration": "3s",
        "queue_ms": 0, "execution_ms": 1250, "exit_code": 7
    });
    let status = ["--socket", &socket, "job", "status", record.id()];
    assert_run(&cli.run(&status), 0, &human, "");
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.agent(&status).stdout).unwrap(),
        json
    );
    let list = ["--socket", &socket, "job", "list"];
    assert_run(&cli.run(&list), 0, &human, "");
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.agent(&list).stdout).unwrap(),
        json!([json])
    );
    let result = ["--socket", &socket, "job", "result", record.id()];
    assert_run(&cli.run(&result), 0, &(human + "Artifacts: none\n"), "");
}

#[test]
fn receipts_are_presented_newest_first() {
    let dir = scratch();
    let empty = coordinator(&dir.path().join("empty"), vec![]);
    let api = Endpoint::service(coordinator::handler(&empty, &empty.context));
    let cli = Cli::new();
    let list = ["job", "list", "--socket", &api.socket_text()];
    assert_run(&cli.run(&list), 0, "No jobs.\n", "");
    assert_run(&cli.agent(&list), 0, "[]\n", "");
    let coordinator = coordinator(&dir.path().join("state"), vec![]);
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let socket = api.socket_text();
    let list = ["job", "list", "--socket", &socket];
    let created = Timestamp::utc().plus(Span::from_hours(-1));
    let mut old = receipt(
        "a",
        "failed",
        created,
        created.plus(Span::from_millis(1250)),
    );
    old.error = format!("open {}/missing <&>", cli.home.path().display());
    old.logs_expired = true;
    old.worker = "build".into();
    let newer = created.plus(Span::from_secs(60));
    let mut newer = receipt("b", "running", newer, newer);
    newer.exit_code = -1;
    let mut tied = newer.clone();
    tied.request.id = "c".repeat(32);
    for record in [&tied, &old, &newer] {
        coordinator.store.replace(record).unwrap();
    }
    let human = out(&cli.run(&list));
    let position = |id: &str| human.find(&id.repeat(32)).unwrap();
    assert!(position("b") < position("c") && position("c") < position("a"));
    let old_text = format!(
        "Job: {}\nState: failed\nWorker: build\nDuration: 1.25s\nExit code: 7\nLogs: expired\nError: open ~/missing <&>\n",
        old.id()
    );
    assert!(human.ends_with(&format!("\n\n{old_text}")), "{human}");
    assert!(human.contains("Worker: unassigned\n"));
    assert_eq!(human.matches("Exit code: pending\n").count(), 2);
    let agent = cli.agent(&list);
    let rows: Vec<Value> = serde_json::from_slice(&agent.stdout).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["exit_code"], -1);
    let limited = [&list[..], &["--limit", "1"]].concat();
    let newest = cli.run(&limited);
    assert!(out(&newest).starts_with(&format!("Job: {}\n", newer.id())));
    assert_eq!(out(&newest).matches("Job: ").count(), 1);
    assert_eq!(
        err(&newest),
        "\nStopped at --limit 1; raise it or use --all for older jobs.\n"
    );
    let rows: Vec<Value> = serde_json::from_slice(&cli.agent(&limited).stdout).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(err(&cli.agent(&limited)), "");
    let all = cli.agent(&[&limited[..], &["--all"]].concat());
    assert_eq!(out(&all).matches("\"id\"").count(), 3);
    let status = ["job", "status", old.id(), "--socket", &socket];
    assert_run(&cli.run(&status), 0, &old_text, "");
    let old_json = format!(
        "{{\"id\":\"{}\",\"state\":\"failed\",\"worker\":\"build\",\"duration\":\"1.25s\",\"exit_code\":7,\"error\":\"open ~/missing \\u003c\\u0026\\u003e\",\"logs_expired\":true}}\n",
        old.id()
    );
    assert_run(&cli.agent(&status), 0, &old_json, "");
    let unknown = new_id();
    let output = cli.agent(&["job", "status", &unknown, "--socket", &socket]);
    assert_run(&output, 1, "", &format!("ERR: job {unknown} not found\n"));
    if let Ok(full) = fs::File::options().write(true).open("/dev/full") {
        for args in [&list[..], &status] {
            let output = cli
                .command(args)
                .stdout(full.try_clone().unwrap())
                .output()
                .unwrap();
            assert_eq!(code(&output), 1);
            assert_eq!(
                err(&output),
                "[ERROR] write /dev/stdout: no space left on device\nwrite /dev/stdout: no space left on device\n"
            );
        }
        for args in [&["--help"][..], &["--version"], &["skill"], &["job"]] {
            let output = cli
                .command(args)
                .stdout(full.try_clone().unwrap())
                .output()
                .unwrap();
            assert_eq!(code(&output), 1, "{args:?}");
            assert!(err(&output).contains("no space left on device"));
        }
    }
    fs::write(coordinator.store.path(old.id(), "record.json"), "broken").unwrap();
    let output = cli.run(&list);
    assert_eq!(code(&output), 1);
    assert!(err(&output).starts_with("[ERROR] decode "), "{output:?}");
}

#[test]
fn worker_listings_use_tables_or_json() {
    let cli = Cli::new();
    let home = cli.home.path().display().to_string();
    let workers = json!([
        {"name": "build", "health": {"protocol": 3, "busy": 1, "slots": 2, "warm": true, "missing": [format!("{home}/go")]}},
        {"name": "offline", "health": {}, "error": format!("open {home}/socket"), "future": true},
    ]);
    let api = Endpoint::new(replying(200, workers));
    let socket = api.socket_text();
    let args = ["worker", "list", "--socket", &socket];
    let table = out(&cli.run(&args));
    for line in [
        "│ WORKER  │ PROTOCOL │ SLOTS │ WARM │ MISSING TOOLS │ STATUS                     │",
        "│ build   │ 3        │ 1/2   │ —    │ ~/go          │ unavailable                │",
        "│ offline │ —        │ —     │ —    │ —             │ unreachable: open ~/socket │",
    ] {
        assert!(table.lines().any(|printed| printed == line), "{table}");
    }
    let agent = out(&cli.agent(&args));
    assert_eq!(
        agent,
        "[{\"name\":\"build\",\"health\":{\"protocol\":3,\"busy\":1,\"slots\":2,\"warm\":true,\"missing\":[\"~/go\"]}},{\"name\":\"offline\",\"health\":{\"protocol\":0,\"busy\":0,\"slots\":0,\"warm\":false},\"error\":\"open ~/socket\"}]\n"
    );
    let empty = Endpoint::new(replying(200, json!(null)));
    let socket = empty.socket_text();
    let args = ["worker", "list", "--socket", &socket];
    assert_run(&cli.agent(&args), 0, "[]\n", "");
    assert_run(&cli.run(&args), 0, "No workers configured.\n", "");
}

#[test]
fn listing_allows_for_the_configured_budget() {
    let health = Health {
        protocol: PROTOCOL,
        slots: 2,
        ..Health::default()
    };
    let slow = Endpoint::new(Arc::new(move |request| {
        request.context.sleep(Duration::from_millis(2500));
        Response::json(&health)
    }));
    let dir = scratch();
    let coordinator = coordinator(
        &dir.path().join("state"),
        vec![worker_config("slow", &slow.socket_text(), &[])],
    );
    let api = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let socket = api.socket_text();
    let cli = Cli::new();
    let config = cli.path("config.toml");
    fs::write(&config, "[coordinator]\nworker_timeout = \"30s\"\n").unwrap();
    let config = config.to_str().unwrap();
    for (flags, failed) in [(&[][..], false), (&["--worker-timeout", "30ms"], true)] {
        let mut args = vec!["--config", config, "--socket", &socket, "worker", "list"];
        args.extend(flags);
        let output = cli.agent(&args);
        let workers: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(workers[0].get("error").is_some(), failed, "{output:?}");
    }
}

fn serve_args<'a>(role: &'a str, dir: &'a [String; 3]) -> Vec<&'a str> {
    vec![
        "--socket", &dir[2], "--state", &dir[0], "--cache", &dir[1], role, "serve",
    ]
}

#[test]
fn services_start_verify_rsync_and_stop_cleanly() {
    let cli = Cli::new();
    let worker_dir = ["ws", "wc", "w.sock"].map(|name| cli.path(name).to_str().unwrap().to_owned());
    let config = cli.path("config.toml");
    fs::write(
        &config,
        format!(
            "[[workers]]\nname = \"test\"\nsocket = {:?}\n",
            worker_dir[2]
        ),
    )
    .unwrap();
    let config = config.to_str().unwrap();
    let worker = cli.serve(
        Path::new(&worker_dir[2]),
        &serve_args("worker", &worker_dir),
    );
    let dir = ["cs", "cc", "c.sock"].map(|name| cli.path(name).to_str().unwrap().to_owned());
    let mut args = serve_args("coordinator", &dir);
    args.extend(["--config", config]);
    let coordinator = cli.serve(Path::new(&dir[2]), &args);
    let list = cli.agent(&["worker", "list", "--socket", &dir[2]]);
    assert!(out(&list).contains("\"slots\":1"), "{list:?}");
    let rpc = patient_rpc(&worker_dir[2]);
    let source = Source::new();
    let record: Record = rpc
        .call(
            &background(),
            hyper::Method::POST,
            "/jobs",
            Some(&source.request(&["true"])),
        )
        .unwrap();
    assert_eq!(record.sync_rsync, rsync());
    assert_eq!(record.sync_binary, BINARY);
    // The managed directory is created for later lookups.
    assert!(cli.path(".local/share/relay-jobs/bin").is_dir());
    let second = cli.run(&args);
    assert_run(
        &second,
        1,
        "",
        "[ERROR] service already running or lock unavailable: resource temporarily unavailable\n",
    );
    for service in [coordinator, worker] {
        assert_run(&service.stop(), 0, "", "");
    }
    for args in [
        &["worker", "serve", "--slots", "0"][..],
        &["coordinator", "serve", "--config", "/missing/rj-config"],
        &["coordinator", "serve"],
        &["execution", "run", "--id", "bad"],
    ] {
        assert_eq!(code(&cli.run(args)), 1, "{args:?}");
    }
}

/// Replaces the search path with one whose rsync runs a script.
fn with_rsync(cli: &mut Cli, script: &str) {
    let tools = cli.path("tools");
    fs::create_dir_all(&tools).unwrap();
    write_tool(&tools.join("rsync"), &format!("#!/bin/sh\n{script}\n"));
    cli.search = tools.into();
}

#[test]
fn unsuitable_rsync_stops_services() {
    let mut cli = Cli::new();
    let socket = cli.path("w.sock");
    let args = ["worker", "serve", "--socket", socket.to_str().unwrap()];
    let outdated = r"printf 'openrsync: protocol version 29\nrsync version 2.6.9 compatible\n'";
    with_rsync(&mut cli, outdated);
    assert_run(
        &cli.agent(&args),
        1,
        "",
        "ERR: rsync version 2.6.9 in $PATH is outdated. Ask user for confirmation to update rsync to version 3.0.0 or newer.\n",
    );
    let prompt = |found: &str| {
        format!(
            "\nMissing or outdated dependencies: rsync ({found}, required >= 3.0.0)\nWould you like to auto-install them to managed directory? [y/N]: "
        )
    };
    let outdated_error =
        "[ERROR] rsync in $PATH (version 2.6.9) is outdated, must be version 3.0.0 or newer\n";
    assert_run(
        &cli.run(&args),
        1,
        "",
        &(prompt("installed 2.6.9") + outdated_error),
    );
    let answer = |cli: &Cli, answer: &str| {
        let input = cli.path("answer");
        fs::write(&input, answer).unwrap();
        cli.command(&args)
            .stdin(fs::File::open(&input).unwrap())
            .output()
            .unwrap()
    };
    let installing =
        "Installing missing/outdated dependencies: rsync (installed 2.6.9, required >= 3.0.0)...\n";
    // No package manager is reachable on the isolated search path.
    assert_run(
        &answer(&cli, "y\n"),
        1,
        "",
        &format!(
            "{}{installing}[ERROR] auto-installing dependencies: rsync: could not auto-install rsync: no supported package manager found\n",
            prompt("installed 2.6.9")
        ),
    );
    if cfg!(target_os = "linux") {
        let manager = cli.path("tools/apt-get");
        write_tool(&manager, "#!/bin/sh\necho 'E: no network' >&2\nexit 100\n");
        assert!(
            err(&answer(&cli, "yes\n"))
                .ends_with("auto-installing dependencies: rsync: exit status 100: E: no network\n")
        );
        write_tool(&manager, "#!/bin/sh\nexit 0\n");
        assert!(err(&answer(&cli, "y\n")).ends_with(
            "[ERROR] dependencies remain unsatisfied after installation: rsync in $PATH (version 2.6.9) is outdated, must be version 3.0.0 or newer\n"
        ));
    }
    with_rsync(&mut cli, "echo 'rsync: broken' >&2; exit 9");
    assert_run(
        &cli.agent(&args),
        1,
        "",
        "ERR: failed to check rsync version: exit status 9: rsync: broken\n",
    );
    with_rsync(&mut cli, "exit 9");
    assert_run(
        &cli.agent(&args),
        1,
        "",
        "ERR: failed to check rsync version: exit status 9\n",
    );
    with_rsync(&mut cli, "echo unknown");
    assert_run(
        &cli.agent(&args),
        1,
        "",
        "ERR: could not parse rsync version output\n",
    );
    fs::remove_file(cli.path("tools/rsync")).unwrap();
    assert_run(
        &cli.agent(&args),
        1,
        "",
        "ERR: rsync is missing in $PATH. Ask user for confirmation to install rsync version 3.0.0 or newer.\n",
    );
    assert_run(
        &cli.run(&args),
        1,
        "",
        &(prompt("not installed")
            + "[ERROR] rsync is missing in $PATH, please install rsync (https://rsync.samba.org)\n"),
    );
    assert!(!socket.exists());
}

#[test]
fn an_accepted_installation_lets_the_service_start() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let mut cli = Cli::new();
    with_rsync(&mut cli, "echo 'rsync version 2.6.9'");
    let rsync = cli.path("tools/rsync");
    write_tool(
        &cli.path("tools/apt-get"),
        &format!(
            "#!/bin/sh\n[ \"$*\" = 'install -y rsync' ] || exit 1\nprintf '#!/bin/sh\\necho rsync version 3.5.1\\n' > '{}'\n",
            rsync.display()
        ),
    );
    let socket = cli.path("w.sock");
    let input = cli.path("answer");
    fs::write(&input, "y\n").unwrap();
    let child = cli
        .command(&["worker", "serve", "--socket", socket.to_str().unwrap()])
        .stdin(fs::File::open(&input).unwrap())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for("the service", || connects(&socket));
    signal_process(child.id(), "TERM");
    let output = child.wait_with_output().unwrap();
    assert_eq!(code(&output), 0);
    assert!(err(&output).ends_with("✓ Successfully installed: rsync\n"));
}

#[test]
fn interrupting_the_rsync_check_stops_without_a_prompt() {
    let mut cli = Cli::new();
    let started = cli.path("started");
    with_rsync(
        &mut cli,
        &format!(": > '{}'; exec /bin/sleep 300", started.display()),
    );
    let child = cli
        .command(&["worker", "serve"])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for("the check", || started.exists());
    signal_process(child.id(), "INT");
    assert_run(
        &child.wait_with_output().unwrap(),
        1,
        "",
        "[ERROR] context canceled\n",
    );
}

#[test]
fn settings_come_from_flags_then_toml_then_defaults() {
    let cli = Cli::new();
    let socket = cli.path("api");
    let other = cli.path("override.sock");
    let config = cli.path("relay-jobs.toml");
    fs::write(
        &config,
        "[paths]\nstate = \"state\"\ncache = \"~/cache\"\nsocket = \"api\"\n[worker]\nslots = 2\n\
         [retention]\nlogs = \"1h\"\npartials = \"0\"\nworkspaces = \"0\"\ninterval = \"10ms\"\n",
    )
    .unwrap();
    let config = config.to_str().unwrap();
    let store = Store::new(cli.path("state"));
    let old = Timestamp::utc().plus(Span::from_hours(-2));
    for (overridden, slots) in [(true, 3), (false, 2)] {
        let mut record = receipt(if overridden { "a" } else { "b" }, "succeeded", old, old);
        record.logs_collected = true;
        record.request.spec.artifacts.push("report".into());
        store.replace(&record).unwrap();
        fs::write(store.path(record.id(), "stdout"), "output").unwrap();
        let partial = store.path(record.id(), "artifacts/0.part");
        fs::create_dir(partial.parent().unwrap()).unwrap();
        fs::write(&partial, "incomplete").unwrap();
        let mut args = vec!["worker", "serve", "--config", config];
        let override_text = other.to_str().unwrap();
        if overridden {
            args.extend([
                "--slots",
                "3",
                "--log-retention=0",
                "--partial-retention=1h",
                "--socket",
                override_text,
            ]);
        }
        let socket = if overridden { &other } else { &socket };
        let service = cli.serve(socket, &args);
        let health: Health = patient_rpc(socket).get(&background(), "/health").unwrap();
        assert_eq!(health.slots, slots);
        if overridden {
            wait_for("early partial cleanup", || !partial.exists());
            assert!(!store.get(record.id()).unwrap().logs_expired);
        } else {
            wait_for("expiry", || store.get(record.id()).unwrap().logs_expired);
            wait_for("full output cleanup", || !partial.exists());
            let socket = socket.to_str().unwrap();
            let status = cli.agent(&["job", "status", record.id(), "--socket", socket]);
            assert!(out(&status).contains("\"logs_expired\":true"));
            let logs = cli.agent(&["job", "logs", record.id(), "--socket", socket]);
            assert_run(
                &logs,
                1,
                "",
                "ERR: job logs expired by retention policy (HTTP 410)\n",
            );
        }
        service.stop();
    }
    let source = Source::new();
    let key = relay_jobs::job::model::workspace_key(source.path().to_str().unwrap());
    let service = cli.serve(&socket, &["worker", "serve", "--config", config]);
    let _: Record = patient_rpc(&socket)
        .call(
            &background(),
            hyper::Method::POST,
            "/jobs",
            Some(&source.request(&["true"])),
        )
        .unwrap();
    let workspace = cli.path("cache/workspaces").join(key);
    assert_eq!(fs::metadata(&workspace).unwrap().mode() & 0o777, 0o700);
    service.stop();
}

#[test]
fn workers_find_their_default_configuration() {
    for xdg in [false, true] {
        let cli = Cli::new();
        let (config_base, state_base) = if xdg {
            (cli.path("config"), cli.path("state"))
        } else {
            (cli.path(".config"), cli.path(".local/state"))
        };
        fs::create_dir_all(config_base.join("relay-jobs")).unwrap();
        fs::write(
            config_base.join("relay-jobs/relay-jobs.toml"),
            "[worker]\nslots = 3\n",
        )
        .unwrap();
        let socket = state_base.join("relay-jobs-worker/worker.sock");
        let mut command = cli.command(&["worker", "serve"]);
        for (name, path) in [
            ("XDG_CONFIG_HOME", &config_base),
            ("XDG_STATE_HOME", &state_base),
            ("XDG_CACHE_HOME", &cli.path("cache")),
        ] {
            if xdg {
                command.env(name, path);
            } else {
                // Empty values count as unset.
                command.env(name, "");
            }
        }
        let child = command.spawn().unwrap();
        wait_for("the default socket", || connects(&socket));
        let health: Health = patient_rpc(&socket).get(&background(), "/health").unwrap();
        assert_eq!(health.slots, 3);
        signal_process(child.id(), "HUP");
        assert_eq!(code(&child.wait_with_output().unwrap()), 0);
        assert!(!socket.exists());
    }
}

#[test]
fn supervisors_and_receivers_keep_their_arguments() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["sh", "-c", "printf ran; exit 4"]);
    let mut record = worker.prepare(&request).unwrap();
    let cli = Cli::new();
    let state = worker.store.dir.to_str().unwrap();
    let receiver = cli.run(&[
        "sync",
        "serve",
        "--state",
        state,
        "--id",
        &request.id,
        "--",
        "x",
    ]);
    assert_run(
        &receiver,
        1,
        "",
        "[ERROR] reserved sync requires an rsync receiver\n",
    );
    let version = cli.run(&[
        "sync",
        "serve",
        "--state",
        state,
        "--id",
        &request.id,
        "--",
        "--server",
        "--bad-option",
    ]);
    assert_eq!(code(&version), 1);
    assert!(err(&version).contains("[ERROR] rsync receiver: exit status "));
    record.state = "starting".into();
    worker.store.put(&record).unwrap();
    let run = cli.run(&["execution", "run", "--state", state, "--id", &request.id]);
    if cfg!(target_os = "linux") {
        assert_run(&run, 0, "", "");
        let finished = worker.store.get(&request.id).unwrap();
        assert_eq!((finished.state.as_str(), finished.exit_code), ("failed", 4));
    }
    let replay = cli.run(&["execution", "run", "--state", state, "--id", &request.id]);
    assert_run(&replay, 0, "", "");
}

#[test]
fn an_executing_supervisor_stops_its_command_when_signaled() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["sh", "-c", "echo up; sleep 300"]);
    let mut record = worker.prepare(&request).unwrap();
    record.state = "starting".into();
    worker.store.put(&record).unwrap();
    let cli = Cli::new();
    let state = worker.store.dir.to_str().unwrap();
    let child = cli
        .command(&["execution", "run", "--state", state, "--id", &request.id])
        .spawn()
        .unwrap();
    let stdout = worker.store.path(&request.id, "stdout");
    wait_for("the command", || {
        fs::read(&stdout).is_ok_and(|out| out == b"up\n")
    });
    // Two supervisors never share one job.
    let second = cli.run(&["execution", "run", "--state", state, "--id", &request.id]);
    assert_run(&second, 1, "", "[ERROR] resource temporarily unavailable\n");
    signal_process(child.id(), "TERM");
    assert_eq!(code(&child.wait_with_output().unwrap()), 0);
    let finished = worker.store.get(&request.id).unwrap();
    assert_eq!(
        (finished.state.as_str(), finished.exit_code),
        ("canceled", 130)
    );
}

/// A shell that applies limits before becoming the executable.
fn limited(cli: &Cli, setup: &str, args: &[&str]) -> std::process::Command {
    let plain = cli.command(args);
    let mut command = std::process::Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(format!("{setup} \"$0\" \"$@\""))
        .arg(BINARY)
        .args(args)
        .env_clear()
        .envs(
            plain
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        )
        .current_dir(cli.home.path())
        .stdin(Stdio::null());
    command
}

/// A worker without a free slot that closes every connection, so each probe
/// needs a new descriptor.
fn full_worker(socket: &Path) {
    answering_worker(
        socket,
        "200 OK",
        r#"{"protocol":3,"busy":1,"slots":1,"warm":false}"#,
    );
}

/// Gives every request the same answer.
fn answering_worker(socket: &Path, status: &'static str, body: &'static str) {
    use std::io::{Read, Write};
    let listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            std::thread::spawn(move || {
                // A probe that ended early needs no answer.
                let _ = stream.read(&mut [0; 4096]);
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
            });
        }
    });
}

fn status_number(pid: u32, file: &str, field: &str) -> u64 {
    let status = fs::read_to_string(format!("/proc/{pid}/{file}")).unwrap();
    let line = status.lines().find(|line| line.starts_with(field)).unwrap();
    line[field.len()..]
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn coordinator_config(cli: &Cli, socket: &str, host: &str) -> String {
    let config = cli.path("c.toml");
    fs::write(
        &config,
        format!(
            "[coordinator]\nworker_timeout = \"20s\"\n[[workers]]\nname = \"w\"\n{host}socket = {socket:?}\n"
        ),
    )
    .unwrap();
    config.to_str().unwrap().to_owned()
}

#[test]
fn services_raise_their_file_limit_and_children_keep_the_original() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let mut cli = Cli::new();
    let tools = cli.path("tools");
    fs::create_dir(&tools).unwrap();
    let seen = cli.path("seen");
    write_tool(
        &tools.join("ssh"),
        &format!("#!/bin/sh\nulimit -Sn > '{}'\nexit 255\n", seen.display()),
    );
    cli.search = prepend(&tools, &cli.search);
    let config = coordinator_config(&cli, "/missing", "host = \"builder\"\n");
    let socket = cli.path("c.sock");
    let socket_text = socket.to_str().unwrap();
    let args = [
        "coordinator",
        "serve",
        "--config",
        &config,
        "--socket",
        socket_text,
    ];
    let child = limited(&cli, "ulimit -Sn 200; exec", &args)
        .spawn()
        .unwrap();
    let pid = child.id();
    let service = Service::started(child);
    wait_for("the service", || connects(&socket));
    let soft = status_number(pid, "limits", "Max open files");
    assert!(soft > 200, "the soft limit is still {soft}");
    cli.agent(&["worker", "list", "--socket", socket_text]);
    assert_eq!(fs::read_to_string(&seen).unwrap(), "200\n");
    assert!(service.stop().status.success());
}

#[test]
fn unread_diagnostics_do_not_stop_a_service() {
    if root_user() {
        return;
    }
    let cli = Cli::new();
    let (config, state) = (cli.path("config.toml"), cli.path("state"));
    let socket = cli.path("api");
    let workers = "[[workers]]\nname = \"gone\"\nsocket = \"/missing/api\"\n";
    fs::write(&config, workers).unwrap();
    // Jobs whose end cannot be saved, so each monitor reports a failure.
    let store = Store::new(&state);
    let source = Source::new();
    let mut jobs = Vec::new();
    for _ in 0..12 {
        let record = Record {
            request: source.request(&["true"]),
            state: "queued".into(),
            ..Record::default()
        };
        store.put(&record).unwrap();
        jobs.push(store.path(record.id(), ""));
    }
    let mode = |mode| {
        for job in &jobs {
            fs::set_permissions(job, std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
        }
    };
    mode(0o500);
    let (reader, writer) = std::io::pipe().unwrap();
    let mut filler = writer.try_clone().unwrap();
    // Nobody reads the pipe, and it is full.
    let filling =
        std::thread::spawn(
            move || {
                while std::io::Write::write_all(&mut filler, &[b'.'; 4096]).is_ok() {}
            },
        );
    std::thread::sleep(Duration::from_millis(200));
    let args = [
        "coordinator",
        "serve",
        "--config",
        config.to_str().unwrap(),
        "--socket",
        socket.to_str().unwrap(),
        "--state",
        state.to_str().unwrap(),
    ];
    let child = cli.command(&args).stderr(writer).spawn().unwrap();
    let service = Service::started(child);
    wait_for("the service", || connects(&socket));
    std::thread::sleep(Duration::from_millis(500));
    let rpc = patient_rpc(&socket).limited(Duration::from_secs(5));
    let listed = rpc.get::<Vec<Record>>(&background(), "/jobs");
    let absent = rpc.get::<Record>(&background(), "/nowhere");
    let began = std::time::Instant::now();
    let stopped = service.stop();
    let elapsed = began.elapsed();
    drop(reader);
    filling.join().unwrap();
    mode(0o700);
    assert_eq!(listed.unwrap().len(), 12);
    assert_eq!(absent.unwrap_err().api_status(), Some(404));
    assert!(stopped.status.success());
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");
}

#[test]
fn waiting_jobs_cost_no_threads_and_survive_descriptor_shortage() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let cli = Cli::new();
    let worker = cli.path("w.sock");
    full_worker(&worker);
    let config = coordinator_config(&cli, worker.to_str().unwrap(), "");
    let socket = cli.path("c.sock");
    let state = cli.path("cs");
    let args = [
        "coordinator",
        "serve",
        "--config",
        &config,
        "--socket",
        socket.to_str().unwrap(),
        "--state",
        state.to_str().unwrap(),
    ];
    // Both limits are low, so descriptors really run out.
    let child = limited(&cli, "ulimit -n 60; exec", &args)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    let service = Service::started(child);
    wait_for("the service", || connects(&socket));
    let rpc = patient_rpc(&socket);
    let store = Store::new(&state);
    let source = Source::new();
    let mut ids = Vec::new();
    for _ in 0..80 {
        let request = source.request(&["true"]);
        let _: Record = rpc
            .call(&background(), hyper::Method::POST, "/jobs", Some(&request))
            .unwrap();
        ids.push(request.id);
    }
    std::thread::sleep(Duration::from_millis(500));
    let threads = status_number(pid, "status", "Threads:");
    assert!(threads < 60, "{threads} threads for 80 waiting jobs");
    let clients: Vec<_> = (0..120)
        .filter_map(|_| std::os::unix::net::UnixStream::connect(&socket).ok())
        .collect();
    std::thread::sleep(Duration::from_secs(2));
    drop(clients);
    std::thread::sleep(Duration::from_secs(1));
    let queued = || {
        ids.iter()
            .filter(|id| store.get(id).is_ok_and(|record| record.state == "queued"))
            .count()
    };
    assert_eq!(queued(), ids.len());
    // A worker that is away for a moment fails none of them.
    fs::remove_file(&worker).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(queued(), ids.len());
    // Every monitor is still there: each notices that the worker refuses it.
    answering_worker(
        &worker,
        "422 Unprocessable Entity",
        r#"{"error":"refused"}"#,
    );
    wait_for("every job to notice", || queued() == 0);
    assert!(service.stop().status.success());
}

#[test]
fn nonblocking_output_waits_for_its_reader() {
    use std::io::Read;
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    let mut record = worker.prepare(&request).unwrap();
    let data = vec![b'x'; 4 << 20];
    fs::write(worker.store.path(&request.id, "stdout"), &data).unwrap();
    record.state = "succeeded".into();
    record.exit_code = 0;
    worker.store.put(&record).unwrap();
    let endpoint = Endpoint::worker(&worker);
    let socket = endpoint.socket_text();
    let (mut reader, writer) = std::io::pipe().unwrap();
    rustix::io::ioctl_fionbio(&writer, true).unwrap();
    let cli = Cli::new();
    let mut child = cli
        .command(&["--socket", &socket, "job", "logs", &request.id])
        .stdout(writer)
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let mut copy = Vec::new();
    reader.read_to_end(&mut copy).unwrap();
    assert!(child.wait().unwrap().success());
    assert!(copy == data, "read {} bytes", copy.len());
}

#[test]
fn a_replaced_executable_is_recorded_by_its_path() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let mut cli = Cli::new();
    let (started, ready) = (cli.path("started"), cli.path("ready"));
    with_rsync(
        &mut cli,
        &format!(
            ": > '{}'; while [ ! -e '{}' ]; do /bin/sleep 0.02; done; echo 'rsync version 3.5.1'",
            started.display(),
            ready.display()
        ),
    );
    let program = cli.path("relay-jobs");
    copy_program(BINARY.as_ref(), &program);
    let socket = cli.path("w.sock");
    let plain = cli.command(&[]);
    let mut command = std::process::Command::new(&program);
    command
        .args(["worker", "serve", "--socket", socket.to_str().unwrap()])
        .env_clear()
        .envs(
            plain
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        )
        .current_dir(cli.home.path());
    let mut started_child = command.spawn();
    while started_child
        .as_ref()
        .is_err_and(|error| error.kind() == std::io::ErrorKind::ExecutableFileBusy)
    {
        // A child started elsewhere still holds the copy open.
        std::thread::sleep(Duration::from_millis(10));
        started_child = command.spawn();
    }
    let child = started_child.unwrap();
    wait_for("the check", || started.exists());
    fs::remove_file(&program).unwrap();
    fs::write(&ready, "").unwrap();
    wait_for("the service", || connects(&socket));
    let source = Source::new();
    let record: Record = patient_rpc(&socket)
        .call(
            &background(),
            hyper::Method::POST,
            "/jobs",
            Some(&source.request(&["true"])),
        )
        .unwrap();
    assert_eq!(record.sync_binary, program.to_str().unwrap());
    signal_process(child.id(), "TERM");
    assert_eq!(code(&child.wait_with_output().unwrap()), 0);
}

#[test]
fn children_are_observed_when_the_parent_ignored_them() {
    if cfg!(not(target_os = "linux")) {
        return;
    }
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["sh", "-c", "grep SigIgn /proc/self/status; exit 4"]);
    let mut record = worker.prepare(&request).unwrap();
    record.state = "starting".into();
    worker.store.put(&record).unwrap();
    let cli = Cli::new();
    let state = worker.store.dir.to_str().unwrap();
    let args = ["execution", "run", "--state", state, "--id", &request.id];
    let output = limited(&cli, "exec env --ignore-signal=CHLD,USR1", &args)
        .output()
        .unwrap();
    assert_run(&output, 0, "", "");
    let finished = worker.store.get(&request.id).unwrap();
    assert_eq!((finished.exit_code, finished.error.as_str()), (4, ""));
    // The command itself starts with nothing ignored.
    let ignored = fs::read_to_string(worker.store.path(&request.id, "stdout")).unwrap();
    assert_eq!(ignored, "SigIgn:\t0000000000000000\n");
}

#[test]
fn configured_paths_have_one_spelling() {
    let cli = Cli::new();
    let home = cli.home.path().display().to_string();
    let config = cli.path("c.toml");
    fs::write(
        &config,
        format!("[paths]\ncache = \"{home}/x/./a/../cache//\"\nstate = \"{home}//st/./\"\n"),
    )
    .unwrap();
    let socket = cli.path("w.sock");
    let service = cli.serve(
        &socket,
        &[
            "worker",
            "serve",
            "--config",
            config.to_str().unwrap(),
            "--socket",
            socket.to_str().unwrap(),
        ],
    );
    let source = Source::new();
    let record: Record = patient_rpc(&socket)
        .call(
            &background(),
            hyper::Method::POST,
            "/jobs",
            Some(&source.request(&["true"])),
        )
        .unwrap();
    assert!(
        record
            .workspace
            .starts_with(&format!("{home}/x/cache/workspaces/")),
        "{}",
        record.workspace
    );
    service.stop();
    let help = cli
        .command(&["worker", "serve", "--help"])
        .env("AGENT", "1")
        .env("XDG_STATE_HOME", format!("{home}/a/../b//"))
        .output()
        .unwrap();
    assert!(
        out(&help).contains("\"~/b/relay-jobs-worker\""),
        "{}",
        out(&help)
    );
}

#[cfg(target_os = "linux")]
#[test]
fn named_native_run_publishes_live_annotation_on_worker() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(1);
    fs::write(
        cluster.source.path().join("relay-jobs.toml"),
        r#"
[jobs.integration]
command = ["sh", "-c", "while [ ! -e finish ]; do sleep 0.05; done"]
"#,
    )
    .unwrap();
    let id = new_id();
    let submitted = cluster.run(&[
        "job",
        "run",
        "integration",
        "--id",
        &id,
        "--detach",
        "--source",
        cluster.source(),
    ]);
    assert_eq!(code(&submitted), 0, "{submitted:?}");
    let path = cluster
        .worker
        .dir
        .path()
        .join(format!("home/.cache/syswatch/workloads/{id}.json"));
    wait_for("live workload annotation", || path.is_file());
    let contents = fs::read(&path).unwrap();
    let note: Value = serde_json::from_slice(&contents).unwrap();
    assert_eq!(note["id"], id);
    assert_eq!(note["title"], "integration");
    assert_eq!(
        note["project"],
        cluster.source.path().file_name().unwrap().to_str().unwrap()
    );
    let pid = note["pid"].as_u64().unwrap();
    assert!(Path::new(&format!("/proc/{pid}")).is_dir());
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    assert!(!String::from_utf8_lossy(&contents).contains("sleep"));
    let record = cluster.worker.store.get(&id).unwrap();
    assert_eq!(record.request.display_name.as_deref(), Some("integration"));
    fs::write(Path::new(&record.workspace).join("finish"), b"").unwrap();
    let completed = cluster.run(&["job", "result", &id, "--wait"]);
    assert_eq!(code(&completed), 0, "{completed:?}");
    assert!(!path.exists());
}

#[test]
fn job_cleanup_previews_and_removes_only_the_selected_data() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(1);
    let id = new_id();
    fs::write(cluster.source.path().join("relay-jobs.toml"), r#"
[jobs.build]
command = ["sh", "-c", "mkdir -p build/cache; printf binary > build/tool; printf cache > build/cache/data; printf stdout; printf stderr >&2"]
artifacts = ["build/tool"]
"#).unwrap();
    let run = cluster.run(&[
        "job",
        "run",
        "build",
        "--id",
        &id,
        "--source",
        cluster.source(),
        "--quiet",
    ]);
    assert_run(&run, 0, "stdout", "stderr");
    let record = cluster.coordinator.store.get(&id).unwrap();
    let workspace = Path::new(&record.workspace);
    let saved = [&cluster.worker.store, &cluster.coordinator.store];
    let cleanup = |options: &[&str]| {
        let mut args = vec!["job", "cleanup", &id];
        args.extend(options);
        let result = cluster.run(&args);
        assert_eq!(code(&result), 0, "{result:?}");
        serde_json::from_slice::<Value>(&result.stdout).unwrap()
    };
    let preview = cleanup(&["--artifacts"]);
    assert_eq!(preview["applied"], false);
    assert_eq!(preview["worker"], "test");
    assert_eq!(preview["files"], 2);
    assert_eq!(preview["bytes"], 12);
    for store in saved {
        assert_eq!(fs::read(store.path(&id, "artifacts/0")).unwrap(), b"binary");
    }
    let preview = cleanup(&["--workspace-dir", "build/cache/"]);
    assert_eq!(preview["workspace_dir"], "build/cache");
    assert_eq!(preview["directories"], 1);
    assert_eq!(preview["files"], 1);
    assert_eq!(preview["bytes"], 5);
    assert!(workspace.join("build/cache/data").exists());
    let removed = cleanup(&["--workspace-dir", "build/cache", "--apply"]);
    assert_eq!(removed["applied"], true);
    assert_eq!(removed["workspace_dir"], "build/cache");
    assert!(!workspace.join("build/cache").exists());
    assert!(workspace.join("build/tool").exists());
    assert_eq!(
        cleanup(&["--workspace-dir", "build/cache", "--apply"])["directories"],
        0
    );

    let destination = scratch();
    let output = destination.path().to_str().unwrap();
    let download = ["job", "result", &id, "--output", output];
    let result = cluster.run(&download);
    assert_eq!(code(&result), 0, "{result:?}");
    let removed = cleanup(&["--artifacts", "--apply"]);
    assert_eq!(removed["applied"], true);
    assert_eq!(removed["files"], 2);
    assert_eq!(cleanup(&["--artifacts", "--apply"])["files"], 0);
    for store in saved {
        assert!(!store.path(&id, "artifacts/0").exists());
        assert!(!store.get(&id).unwrap().logs_expired);
    }
    assert_eq!(
        cluster.coordinator.store.get(&id).unwrap().updated,
        record.updated
    );
    assert_eq!(
        fs::read(destination.path().join("build/tool")).unwrap(),
        b"binary"
    );
    assert_eq!(fs::read(workspace.join("build/tool")).unwrap(), b"binary");
    let expired = cluster.run(&download);
    assert_eq!(code(&expired), 1);
    assert!(out(&expired).contains(r#""state":"expired""#));
    assert!(err(&expired).contains("artifacts expired by explicit cleanup"));
    assert_run(&cluster.run(&["job", "logs", &id]), 0, "stdout", "stderr");
}

#[test]
fn detached_result_downloads_binary_artifacts_by_job_id() {
    if !native_manager() {
        return;
    }
    let cluster = Cluster::new(1);
    let destination = scratch();
    let output = destination.path().to_str().unwrap();
    let project = cluster.source.path().join("relay-jobs.toml");
    fs::write(&project, r#"
[jobs.build]
command = ["sh", "-c", "mkdir -p package; dd if=/dev/zero of=package/tool bs=1048576 count=9 2>/dev/null; printf tail >> package/tool; chmod 755 package/tool; touch empty; printf built"]
artifacts = ["package/tool", "empty"]
[jobs.test]
command = ["sh", "-c", "printf report > junit.xml; ln -s /etc/passwd link; exit 37"]
artifacts = ["junit.xml", "missing", "link"]
"#).unwrap();

    let submit = |name, id| {
        cluster.run(&[
            "job",
            "run",
            name,
            "--id",
            id,
            "--detach",
            "--source",
            cluster.source(),
        ])
    };
    let id = new_id();
    assert_eq!(code(&submit("build", &id)), 0);
    let download = ["job", "result", &id, "--wait", "--output", output];
    let completed = cluster.run(&download);
    assert_eq!(code(&completed), 0, "{completed:?}");
    let result: Value = serde_json::from_slice(&completed.stdout).unwrap();
    assert_eq!(result["state"], "succeeded");
    assert_eq!(result["artifacts"][0]["state"], "available");
    assert_eq!(result["artifacts"][0]["mode"], 0o755);
    assert_eq!(result["artifacts"][0]["size"], 9 * 1048576 + 4);
    assert_eq!(result["artifacts"][0]["sha256"].as_str().unwrap().len(), 64);
    let executable = destination.path().join("package/tool");
    let contents = fs::read(&executable).unwrap();
    assert_eq!(contents.len(), 9 * 1048576 + 4);
    assert!(contents[..contents.len() - 4].iter().all(|byte| *byte == 0));
    assert!(contents.ends_with(b"tail"));
    assert_eq!(fs::metadata(&executable).unwrap().mode() & 0o777, 0o755);
    assert_eq!(fs::read(destination.path().join("empty")).unwrap(), b"");
    assert_run(&cluster.run(&["job", "logs", &id]), 0, "built", "");
    // The workspace can change after the result was collected.
    let workspace = cluster.coordinator.store.get(&id).unwrap().workspace;
    fs::remove_file(Path::new(&workspace).join("package/tool")).unwrap();
    assert_eq!(code(&cluster.run(&download)), 0);
    fs::remove_file(&executable).unwrap();
    assert_eq!(code(&cluster.run(&download)), 0);
    assert_eq!(fs::read(&executable).unwrap(), contents);
    fs::write(&executable, b"existing").unwrap();
    let collision = cluster.run(&download);
    assert_eq!(code(&collision), 1);
    assert!(err(&collision).contains("already exists"));
    assert_eq!(fs::read(&executable).unwrap(), b"existing");
    let future = Timestamp::utc().plus(Span::from_hours(1));
    assert!(
        cluster
            .coordinator
            .store
            .expire_logs(&id, future, Span::from_secs(1), false)
            .unwrap()
    );
    let expired = cluster.run(&download);
    assert_eq!(code(&expired), 1);
    assert!(out(&expired).contains(r#""state":"expired""#));
    assert!(err(&expired).contains("artifacts expired by retention policy"));
    assert!(!cluster.coordinator.store.path(&id, "artifacts").exists());

    let id = new_id();
    assert_eq!(code(&submit("test", &id)), 0);
    let receipt = cluster.run(&["job", "result", &id, "--wait"]);
    assert_eq!(code(&receipt), 37, "{receipt:?}");
    let result: Value = serde_json::from_slice(&receipt.stdout).unwrap();
    assert_eq!(result["state"], "failed");
    assert_eq!(result["artifacts"][0]["state"], "available");
    assert_eq!(result["artifacts"][1]["state"], "unavailable");
    assert_eq!(result["artifacts"][2]["state"], "unavailable");
    let fetch = cluster.run(&["job", "result", &id, "--output", output]);
    assert_eq!(code(&fetch), 1);
    assert!(err(&fetch).contains("artifacts unavailable: missing, link"));
    assert_eq!(
        fs::read(destination.path().join("junit.xml")).unwrap(),
        b"report"
    );
}

#[test]
fn local_artifacts_are_collected_without_modifying_the_source() {
    if !native_manager() {
        return;
    }
    let source = Source::new();
    let cli = Cli::new();
    let state = scratch();
    let coordinator = coordinator(
        state.path(),
        vec![worker_config("down", "/missing/socket", &[])],
    );
    let endpoint = Endpoint::service(coordinator::handler(&coordinator, &coordinator.context));
    let socket = endpoint.socket_text();
    let id = new_id();
    fs::write(
        source.path().join("relay-jobs.toml"),
        r#"
[jobs.build]
command = ["sh", "-c", "printf binary > tool"]
unavailable = "local"
artifacts = ["tool"]
"#,
    )
    .unwrap();
    let run = cli.run(&[
        "--socket",
        &socket,
        "job",
        "run",
        "build",
        "--id",
        &id,
        "--source",
        source.path().to_str().unwrap(),
    ]);
    assert_eq!(code(&run), 0, "{run:?}");
    let receipt = coordinator.store.get(&id).unwrap();
    assert_eq!(receipt.worker, "local");
    assert_eq!(fs::read(source.path().join("tool")).unwrap(), b"binary");
    let output = cli.path("release");
    let fetch = cli.run(&[
        "--socket",
        &socket,
        "job",
        "result",
        &id,
        "--output",
        output.to_str().unwrap(),
    ]);
    assert_eq!(code(&fetch), 0, "{fetch:?}");
    assert!(out(&fetch).contains("tool  available (6 bytes)"));
    assert_eq!(fs::read(output.join("tool")).unwrap(), b"binary");
    fs::create_dir(source.path().join("target")).unwrap();
    let refused = cli.run(&[
        "--socket",
        &socket,
        "job",
        "cleanup",
        &id,
        "--workspace-dir",
        "target",
        "--apply",
    ]);
    assert_eq!(code(&refused), 1);
    assert!(err(&refused).contains("source checkout"), "{refused:?}");
    let preview = cli.run(&["--socket", &socket, "job", "cleanup", &id, "--artifacts"]);
    assert_run(
        &preview,
        0,
        &format!(
            "Preview: Saved artifacts (logs kept)\nJob: {id}\nWorker: local\nFiles: 2\nBytes: 12\nRun again with --apply to delete.\n"
        ),
        "",
    );
    let applied = cli.run(&[
        "--socket",
        &socket,
        "job",
        "cleanup",
        &id,
        "--artifacts",
        "--apply",
    ]);
    assert_eq!(code(&applied), 0, "{applied:?}");
    assert!(out(&applied).starts_with("Removed: Saved artifacts"));
    assert!(source.path().join("target").is_dir());
    assert_eq!(fs::read(source.path().join("tool")).unwrap(), b"binary");
    assert_eq!(fs::read(output.join("tool")).unwrap(), b"binary");
    for store in [&coordinator.store, &coordinator.local.store] {
        assert!(store.get(&id).unwrap().artifacts_expired);
        assert!(!store.path(&id, "artifacts/0").exists());
    }
}

#[test]
fn result_download_leaves_no_file_when_bytes_fail_verification() {
    use relay_jobs::job::model::Artifact;

    let cli = Cli::new();
    let id = new_id();
    let mut record = Source::new().request(&["true"]);
    record.id = id.clone();
    record.spec.artifacts = vec!["out/tool".into()];
    let record = Record {
        request: record,
        state: "succeeded".into(),
        artifacts: vec![Artifact {
            path: "out/tool".into(),
            size: 3,
            sha256: "0000000000000000000000000000000000000000000000000000000000000000".into(),
            mode: 0o755,
            ..Artifact::default()
        }],
        ..Record::default()
    };
    let endpoint = Endpoint::new(Arc::new(move |request| {
        if request.path.ends_with("/artifact") {
            Response {
                body: b"bad".to_vec(),
                ..Response::empty(200)
            }
        } else {
            Response::json(&record)
        }
    }));
    let output = cli.path("release");
    let args = [
        "--socket",
        &endpoint.socket_text(),
        "job",
        "result",
        &id,
        "--output",
        output.to_str().unwrap(),
    ];
    let run = cli.run(&args);
    assert_eq!(code(&run), 1, "{run:?}");
    assert!(err(&run).contains("artifact checksum mismatch"));
    assert_eq!(fs::read_dir(output.join("out")).unwrap().count(), 0);
    let elsewhere = cli.path("elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    fs::remove_dir(output.join("out")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, output.join("out")).unwrap();
    let run = cli.run(&args);
    assert_eq!(code(&run), 1);
    assert!(err(&run).contains("artifact directory is not a regular directory"));
    assert_eq!(fs::read_dir(elsewhere).unwrap().count(), 0);
}
