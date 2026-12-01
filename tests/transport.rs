//! The socket client and server, and connections through SSH.

mod common;

use common::*;
use relay_jobs::{
    context::{Context, block_on},
    error::Kind,
    job::{
        model::{Health, PROTOCOL, Record, Request, new_id},
        server::{self, Handler, Response},
        store::Lock,
        sync::sync_guard,
        transport::Transport,
    },
};
use std::{
    ffi::OsString,
    fs,
    io::{Read, Write},
    os::unix::{fs::MetadataExt, net::UnixListener, net::UnixStream},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn background() -> Context {
    Context::background()
}

fn replying(status: u16, body: &'static [u8]) -> Handler {
    Arc::new(move |_| Response {
        body: body.to_vec(),
        ..Response::empty(status)
    })
}

#[test]
fn replies_and_failures_are_described() {
    let context = background();
    let invalid = Endpoint::new(replying(200, b"invalid json"));
    let rpc = patient_rpc(&invalid.socket);
    assert!(rpc.get::<Record>(&context, "/").is_err());
    rpc.post(&context, "/").unwrap();
    let error = rpc.get::<Record>(&context, "/\n").unwrap_err();
    assert_eq!(
        error.message(),
        "parse \"http://unix/\\n\": net/url: invalid control character in URL"
    );
    let failing = Endpoint::new(replying(503, b"  worker unavailable \n"));
    let error = patient_rpc(&failing.socket)
        .post(&context, "/")
        .unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(503), "worker unavailable")
    );
    let verbose = Endpoint::new(Arc::new(|_| Response {
        body: vec![b'x'; 200_000],
        ..Response::empty(500)
    }));
    let error = patient_rpc(&verbose.socket)
        .post(&context, "/")
        .unwrap_err();
    assert_eq!(error.message().len(), 8192);

    let missing = patient_rpc("/missing/relay-jobs.sock");
    let error = missing.post(&context, "/jobs").unwrap_err();
    assert!(error.is(Kind::Dial));
    assert_eq!(
        error.message(),
        "Post \"http://unix/jobs\": dial unix /missing/relay-jobs.sock: connect: no such file or directory"
    );
    let long = format!("/tmp/{}", "x".repeat(150));
    let error = patient_rpc(&long)
        .get::<Record>(&context, "/jobs/a b")
        .unwrap_err();
    assert_eq!(
        error.message(),
        format!("Get \"http://unix/jobs/a%20b\": dial unix {long}: connect: invalid argument")
    );
    let ended = background();
    ended.cancel();
    let error = rpc.get::<Record>(&ended, "/jobs").unwrap_err();
    assert_eq!(
        error.message(),
        "Get \"http://unix/jobs\": context canceled"
    );
}

#[test]
fn limits_name_what_ran_out() {
    let stalled = Endpoint::new(Arc::new(|request| {
        request.context.sleep(PATIENCE);
        Response::empty(200)
    }));
    let rpc = patient_rpc(&stalled.socket);
    let limited = rpc.limited(Duration::from_millis(30));
    let error = limited.post(&background(), "/x").unwrap_err();
    assert!(error.is(Kind::DeadlineExceeded));
    assert_eq!(
        error.message(),
        "Post \"http://unix/x\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
    );
    let context = background().timeout(Duration::from_millis(30));
    let error = rpc.unlimited().post(&context, "/x").unwrap_err();
    assert_eq!(
        error.message(),
        "Post \"http://unix/x\": context deadline exceeded"
    );
}

/// Accepts connections and answers each with raw bytes.
fn raw_server(dir: &Path, reply: &'static [u8]) -> std::path::PathBuf {
    let socket = dir.join("raw");
    let listener = UnixListener::bind(&socket).unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut buffer = [0; 4096];
            let _ = stream.read(&mut buffer);
            let _ = stream.write_all(reply);
        }
    });
    socket
}

#[test]
fn broken_replies_are_errors() {
    let dir = short_dir();
    let empty = raw_server(dir.path(), b"");
    let error = patient_rpc(&empty).post(&background(), "/x").unwrap_err();
    assert_eq!(error.message(), "Post \"http://unix/x\": EOF");
    let dir = short_dir();
    let partial = raw_server(
        dir.path(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\npart",
    );
    let mut out = Vec::new();
    let rpc = patient_rpc(&partial);
    let (count, result) = rpc.log(&background(), &new_id(), "stdout", 0, &mut out);
    assert_eq!((count, out.as_slice()), (4, &b"part"[..]));
    assert_eq!(result.unwrap_err().message(), "unexpected EOF");
    assert!(rpc.get::<Record>(&background(), "/x").is_err());
    let dir = short_dir();
    let unsized_log = raw_server(
        dir.path(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Log-Size: x\r\n\r\n",
    );
    let error = patient_rpc(&unsized_log)
        .log_size(&background(), &new_id(), "stdout")
        .unwrap_err();
    assert_eq!(error.message(), "invalid log size \"x\"");
    let dir = short_dir();
    let nonsense = raw_server(dir.path(), b"nonsense\r\n\r\n");
    assert!(patient_rpc(&nonsense).post(&background(), "/x").is_err());
    // A failed destination is reported with what was written before it.
    struct Closed;
    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let output = Endpoint::new(replying(200, b"output"));
    let rpc = patient_rpc(&output.socket);
    let (count, result) = rpc.log(&background(), &new_id(), "stdout", 0, &mut Closed);
    assert_eq!(count, 0);
    assert_eq!(result.unwrap_err().message(), "closed");
}

#[test]
fn raw_requests_follow_the_documented_protocol() {
    let worker = test_worker(1);
    let source = Source::new();
    let request = source.request(&["true"]);
    worker.prepare(&request).unwrap();
    fs::write(worker.store.path(&request.id, "stdout"), "12345").unwrap();
    let endpoint = Endpoint::worker(&worker);
    let ask = |head: &str| {
        let mut stream = UnixStream::connect(&endpoint.socket).unwrap();
        write!(
            stream,
            "{head} HTTP/1.1\r\nHost: unix\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        reply.to_ascii_lowercase()
    };
    let log = format!("/jobs/{}/log?stream=stdout&offset=2", request.id);
    let reply = ask(&format!("GET {log}"));
    assert!(reply.starts_with("http/1.1 200 ok\r\n"), "{reply}");
    assert!(reply.contains("content-length: 3\r\n"));
    assert!(reply.contains("x-log-size: 5\r\n"));
    assert!(reply.contains("content-type: application/octet-stream\r\n"));
    assert!(reply.ends_with("\r\n\r\n345"));
    let reply = ask(&format!("HEAD {log}"));
    assert!(reply.contains("content-length: 3\r\n") && reply.ends_with("\r\n\r\n"));
    let reply = ask("HEAD /health");
    assert!(reply.starts_with("http/1.1 200") && reply.ends_with("\r\n\r\n"));
    let reply = ask("GET /nowhere");
    assert!(reply.starts_with("http/1.1 404"));
    assert!(reply.contains("content-type: text/plain; charset=utf-8\r\n"));
    assert!(reply.contains("x-content-type-options: nosniff\r\n"));
    assert!(reply.ends_with("404 page not found\n"));
    let reply = ask("GET /jobs/bad/start");
    assert!(reply.starts_with("http/1.1 405") && reply.contains("allow: post\r\n"));
    let reply = ask("GET /health?source=%2Fa%20b&requires=sh&requires=a+b");
    assert!(reply.contains("\"missing\":[\"a b\"]"), "{reply}");
}

#[test]
fn sockets_are_private_and_startup_failures_reported() {
    let handler = server::Service::from(replying(200, b"{}"));
    let endpoint = Endpoint::service(handler.clone());
    let mode = fs::metadata(&endpoint.socket).unwrap().mode();
    assert_eq!(mode & 0o777, 0o600);
    let context = background();
    let serve = |socket: &Path| server::serve(&context, socket, &handler, || Ok(()));
    assert!(serve(&endpoint.socket).unwrap_err().is(Kind::LockBusy));
    let dir = scratch();
    let file = dir.path().join("file");
    fs::write(&file, "").unwrap();
    assert!(serve(&file.join("socket")).is_err());
    let occupied = dir.path().join("occupied");
    fs::create_dir_all(occupied.join("child")).unwrap();
    let error = serve(&occupied).unwrap_err();
    assert!(error.message().starts_with("remove "), "{error}");
    let long = dir.path().join("x".repeat(150));
    let error = serve(&long).unwrap_err();
    assert!(
        error.message().ends_with("bind: invalid argument"),
        "{error}"
    );
    // A failed start leaves nothing listening.
    let short = short_dir();
    let socket = short.path().join("api");
    let error = server::serve(&context, &socket, &handler, || {
        Err(relay_jobs::error::Error::new("not ready"))
    })
    .unwrap_err();
    assert_eq!(error.message(), "not ready");
    assert!(!socket.exists());
    // A stale socket is replaced.
    drop(UnixListener::bind(&socket).unwrap());
    let ended = background();
    ended.cancel();
    server::serve(&ended, &socket, &handler, || Ok(())).unwrap();
}

#[test]
fn stopping_waits_for_open_requests() {
    let finished = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(AtomicUsize::new(0));
    let released = Arc::new(AtomicUsize::new(0));
    let endpoint = Endpoint::new({
        let (finished, entered) = (finished.clone(), entered.clone());
        let released = released.clone();
        Arc::new(move |_| {
            entered.fetch_add(1, Ordering::SeqCst);
            wait_for("the release", || released.load(Ordering::SeqCst) == 1);
            finished.fetch_add(1, Ordering::SeqCst);
            Response::json("done")
        })
    });
    let rpc = patient_rpc(&endpoint.socket);
    let abandoned = background();
    std::thread::scope(|scope| {
        let request = scope.spawn(|| rpc.get::<serde_json::Value>(&background(), "/"));
        let gone = scope.spawn(|| rpc.post(&abandoned, "/"));
        wait_for("both requests", || entered.load(Ordering::SeqCst) == 2);
        // A client that leaves does not cut its handler short either.
        abandoned.cancel();
        assert!(gone.join().unwrap().is_err());
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(200));
            released.store(1, Ordering::SeqCst);
        });
        endpoint.stop().unwrap();
        assert_eq!(finished.load(Ordering::SeqCst), 2);
        assert_eq!(request.join().unwrap().unwrap(), "done");
    });
}

#[test]
fn idle_connections_are_reused() {
    let dir = short_dir();
    let socket = dir.path().join("api");
    let listener = UnixListener::bind(&socket).unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    std::thread::spawn({
        let connections = connections.clone();
        move || {
            for stream in listener.incoming() {
                connections.fetch_add(1, Ordering::SeqCst);
                let mut stream = stream.unwrap();
                std::thread::spawn(move || {
                    let mut buffer = [0; 4096];
                    while stream.read(&mut buffer).is_ok_and(|count| count > 0) {
                        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
                        if stream.write_all(reply).is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });
    let rpc = patient_rpc(&socket);
    for _ in 0..3 {
        rpc.get::<Record>(&background(), "/").unwrap();
        // The connection returns to the pool once its reply is complete.
        std::thread::sleep(Duration::from_millis(500));
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[test]
fn health_is_bounded_and_checks_the_protocol() {
    let stalled = Endpoint::new(Arc::new(|request| {
        request.context.sleep(PATIENCE);
        Response::empty(200)
    }));
    let search = OsString::new();
    for (timeout, budget) in [
        (None, Duration::from_secs(1)),
        (Some(Duration::from_millis(40)), Duration::from_millis(40)),
    ] {
        let config = worker_config("w", &stalled.socket_text(), &[]);
        let transport = Transport::new(config, timeout, search.clone());
        let began = Instant::now();
        let error = block_on(transport.health(&background(), &Request::default())).unwrap_err();
        assert!(error.is(Kind::DeadlineExceeded));
        assert!(began.elapsed() >= budget / 2);
        assert!(began.elapsed() < budget + Duration::from_secs(5));
        transport.close();
    }
    let mismatched = Endpoint::new(Arc::new(|_| {
        Response::json(&Health {
            protocol: PROTOCOL + 1,
            slots: 3,
            ..Health::default()
        })
    }));
    let config = worker_config("w", &mismatched.socket_text(), &[]);
    let transport = patient_transport(config, Some(PATIENCE), search);
    let (context, request) = (background(), Request::default());
    let probe = transport.health_within(&context, &request, PATIENCE);
    let (health, error) = block_on(probe).unwrap_err();
    assert_eq!(health.slots, 3);
    assert_eq!(
        (error.api_status(), error.message()),
        (Some(422), "worker protocol mismatch")
    );
}

/// A stand-in for ssh. The tunnel links the forwarded socket to the worker's;
/// a command runs locally.
fn ssh_stand_in(dir: &Path) -> OsString {
    let tools = dir.join("tools");
    fs::create_dir(&tools).unwrap();
    let script = format!(
        r#"#!/bin/sh
echo "$*" >> '{0}/log'
if [ "$1" = -M ]; then
  master=$3
  while [ "$1" != -L ]; do shift; done
  : > "$master"
  [ -e '{0}/refuse' ] && {{ cat '{0}/refuse' >&2; exit 255; }}
  [ -e '{0}/hang' ] || ln -s "${{2#*:}}" "${{2%%:*}}"
  exec sleep 300
fi
while :; do
  case "$1" in
    -o|-S) shift 2;;
    -*) shift;;
    *) break;;
  esac
done
shift
PATH=/usr/bin:/bin exec sh -c "$*"
"#,
        dir.display()
    );
    write_tool(&tools.join("ssh"), &script);
    prepend(&tools, &relay_jobs::paths::search_path())
}

fn ssh_transport(socket: &str, search: OsString, timeout: Duration) -> Transport {
    let mut config = worker_config("ssh", socket, &[]);
    config.host = "builder".into();
    patient_transport(config, Some(timeout), search)
}

#[test]
fn tunnels_carry_jobs_and_synchronization() {
    let dir = scratch();
    let search = ssh_stand_in(dir.path());
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let transport = ssh_transport(&endpoint.socket_text(), search, PATIENCE);
    let source = Source::new();
    let mut request = source.request(&["printf", "ssh exact"]);
    request.spec.exclude = vec!["it's $excluded".into()];
    fs::write(source.path().join("dirty"), "dirty input").unwrap();
    fs::write(source.path().join("it's $excluded"), "local").unwrap();
    let health = block_on(transport.health(&background(), &request)).unwrap();
    assert_eq!(health.protocol, PROTOCOL);
    block_on(transport.connected(&background())).unwrap();
    let log = || fs::read_to_string(dir.path().join("log")).unwrap();
    assert_eq!(log().lines().count(), 1, "the connection is reused");
    let first = log();
    for part in [
        "-N -o BatchMode=yes -o ConnectTimeout=",
        "-o ConnectionAttempts=1 -o ServerAliveInterval=5 -o ServerAliveCountMax=1 -o ExitOnForwardFailure=yes -L ",
    ] {
        assert!(first.contains(part), "{first}");
    }
    assert!(first.trim_end().ends_with(" builder"));
    // The sockets stay private whatever the umask.
    let master = Path::new(first.split(' ').nth(2).unwrap());
    let directory = fs::metadata(master.parent().unwrap()).unwrap();
    assert_eq!(directory.mode() & 0o777, 0o700);
    let context = background();
    let reserve = transport.fetch(&context, hyper::Method::POST, "/jobs", Some(&request));
    let record: Record = block_on(reserve).unwrap();
    block_on(transport.sync(&background(), &record)).unwrap();
    let workspace = Path::new(&record.workspace);
    assert_eq!(fs::read(workspace.join("dirty")).unwrap(), b"dirty input");
    assert!(!workspace.join("it's $excluded").exists());
    let invocation = log().lines().last().unwrap().to_owned();
    assert!(invocation.starts_with("-o BatchMode=yes -o ConnectTimeout=2 -S "));
    assert!(
        invocation.contains("'sync' 'serve' '--state'"),
        "{invocation}"
    );
    // The receiver refuses a reservation whose workspace is in use.
    let guard = sync_guard(&worker.store, record.id()).unwrap().0;
    let error = block_on(transport.sync(&background(), &record)).unwrap_err();
    assert!(error.message().starts_with("sync failed: "), "{error}");
    drop(guard);
    if native_manager() {
        let start = format!("/jobs/{}/start", record.id());
        block_on(transport.notify(&background(), &start)).unwrap();
        wait(
            || {
                let target = format!("/jobs/{}", record.id());
                block_on(transport.fetch(&background(), hyper::Method::GET, &target, None::<&()>))
            },
            &["succeeded"],
        );
        let rpc = block_on(transport.connected(&background())).unwrap();
        let mut out = Vec::new();
        let (_, result) = rpc.log(&background(), record.id(), "stdout", 0, &mut out);
        result.unwrap();
        assert_eq!(out, b"ssh exact");
    }
    transport.close();
    transport.close();
    // A closed connection is replaced on the next use.
    block_on(transport.health(&background(), &request)).unwrap();
    transport.close();
}

#[test]
fn a_dead_tunnel_is_replaced() {
    let dir = scratch();
    let search = ssh_stand_in(dir.path());
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    // This tunnel ends on its own.
    let tool = dir.path().join("tools/ssh");
    let script = fs::read_to_string(&tool).unwrap();
    let ended = dir.path().join("ended");
    write_tool(
        &tool,
        &script.replacen(
            "exec sleep 300",
            &format!(
                "while [ ! -e '{0}' ]; do sleep 0.02; done; rm '{0}'",
                ended.display()
            ),
            1,
        ),
    );
    let transport = ssh_transport(&endpoint.socket_text(), search, PATIENCE);
    let request = Request::default();
    block_on(transport.health(&background(), &request)).unwrap();
    fs::write(&ended, "").unwrap();
    wait_for("the tunnel to end", || !ended.exists());
    wait_for("a new tunnel", || {
        block_on(transport.health(&background(), &request)).unwrap();
        fs::read_to_string(dir.path().join("log"))
            .unwrap()
            .lines()
            .count()
            == 2
    });
    fs::write(&ended, "").unwrap();
    transport.close();
}

#[test]
fn unusable_tunnels_are_classified() {
    let dir = scratch();
    let search = ssh_stand_in(dir.path());
    let refuse = dir.path().join("refuse");
    let connect = |timeout| {
        let transport = ssh_transport("/missing", search.clone(), timeout);
        block_on(transport.connected(&background())).unwrap_err()
    };
    fs::write(&refuse, "Permission denied (publickey).\n").unwrap();
    let error = connect(PATIENCE);
    assert_eq!(
        (error.api_status(), error.message()),
        (
            Some(422),
            "SSH configuration: Permission denied (publickey)."
        )
    );
    fs::write(
        &refuse,
        "ssh: connect to host builder: Connection refused\n",
    )
    .unwrap();
    let error = connect(PATIENCE);
    assert_eq!(
        error.message(),
        "worker unavailable: ssh: connect to host builder: Connection refused"
    );
    assert_eq!(error.api_status(), None);
    fs::remove_file(&refuse).unwrap();
    fs::write(dir.path().join("hang"), "").unwrap();
    let began = Instant::now();
    let error = connect(Duration::from_millis(200));
    assert!(error.is(Kind::DeadlineExceeded));
    assert!(began.elapsed() < Duration::from_secs(20));
    // Another caller's attempt holds the connection lock. The one before may
    // have ended before its process wrote anything.
    let attempts = || {
        fs::read_to_string(dir.path().join("log"))
            .unwrap_or_default()
            .lines()
            .count()
    };
    let before = attempts();
    let transport = ssh_transport("/missing", search, PATIENCE);
    let attempt = background();
    std::thread::scope(|scope| {
        scope.spawn(|| block_on(transport.connected(&attempt)).unwrap_err());
        wait_for("the attempt", || attempts() > before);
        let short = background().timeout(Duration::from_millis(20));
        let error = block_on(transport.health(&short, &Request::default())).unwrap_err();
        assert!(error.is(Kind::DeadlineExceeded));
        attempt.cancel();
    });
    let empty = scratch();
    let transport = ssh_transport("/missing", empty.path().into(), PATIENCE);
    let error = block_on(transport.connected(&background())).unwrap_err();
    assert_eq!(
        (error.api_status(), error.message()),
        (
            Some(422),
            "SSH configuration: exec: \"ssh\": executable file not found in $PATH"
        )
    );
}

#[test]
fn closing_does_not_wait_for_processes_ssh_left_behind() {
    let dir = scratch();
    let search = ssh_stand_in(dir.path());
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    let tool = dir.path().join("tools/ssh");
    let script = fs::read_to_string(&tool).unwrap();
    // A helper keeps the diagnostics open after ssh is gone.
    let helper = format!(
        "sleep 60 & echo $! > '{}/helper'; exec sleep 300",
        dir.path().display()
    );
    write_tool(&tool, &script.replacen("exec sleep 300", &helper, 1));
    let transport = ssh_transport(&endpoint.socket_text(), search, PATIENCE);
    block_on(transport.health(&background(), &Request::default())).unwrap();
    let read = || fs::read_to_string(dir.path().join("helper")).unwrap_or_default();
    wait_for("the helper", || read().ends_with('\n'));
    let helper = read();
    let began = Instant::now();
    transport.close();
    assert!(began.elapsed() < Duration::from_secs(20));
    signal_process(helper.trim().parse().unwrap(), "KILL");
}

#[test]
fn oversized_requests_are_refused_readably() {
    let worker = test_worker(1);
    let endpoint = Endpoint::worker(&worker);
    for size in [(1 << 20) + 1, (1 << 20) + (200 << 10), 3 << 20] {
        let mut stream = UnixStream::connect(&endpoint.socket).unwrap();
        write!(
            stream,
            "POST /jobs HTTP/1.1\r\nHost: unix\r\nContent-Length: {size}\r\n\r\n"
        )
        .unwrap();
        // The whole request is sent before anything is read.
        stream.write_all(&vec![b' '; size]).unwrap();
        let mut reply = [0; 64];
        let count = stream.read(&mut reply).unwrap();
        let reply = text(&reply[..count]);
        assert!(reply.starts_with("HTTP/1.1 400 "), "{size}: {reply}");
    }
}

#[test]
fn a_failed_synchronization_is_not_repeated() {
    let dir = scratch();
    let runs = dir.path().join("runs");
    let script = format!(
        "echo run >> '{}'; echo 'rsync: fork: Resource temporarily unavailable (11)' >&2; exit 14",
        runs.display()
    );
    let error = block_on(relay_jobs::job::transport::run_sync(
        &background(),
        "sh".as_ref(),
        &relay_jobs::process::arguments(["-c", &script]),
        &relay_jobs::paths::search_path(),
        None,
    ))
    .unwrap_err();
    assert_eq!(
        error.message(),
        "sync failed: exit status 14: rsync: fork: Resource temporarily unavailable (11)"
    );
    assert_eq!(fs::read_to_string(&runs).unwrap(), "run\n");
}

#[test]
fn locks_survive_their_owner_in_a_child() {
    let dir = scratch();
    let path = dir.path().join("lock");
    let lock = Lock::try_acquire(&path).unwrap();
    let mut command =
        relay_jobs::process::command("sleep".as_ref(), &relay_jobs::paths::search_path()).unwrap();
    command.arg("300");
    relay_jobs::job::transport::share_lock(&mut command, &lock).unwrap();
    let mut child = relay_jobs::process::spawn(&mut command, "sleep".as_ref()).unwrap();
    drop(command);
    drop(lock);
    let busy = Lock::try_acquire(&path).unwrap_err();
    assert!(busy.is(Kind::LockBusy));
    child.kill().unwrap();
    block_on(child.wait()).unwrap();
    wait_for("the child's copy to close", || {
        Lock::try_acquire(&path).is_ok()
    });
}
