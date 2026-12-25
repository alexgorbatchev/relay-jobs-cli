//! Service installation, against a stand-in for systemctl.
#![cfg(target_os = "linux")]

mod common;

use common::*;
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
};

/// A command line whose systemctl only records its arguments.
fn installer() -> Cli {
    let mut cli = Cli::new();
    let tools = cli.path("tools \"quoted\" $x %y");
    fs::create_dir(&tools).unwrap();
    write_tool(
        &tools.join("systemctl"),
        &format!(
            "#!/bin/sh\necho \"$*\" >> '{0}/calls'\n[ ! -e '{0}/fail' ] || {{ echo refused; exit 3; }}\n",
            cli.home.path().display()
        ),
    );
    cli.search = tools.into();
    cli
}

fn unit(cli: &Cli, name: &str) -> String {
    fs::read_to_string(cli.path(".config/systemd/user").join(name)).unwrap()
}

#[test]
fn installation_writes_the_binary_and_unit() {
    let cli = installer();
    let home = cli.home.path().display().to_string();
    let output = cli.agent(&["service", "install", "--role", "worker"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        text(&output.stdout),
        "service: relay-jobs-worker.service active\n"
    );
    let installed = cli.path(".local/share/relay-jobs/bin/relay-jobs");
    assert!(fs::read(&installed).unwrap() == fs::read(BINARY).unwrap());
    assert_eq!(fs::metadata(&installed).unwrap().mode() & 0o777, 0o755);
    assert_eq!(
        unit(&cli, "relay-jobs-worker.service"),
        format!(
            "[Unit]\nDescription=Remote job worker\n\n[Service]\nType=exec\nExecStart=:\"{home}/.local/share/relay-jobs/bin/relay-jobs\" \"worker\" \"serve\"\nEnvironment=\"PATH={home}/tools \\\"quoted\\\" $x %%y\"\nRestart=on-failure\nRestartSec=2\nTimeoutStopSec=15\nUMask=0077\n\n[Install]\nWantedBy=default.target\n"
        )
    );
    let path = cli.path(".config/systemd/user/relay-jobs-worker.service");
    assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o600);
    assert_eq!(
        fs::read_to_string(cli.path("calls")).unwrap(),
        "--user daemon-reload\n--user enable --now relay-jobs-worker.service\n--user is-active --quiet relay-jobs-worker.service\n"
    );
}

#[test]
fn only_explicit_overrides_are_persisted() {
    let cli = installer();
    let home = cli.home.path().display().to_string();
    let config = cli.path("c.toml");
    fs::write(&config, "[worker]\nslots = 4\n[paths]\nstate = \"toml\"\n").unwrap();
    let config = config.to_str().unwrap();
    let command = |name: &str| {
        let unit = unit(&cli, name);
        let line = unit
            .lines()
            .find(|line| line.starts_with("ExecStart"))
            .unwrap();
        line.split_once("relay-jobs/bin/relay-jobs\" ")
            .unwrap()
            .1
            .to_owned()
    };
    let install = |args: &[&str]| {
        let mut all = vec!["service", "install", "--config", config];
        all.extend(args);
        let output = cli.run(&all);
        assert!(output.status.success(), "{output:?}");
    };
    install(&[
        "--role",
        "worker",
        "--name",
        "a.service",
        "--binary",
        "c.toml",
    ]);
    assert_eq!(
        command("a.service"),
        format!("\"worker\" \"serve\" \"--config\" \"{home}/c.toml\"")
    );
    let installed = cli.path(".local/share/relay-jobs/bin/relay-jobs");
    assert_eq!(fs::read(installed).unwrap(), fs::read(config).unwrap());
    install(&[
        "--role",
        "worker",
        "--name",
        "b.service",
        "--state",
        "st",
        "--cache",
        "/ca%che",
        "--socket",
        "so ck",
        "--slots",
        "0x2",
        "--log-retention=90m",
        "--partial-retention=2h",
        "--workspace-retention=0",
        "--cleanup-interval=10ms",
    ]);
    assert_eq!(
        command("b.service"),
        format!(
            "\"worker\" \"serve\" \"--config\" \"{home}/c.toml\" \"--state\" \"{home}/st\" \"--cache\" \"/ca%%che\" \"--socket\" \"{home}/so ck\" \"--log-retention\" \"1h30m0s\" \"--partial-retention\" \"2h0m0s\" \"--workspace-retention\" \"0s\" \"--cleanup-interval\" \"10ms\" \"--slots\" \"2\""
        )
    );
    install(&[
        "--role",
        "coordinator",
        "--name",
        "c.service",
        "--worker-timeout",
        "1500ms",
    ]);
    assert_eq!(
        command("c.service"),
        format!(
            "\"coordinator\" \"serve\" \"--config\" \"{home}/c.toml\" \"--worker-timeout\" \"1.5s\""
        )
    );
}

#[test]
fn failed_installations_are_reported() {
    for mode in [
        "data parent file",
        "data read only",
        "target directory",
        "config parent file",
        "unit directory",
        "missing systemctl",
        "failing systemctl",
        "unsupported executable path",
        "missing home",
    ] {
        if mode == "data read only" && root_user() {
            continue;
        }
        let mut cli = installer();
        let data = cli.path("data");
        let config = cli.path("config");
        let bin = data.join("relay-jobs/bin");
        let mut data_home = data.clone();
        match mode {
            "unsupported executable path" => data_home = cli.path("quotes\""),
            "data parent file" => fs::write(&data, "").unwrap(),
            "data read only" => {
                fs::create_dir_all(&bin).unwrap();
                fs::set_permissions(&bin, fs::Permissions::from_mode(0o500)).unwrap();
            }
            "target directory" => fs::create_dir_all(bin.join("relay-jobs")).unwrap(),
            "config parent file" => fs::write(&config, "").unwrap(),
            "unit directory" => {
                fs::create_dir_all(config.join("systemd/user/test.service")).unwrap();
            }
            "missing systemctl" => cli.search = cli.path("nowhere").into(),
            "failing systemctl" => fs::write(cli.path("fail"), "").unwrap(),
            _ => {}
        }
        let args = [
            "service",
            "install",
            "--role",
            "worker",
            "--name",
            "test.service",
        ];
        let mut command = cli.command(&args);
        command
            .env("XDG_DATA_HOME", &data_home)
            .env("XDG_CONFIG_HOME", &config);
        if mode == "missing home" {
            command.env("HOME", "");
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{mode}");
        assert!(output.stdout.is_empty(), "{mode}");
        let reason = text(&output.stderr);
        match mode {
            "failing systemctl" => assert_eq!(
                reason,
                "[ERROR] install service: exit status 3: refused\n\n"
            ),
            "missing home" => assert_eq!(reason, "[ERROR] $HOME is not defined\n"),
            "unsupported executable path" => {
                assert!(reason.contains("choose another XDG_DATA_HOME"), "{reason}");
            }
            _ => assert!(reason.starts_with("[ERROR] "), "{mode}: {reason}"),
        }
        if mode == "data read only" {
            fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
}

#[test]
fn upgrade_without_managed_services_is_a_noop() {
    let cli = Cli::new();
    let output = cli.run(&["service", "upgrade", "--detach"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        text(&output.stdout),
        "No managed Relay Jobs services on this host\n"
    );
    assert!(!cli.path(".local/share/relay-jobs").exists());
}

#[test]
fn detached_upgrade_restores_open_dispatch() {
    detached_upgrade(false);
}

#[test]
fn detached_upgrade_preserves_operator_pause() {
    detached_upgrade(true);
}

fn detached_upgrade(paused: bool) {
    use relay_jobs::job::{
        model::{Health, PROTOCOL},
        server::Response,
    };
    use std::{
        path::{Path, PathBuf},
        process::{Child, Command, Stdio},
        sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        },
    };

    // The manager shim controls only test-owned daemons and never calls systemd.
    struct Running {
        pids: Vec<PathBuf>,
        original: Vec<Child>,
    }

    impl Drop for Running {
        fn drop(&mut self) {
            for file in &self.pids {
                if let Ok(pid) = fs::read_to_string(file)
                    && let Ok(pid) = pid.trim().parse()
                    && let Some(pid) = rustix::process::Pid::from_raw(pid)
                {
                    let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
                }
            }
            for child in &mut self.original {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    fn pid_file(home: &Path, role: &str) -> PathBuf {
        home.join(format!("relay-jobs-{role}.service.pid"))
    }

    let mut cli = Cli::new();
    let tools = cli.path("manager");
    fs::create_dir(&tools).unwrap();
    let mut search = vec![tools.clone()];
    search.extend(std::env::split_paths(&cli.search));
    cli.search = std::env::join_paths(search).unwrap();
    write_tool(
        &tools.join("systemctl"),
        r#"#!/bin/sh
set -eu
case "$2" in
  show)
    cat "$HOME/$5.pid"
    ;;
  restart)
    role=${3#relay-jobs-}
    role=${role%.service}
    sync_file="$HOME/$3.pid"
    kill -TERM "$(cat "$sync_file")"
    while [ -S "$HOME/$role.sock" ]; do sleep 0.01; done
    "$HOME/.local/share/relay-jobs/bin/relay-jobs" "$role" serve --socket "$HOME/$role.sock" </dev/null >"$HOME/$role.log" 2>&1 &
    echo "$!" >"$sync_file"
    ;;
esac
"#,
    );

    let target = cli.path(".local/share/relay-jobs/bin/relay-jobs");
    let profile = cli.path(".config/relay-jobs/relay-jobs.toml");
    let protocol = Arc::new(AtomicI64::new(PROTOCOL + 1));
    let peer = Endpoint::new({
        let protocol = protocol.clone();
        Arc::new(move |_| {
            Response::json(&Health {
                protocol: protocol.load(Ordering::Relaxed),
                ..Health::default()
            })
        })
    });
    fs::create_dir_all(profile.parent().unwrap()).unwrap();
    fs::write(
        &profile,
        format!(
            "[[workers]]\nname = \"test-worker\"\nsocket = \"{}\"\n\
             [[workers]]\nname = \"peer\"\nsocket = \"{}\"\n",
            cli.path("worker.sock").display(),
            peer.socket_text()
        ),
    )
    .unwrap();
    let mut running = Running {
        pids: Vec::new(),
        original: Vec::new(),
    };
    for role in ["coordinator", "worker"] {
        let socket = cli.path(&format!("{role}.sock"));
        let output = cli.run(&[
            "service",
            "install",
            "--role",
            role,
            "--socket",
            socket.to_str().unwrap(),
        ]);
        assert!(output.status.success(), "{output:?}");
    }

    // An ELF with trailing data still executes. Make the existing build differ
    // so this exercises the replacement path without depending on a download.
    // Write from another process so concurrent tests cannot inherit the file
    // open for writing and prevent it from executing.
    assert!(
        Command::new("sh")
            .args(["-c", r#"printf '%s' 'previous build' >> "$1""#, "sh"])
            .arg(&target)
            .status()
            .unwrap()
            .success()
    );
    for role in ["coordinator", "worker"] {
        let socket = cli.path(&format!("{role}.sock"));
        let log = cli.path(&format!("{role}.log"));
        let mut child = Command::new(&target)
            .args([role, "serve", "--socket", socket.to_str().unwrap()])
            .env_clear()
            .env("HOME", cli.home.path())
            .env("PATH", &cli.search)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let file = pid_file(cli.home.path(), role);
        fs::write(&file, child.id().to_string()).unwrap();
        wait_for("service socket", || {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{role} exited: {}",
                fs::read_to_string(&log).unwrap()
            );
            socket.exists()
        });
        running.pids.push(file);
        running.original.push(child);
    }

    let socket = cli.path("coordinator.sock");
    let socket = socket.to_str().unwrap();
    let rejected = cli.run(&["service", "upgrade"]);
    assert!(!rejected.status.success(), "{rejected:?}");
    assert!(text(&rejected.stderr).contains("peer uses protocol"));
    let status = cli.agent(&["coordinator", "status", "--socket", socket]);
    assert!(text(&status.stdout).contains("\"paused\":false"));
    assert!(fs::read(&target).unwrap().ends_with(b"previous build"));
    protocol.store(PROTOCOL, Ordering::Relaxed);
    if paused {
        let pause = cli.agent(&["coordinator", "pause", "--wait", "--socket", socket]);
        assert!(pause.status.success(), "{pause:?}");
    }
    let output = cli.run(&["service", "upgrade", "--detach"]);
    assert!(output.status.success(), "{output:?}");
    assert!(text(&output.stdout).contains("Service upgrade started"));
    let log = target.with_file_name("upgrade.log");
    wait_for("upgrade finished", || {
        let status = fs::read_to_string(&log).unwrap_or_default();
        assert!(
            !status.contains("[ERROR]") && !status.contains("panicked"),
            "{status}"
        );
        status.contains("Service upgrade complete")
    });
    assert!(fs::read(&target).unwrap() == fs::read(BINARY).unwrap());
    for (file, child) in running.pids.iter().zip(&running.original) {
        assert_ne!(
            fs::read_to_string(file).unwrap().trim(),
            child.id().to_string()
        );
    }
    let status = cli.agent(&["coordinator", "status", "--socket", socket]);
    assert!(status.status.success(), "{status:?}");
    assert!(text(&status.stdout).contains(&format!("\"paused\":{paused}")));
    assert!(!target.with_file_name("upgrade-candidate").exists());
}
