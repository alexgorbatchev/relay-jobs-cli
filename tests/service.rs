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
        "--workspace-retention=0",
        "--cleanup-interval=10ms",
    ]);
    assert_eq!(
        command("b.service"),
        format!(
            "\"worker\" \"serve\" \"--config\" \"{home}/c.toml\" \"--state\" \"{home}/st\" \"--cache\" \"/ca%%che\" \"--socket\" \"{home}/so ck\" \"--log-retention\" \"1h30m0s\" \"--workspace-retention\" \"0s\" \"--cleanup-interval\" \"10ms\" \"--slots\" \"2\""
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
