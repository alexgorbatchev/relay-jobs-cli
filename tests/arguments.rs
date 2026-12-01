//! Argument handling recorded from the Go implementation, release 1.0.4 with the
//! later submission diagnostics. Every entry holds for human and agent output.
#![cfg(target_os = "linux")]

mod common;

use common::*;
use serde::Deserialize;
use std::{fs, process::Output};

const JOB: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Deserialize)]
struct Case {
    args: Vec<String>,
    code: i32,
    /// `HELP` stands for a help screen, whose layout is not recorded.
    #[serde(default)]
    stdout: String,
    #[serde(default)]
    stderr: String,
}

fn prepare(cli: &Cli) {
    let write = |name: &str, text: &str| fs::write(cli.path(name), text).unwrap();
    fs::create_dir(cli.path("src")).unwrap();
    fs::create_dir(cli.path("work")).unwrap();
    write(
        "src/relay-jobs.toml",
        "[jobs.ok]\ncommand=[\"true\"]\n[jobs.bad]\ncommand=[]\n[jobs.cwd]\ncommand=[\"true\"]\ncwd=\"../x\"\n",
    );
    write("broken.toml", "[worker]\nslot=2\n");
    write("neg.toml", "[retention]\nlogs=\"-1h\"\n");
    write("bad.toml", "[retention]\nlogs=\"7d\"\n");
    write("ws.toml", "[[workers]]\nname=\"a b\"\nsocket=\"/x\"\n");
    write("slots.toml", "[worker]\nslots=0\n");
    write("upper.toml", "[Worker]\nSlots=0\n");
}

/// Generated job IDs differ between runs.
fn normalized(text: &[u8]) -> String {
    let text = common::text(text);
    let pattern = regex::Regex::new(r"\b[a-f0-9]{32}\b").unwrap();
    pattern
        .replace_all(&text, |found: &regex::Captures<'_>| {
            if &found[0] == JOB { JOB } else { "ID" }.to_owned()
        })
        .into_owned()
}

fn is_help(text: &str) -> bool {
    text.starts_with("ALERT: ") || text.contains("Usage:")
}

#[test]
fn argument_handling_matches_the_recorded_behavior() {
    let cases: Vec<Case> = serde_json::from_str(include_str!("fixtures/arguments.json")).unwrap();
    assert!(cases.len() > 100);
    let mut differences = Vec::new();
    for case in &cases {
        for agent in ["0", "1"] {
            let mut cli = Cli::new();
            cli.search = "/usr/bin:/bin".into();
            prepare(&cli);
            let home = cli.home.path().to_str().unwrap().to_owned();
            let args: Vec<String> = case
                .args
                .iter()
                .map(|arg| arg.replace("$HOME", &home))
                .collect();
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let output: Output = cli
                .command(&args)
                .env("AGENT", agent)
                .current_dir(cli.path("work"))
                .output()
                .unwrap();
            let mut stdout = normalized(&output.stdout);
            if is_help(&stdout) {
                stdout = "HELP".into();
            }
            let want_stdout = case.stdout.replace("$VERSION", env!("CARGO_PKG_VERSION"));
            let want_stderr = if agent == "1" {
                case.stderr.replace("[ERROR]", "ERR:")
            } else {
                case.stderr.clone()
            };
            let got = (output.status.code(), stdout, normalized(&output.stderr));
            let want = (Some(case.code), want_stdout, want_stderr);
            if got != want {
                differences.push(format!(
                    "AGENT={agent} {:?}\n  want {want:?}\n  got  {got:?}",
                    case.args
                ));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
