//! Help screens, generated commands and the published usage skill.

mod common;

use cli_command_kit::{clap::Command, skill_omissions};
use common::*;
use relay_jobs::{
    cli::{command, help_options},
    paths,
};
use std::{collections::BTreeSet, fs, path::Path};

const ALERT: &str = "ALERT: Agents must read `AGENT=1 relay-jobs skill` before using this tool.\n";

const SKILL: &str = "Install the relay-jobs skill using the Skills CLI:

  npx skills add alexgorbatchev/relay-jobs-cli --skill relay-jobs

Skill:

  https://github.com/alexgorbatchev/relay-jobs-cli/tree/main/skills/relay-jobs
";

const SKILL_PATH: &str = "skills/relay-jobs/SKILL.md";

fn skill() -> String {
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(SKILL_PATH)).unwrap()
}

/// Every public command's path below the root.
fn command_paths() -> Vec<Vec<String>> {
    fn visit(command: &Command, path: &[String], out: &mut Vec<Vec<String>>) {
        out.push(path.to_vec());
        for child in command.get_subcommands().filter(|c| !c.is_hide_set()) {
            let mut path = path.to_vec();
            path.push(child.get_name().to_owned());
            visit(child, &path, out);
        }
    }
    let mut out = Vec::new();
    visit(&command(), &[], &mut out);
    out
}

#[test]
fn every_agent_screen_opens_with_the_skill_alert() {
    let cli = Cli::new();
    let paths = command_paths();
    assert_eq!(paths.len(), 22);
    let mut screens = Vec::new();
    for path in &paths {
        let mut flag = path.clone();
        flag.push("--help".into());
        let mut topic = vec!["help".to_owned()];
        topic.extend(path.iter().cloned());
        screens.extend([flag, topic]);
    }
    screens.extend(
        [
            &[][..],
            &["job"],
            &["worker"],
            &["coordinator"],
            &["service"],
            &["completion"],
            &["completion", "--help"],
            &["skill", "--help"],
            &["help", "--help"],
            &["-h"],
            &["job", "exec", "-h"],
        ]
        .iter()
        .map(|args| args.iter().map(|arg| (*arg).to_owned()).collect()),
    );
    for args in screens {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        for (mode, agent) in [("1", true), (" Yes ", true), ("0", false), ("", false)] {
            let output = cli.command(&args).env("AGENT", mode).output().unwrap();
            assert!(output.status.success(), "{args:?}");
            assert!(output.stderr.is_empty(), "{args:?}");
            let screen = text(&output.stdout);
            assert_eq!(screen.starts_with(ALERT), agent, "{args:?}\n{screen}");
        }
    }
}

#[test]
fn human_help_fits_its_width() {
    let cli = Cli::new();
    for columns in [None, Some("40"), Some("1"), Some("invalid")] {
        let mut command = cli.command(&["worker", "serve", "--help"]);
        if let Some(columns) = columns {
            command.env("COLUMNS", columns);
        }
        let width = match columns {
            Some("40") => 40,
            Some("1") => 1,
            _ => 80,
        };
        let screen = text(&command.output().unwrap().stdout);
        for line in screen.lines() {
            let words = line.split_whitespace().count();
            let cells = unicode_width::UnicodeWidthStr::width(line);
            assert!(cells <= width || words <= 2, "{width}: {line:?}");
        }
    }
    let agent = cli.agent(&["worker", "serve", "--help"]);
    assert!(text(&agent.stdout).contains("~/.config/relay-jobs/relay-jobs.toml"));
}

#[test]
fn help_states_effective_paths_and_types() {
    let cli = Cli::new();
    let screen = text(&cli.agent(&["worker", "serve", "--help"]).stdout);
    for line in [
        "  --state string: Service state directory; default from [paths] state when set (default: \"~/.local/state/relay-jobs-worker\")",
        "  --cache string: Worker workspace directory; default from [paths] cache when set (default: \"~/.cache/relay-jobs-worker\")",
        "  --slots int: Maximum concurrent jobs; default from [worker] slots when set (default: \"1\")",
        "  --log-retention duration: Keep completed job logs and artifacts for this long; 0 disables expiry; default from [retention] logs when set (default: \"168h0m0s\")",
        "  --partial-retention duration: Keep incomplete artifacts this long after a job ends; 0 disables early cleanup; default from [retention] partials when set (default: \"24h0m0s\")",
        "  - PATH: Finds rsync, native and required tools; jobs get it",
    ] {
        assert!(screen.lines().any(|printed| printed == line), "{screen}");
    }
    let output = cli
        .command(&["coordinator", "serve", "--help"])
        .env("AGENT", "1")
        .env("XDG_STATE_HOME", cli.path("elsewhere"))
        .output()
        .unwrap();
    let screen = text(&output.stdout);
    assert!(
        screen.contains("(default: \"~/elsewhere/relay-jobs\")"),
        "{screen}"
    );
    assert!(screen.contains("by default ~/elsewhere/relay-jobs/coordinator.sock"));
    let install = text(&cli.agent(&["service", "install", "--help"]).stdout);
    assert!(
        install.contains("usage: relay-jobs service install [OPTIONS] --role <role>"),
        "{install}"
    );
    assert!(
        install.contains("Required service role, coordinator or worker"),
        "{install}"
    );
    assert!(install.contains(
        "else ~/.local/state/relay-jobs, or ~/.local/state/relay-jobs-worker for --role worker"
    ));
    let root = text(&cli.run(&["--help"]).stdout);
    for hidden in ["execution", "sync", "completion", "skill"] {
        assert!(!root.contains(&format!("─ {hidden} ")), "{root}");
    }
}

#[test]
fn the_skill_command_is_offline_and_exact() {
    let cli = Cli::new();
    for mode in ["0", "1"] {
        let output = cli
            .command(&["skill"])
            .env("AGENT", mode)
            .env("XDG_CONFIG_HOME", "/missing")
            .output()
            .unwrap();
        assert_eq!(text(&output.stdout), SKILL);
        assert!(output.status.success() && output.stderr.is_empty());
    }
    if let Ok(full) = fs::File::options().write(true).open("/dev/full") {
        let output = cli.command(&["skill"]).stdout(full).output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(text(&output.stderr).starts_with(
            "[ERROR] writing the skill: write /dev/stdout: no space left on device\n"
        ));
    }
    let missing = cli.run(&["skill", "install"]);
    assert_eq!(missing.status.code(), Some(1));
    let taken = cli.path("skills");
    fs::create_dir_all(taken.join("relay-jobs")).unwrap();
    let taken = taken.to_str().unwrap();
    let output = cli.run(&["skill", "install", taken]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let url = SKILL.trim().lines().last().unwrap().trim();
    assert!(url.ends_with(&format!(
        "main/{}",
        SKILL_PATH.trim_end_matches("/SKILL.md")
    )));
    assert!(skill().contains("\nname: relay-jobs\n"));
}

#[test]
fn completions_cover_every_shell() {
    let cli = Cli::new();
    for shell in ["bash", "elvish", "fish", "powershell", "zsh"] {
        for extra in [&[][..], &["--no-descriptions"]] {
            let mut args = vec!["completion", shell];
            args.extend(extra);
            let output = cli.run(&args);
            assert!(output.status.success(), "{output:?}");
            assert!(text(&output.stdout).contains("relay-jobs"));
        }
    }
    let extra = cli.run(&["completion", "bash", "extra"]);
    assert_eq!(
        text(&extra.stderr),
        "[ERROR] unknown command \"extra\" for \"relay-jobs completion bash\"\n"
    );
    if let Ok(full) = fs::File::options().write(true).open("/dev/full") {
        let output = cli
            .command(&["completion", "bash"])
            .stdout(full)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
    }
}

#[test]
fn the_skill_documents_the_whole_interface() {
    // Path defaults depend on the environment; the skill states the usual ones.
    let home = paths::home().unwrap().display().to_string();
    let text = skill();
    let missing: Vec<_> = skill_omissions(&command(), &help_options(), &text)
        .into_iter()
        .filter(|omission| !omission.contains(&home))
        // One section covers help on every command.
        .filter(|omission| !omission.starts_with("command relay-jobs help "))
        .collect();
    assert!(missing.is_empty(), "{}", missing.join("\n"));
    for path in command_paths() {
        let mut name = "relay-jobs".to_owned();
        for part in &path {
            name.push_str(&format!(" {part}"));
        }
        assert!(
            text.lines()
                .any(|line| line.starts_with(&format!("## `{name}"))),
            "no section for {name}"
        );
    }
}

#[test]
fn help_declares_every_environment_variable_read() {
    fn sources(dir: &Path, out: &mut Vec<String>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, out);
            } else {
                let text = fs::read_to_string(&path).unwrap();
                out.push(text.split("#[cfg(test)]").next().unwrap().to_owned());
            }
        }
    }
    let mut texts = Vec::new();
    sources(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut texts,
    );
    let read =
        regex::Regex::new(r#"var(?:_os)?\(\s*"([A-Z_]+)"|"((?:XDG_[A-Z_]+|TMPDIR))""#).unwrap();
    let names: BTreeSet<String> = texts
        .iter()
        .flat_map(|text| read.captures_iter(text))
        .map(|found| found.get(1).or(found.get(2)).unwrap().as_str().to_owned())
        .collect();
    assert!(names.len() >= 7, "{names:?}");
    let declared: BTreeSet<String> = help_options()
        .catalog
        .values()
        .flat_map(|info| info.env.iter().map(|spec| spec.name.clone()))
        .collect();
    for name in names {
        assert!(declared.contains(&name), "help does not declare {name}");
    }
    let cli = Cli::new();
    for (path, info) in help_options().catalog {
        let args: Vec<&str> = path.split(' ').skip(1).chain(["--help"]).collect();
        let screen = text(&cli.agent(&args).stdout);
        for spec in info.env {
            assert!(
                screen.contains(&format!("  - {}: {}\n", spec.name, spec.description)),
                "{path} omits {}",
                spec.name
            );
        }
    }
}
