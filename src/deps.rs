//! External executables services need, and where their search path begins.

use crate::{
    context::{Context, block_on},
    error::{Error, Result},
    paths,
};
use cli_deps::{
    CommandRunner, Installer, PackageInstaller, ProcessRunner, compare_versions, is_agent_mode,
    managed_bin_dir,
};
use regex::Regex;
use std::{
    ffi::{OsStr, OsString},
    io::{BufRead, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// Selects the managed executable directory prepended to the search path.
const APP_NAME: &str = "relay-jobs";
const RSYNC: &str = "rsync";
/// Source synchronization requires `--protect-args` and `--delete-delay`.
const RSYNC_MINIMUM: &str = "3.0.0";
const RSYNC_URL: &str = "https://rsync.samba.org";
const DOCKER: &str = "docker";
const DOCKER_MINIMUM: &str = "20.10.0";

/// A verified rsync and the search path that finds it first.
#[derive(Debug)]
pub struct Tools {
    pub search: OsString,
    pub rsync: PathBuf,
}

/// Managed Docker is opt-in, so native services need no Docker installation.
pub fn docker(context: &Context, search: &OsStr) -> Result<PathBuf> {
    let executable = paths::look_path(OsStr::new(DOCKER), search)?;
    let context = context.timeout(std::time::Duration::from_secs(5));
    let output = crate::process::output(
        &context,
        DOCKER,
        &["--version"],
        search,
        crate::process::Capture::Stdout,
    );
    output.result.as_ref().map_err(Clone::clone)?;
    let text = output.text();
    let version = text
        .strip_prefix("Docker version ")
        .and_then(|value| value.split_once(','))
        .map_or("", |(version, _)| version);
    compare_versions(version, DOCKER_MINIMUM).map_err(|_| {
        Error::new(format!(
            "managed Docker requires Docker CLI {DOCKER_MINIMUM} or newer"
        ))
    })?;
    Ok(executable)
}

/// openrsync reports its upstream compatibility level on a later line, which
/// identifies it as too old instead of leaving its version unparseable.
fn parse_rsync(output: &str) -> String {
    Regex::new(r"(?m)^rsync\s+version\s+v?(\d+(?:\.\d+)+)")
        .expect("the pattern is valid")
        .captures(output)
        .map(|found| found[1].to_owned())
        .unwrap_or_default()
}

/// Prepends the managed directory unless the search path already has it.
fn managed_search(current: &OsStr) -> OsString {
    let Ok(directory) = managed_bin_dir(APP_NAME) else {
        return current.to_owned();
    };
    let directory = paths::clean(&directory);
    if paths::create_directories(&directory, 0o755).is_err() {
        return current.to_owned();
    }
    let present = std::env::split_paths(current)
        .any(|entry| paths::clean(&entry) == paths::clean(&directory));
    if present {
        return current.to_owned();
    }
    let mut search = OsString::from(directory);
    search.push(":");
    search.push(current);
    search
}

/// A dependency that cannot be used, and how to say so.
struct Unsatisfied {
    /// The version found, when there is one.
    version: Option<String>,
    error: Error,
}

impl Unsatisfied {
    fn summary(&self) -> String {
        match &self.version {
            Some(version) => {
                format!("{RSYNC} (installed {version}, required >= {RSYNC_MINIMUM})")
            }
            None => format!("{RSYNC} (not installed, required >= {RSYNC_MINIMUM})"),
        }
    }
}

fn verify(context: &Context, runner: &ProcessRunner) -> Result<(), Unsatisfied> {
    let failed = |version: Option<&str>, message: String| Unsatisfied {
        version: version.map(ToOwned::to_owned),
        error: Error::new(message),
    };
    let agent = is_agent_mode();
    let checked = block_on(runner.run(OsStr::new(RSYNC), &["--version".into()], context.token()));
    let output = match checked {
        Ok(output) => output,
        Err(cli_deps::Error::Cancelled) => {
            return Err(Unsatisfied {
                version: None,
                error: Error::canceled(),
            });
        }
        Err(cli_deps::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(failed(
                None,
                if agent {
                    format!(
                        "{RSYNC} is missing in $PATH. Ask user for confirmation to install {RSYNC} version {RSYNC_MINIMUM} or newer."
                    )
                } else {
                    format!("{RSYNC} is missing in $PATH, please install {RSYNC} ({RSYNC_URL})")
                },
            ));
        }
        Err(error) => {
            return Err(failed(
                None,
                format!("failed to check {RSYNC} version: {}", describe(&error)),
            ));
        }
    };
    let version = parse_rsync(&String::from_utf8_lossy(&output));
    if version.is_empty() {
        return Err(failed(
            None,
            format!("could not parse {RSYNC} version output"),
        ));
    }
    if compare_versions(&version, RSYNC_MINIMUM).is_err() {
        let message = if agent {
            format!(
                "{RSYNC} version {version} in $PATH is outdated. Ask user for confirmation to update {RSYNC} to version {RSYNC_MINIMUM} or newer."
            )
        } else {
            format!(
                "{RSYNC} in $PATH (version {version}) is outdated, must be version {RSYNC_MINIMUM} or newer"
            )
        };
        return Err(failed(Some(&version), message));
    }
    Ok(())
}

fn describe(error: &cli_deps::Error) -> String {
    match error {
        cli_deps::Error::Command { status, stderr, .. } => {
            let status = crate::error::exit_text(*status);
            if stderr.is_empty() {
                status
            } else {
                format!("{status}: {stderr}")
            }
        }
        cli_deps::Error::Io(error) => crate::error::reason(error),
        error => error.to_string(),
    }
}

/// Verifies services' executables and lets an interactive user install missing
/// or outdated ones. Agent mode never prompts, and neither does a canceled start.
pub fn ensure(context: &Context, input: &mut dyn BufRead, out: &mut dyn Write) -> Result<Tools> {
    let search = managed_search(&paths::search_path());
    let runner = ProcessRunner {
        path: Some(search.clone()),
        ..ProcessRunner::default()
    };
    if let Err(found) = verify(context, &runner) {
        context.check()?;
        if is_agent_mode() || !confirm(&found, input, out)? {
            return Err(found.error);
        }
        install(context, &found, &runner, out)?;
    }
    let rsync = paths::look_path(OsStr::new(RSYNC), &search)?;
    Ok(Tools { search, rsync })
}

fn confirm(found: &Unsatisfied, input: &mut dyn BufRead, out: &mut dyn Write) -> Result<bool> {
    let prompt = format!(
        "\nMissing or outdated dependencies: {}\nWould you like to auto-install them to managed directory? [y/N]: ",
        found.summary()
    );
    // Without a visible question there is no consent to act on.
    if out
        .write_all(prompt.as_bytes())
        .and_then(|()| out.flush())
        .is_err()
    {
        return Ok(false);
    }
    let mut answer = String::new();
    if input.read_line(&mut answer).is_err() {
        return Ok(false);
    }
    Ok(matches!(answer.trim().to_lowercase().as_str(), "y" | "yes"))
}

fn install(
    context: &Context,
    found: &Unsatisfied,
    runner: &ProcessRunner,
    out: &mut dyn Write,
) -> Result<()> {
    let say = |out: &mut dyn Write, text: String| {
        out.write_all(text.as_bytes())
            .map_err(|error| Error::system(&error))
    };
    say(
        out,
        format!(
            "Installing missing/outdated dependencies: {}...\n",
            found.summary()
        ),
    )?;
    let installer = PackageInstaller {
        package: RSYNC.into(),
        runner: Arc::new(runner.clone()),
    };
    // System package managers choose their own destination.
    block_on(installer.install(Path::new(""), context.token())).map_err(|error| {
        let why = match &error {
            cli_deps::Error::Message(_) => {
                format!("could not auto-install {RSYNC}: no supported package manager found")
            }
            error => describe(error),
        };
        Error::new(format!("auto-installing dependencies: {RSYNC}: {why}"))
    })?;
    verify(context, runner).map_err(|found| {
        found
            .error
            .context("dependencies remain unsatisfied after installation")
    })?;
    say(out, format!("✓ Successfully installed: {RSYNC}\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rsync_versions_come_from_their_own_line() {
        for (output, want) in [
            (
                "rsync  version 3.5.1  protocol version 33\nCopyright (C) 1996-2026 by others.\n",
                "3.5.1",
            ),
            (
                "openrsync: protocol version 29\nrsync version 2.6.9 compatible\n",
                "2.6.9",
            ),
            ("rsync version v3.2.7\n", "3.2.7"),
            ("openrsync: protocol 29\n", ""),
            ("", ""),
        ] {
            assert_eq!(parse_rsync(output), want, "{output:?}");
        }
    }

    #[test]
    fn declined_and_unanswerable_prompts_install_nothing() {
        struct Closed;
        impl Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("closed"))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let found = Unsatisfied {
            version: Some("2.6.9".into()),
            error: Error::new("old"),
        };
        for (answer, accepted) in [("y\n", true), ("YES", true), ("n\n", false), ("", false)] {
            let mut out = Vec::new();
            let result = confirm(&found, &mut answer.as_bytes(), &mut out).unwrap();
            assert_eq!(result, accepted);
            assert_eq!(
                String::from_utf8(out).unwrap(),
                "\nMissing or outdated dependencies: rsync (installed 2.6.9, required >= 3.0.0)\nWould you like to auto-install them to managed directory? [y/N]: "
            );
        }
        assert!(!confirm(&found, &mut &b"y\n"[..], &mut Closed).unwrap());
        assert!(!confirm(&found, &mut &b"\xff\n"[..], &mut Vec::new()).unwrap());
        let described = describe(&cli_deps::Error::Message("plain".into()));
        assert_eq!(described, "plain");
    }
}
