//! Native launchd jobs on macOS.

use crate::error::{Error, Result};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct State {
    pub exists: bool,
    pub active: bool,
    pub pid: Option<u32>,
    /// The exit code, once the job has exited.
    pub exit_code: Option<i32>,
}

/// Reads a status dump. It also contains coalition and environment dictionaries
/// with their own state keys; only the job's direct properties count.
pub fn parse_state(output: &str) -> Result<State> {
    let mut state = State {
        exists: true,
        active: true,
        pid: None,
        exit_code: None,
    };
    let mut direct = None;
    let mut found = false;
    for line in output.split('\n') {
        let trimmed = line.trim_start_matches([' ', '\t']);
        let indent = &line[..line.len() - trimmed.len()];
        if indent.is_empty() || trimmed.trim().is_empty() {
            continue;
        }
        if *direct.get_or_insert(indent) != indent {
            continue;
        }
        let Some((key, value)) = trimmed.trim().split_once(" = ") else {
            continue;
        };
        match key {
            "pid" => state.pid = value.parse().ok(),
            "state" => {
                found = true;
                state.active = value != "not running" && value != "exited";
            }
            "last exit code" if value != "(never exited)" => {
                state.exit_code = Some(exit_number(value)?);
            }
            "last terminating signal" => {
                let (_, number) = value.split_once(": ").ok_or_else(|| {
                    Error::new(format!("invalid launchd terminating signal {value:?}"))
                })?;
                state.exit_code = Some(128 + exit_number(number)?);
            }
            _ => {}
        }
    }
    if found {
        Ok(state)
    } else {
        Err(Error::new("launchctl did not report the job's state"))
    }
}

/// launchctl annotates sysexits values, for example `78: EX_CONFIG`.
fn exit_number(value: &str) -> Result<i32> {
    let number = value.split(':').next().unwrap_or_default().trim();
    number
        .parse()
        .map_err(|error| Error::new(format!("invalid launchd exit status {value:?}: {error}")))
}

#[cfg(target_os = "macos")]
pub use native::*;

#[cfg(target_os = "macos")]
mod native {
    use super::{State, parse_state};
    use crate::{
        context::Context,
        error::{Error, Result},
        json, paths,
        process::{self, Capture},
    };
    use serde_json::{Map, Value};
    use std::{collections::BTreeMap, ffi::OsStr, fs, os::unix::fs::PermissionsExt, path::Path};

    #[derive(Clone, Debug, Default)]
    pub struct Spec {
        pub label: String,
        pub arguments: Vec<String>,
        pub directory: String,
        pub environment: BTreeMap<String, String>,
        pub stdout: String,
        pub stderr: String,
    }

    pub fn domain() -> String {
        format!("user/{}", rustix::process::getuid().as_raw())
    }

    fn target(label: &str) -> String {
        format!("{}/{label}", domain())
    }

    fn invoke(context: &Context, program: &str, args: &[&OsStr]) -> (Vec<u8>, Result<()>) {
        let output = process::output(
            context,
            program,
            args,
            &paths::search_path(),
            Capture::Combined,
        );
        let text = output.text();
        let result = output
            .result
            .map_err(|error| error.map(|why| format!("{program}: {why}: {}", text.trim())));
        (output.data, result)
    }

    /// Writes a property list, leaving its encoding and validation to plutil.
    pub fn write(context: &Context, path: &Path, spec: &Spec) -> Result<()> {
        let plutil = |args: &[&OsStr]| {
            let mut args = args.to_vec();
            args.push(path.as_os_str());
            invoke(context, "/usr/bin/plutil", &args).1
        };
        plutil(&["-create".as_ref(), "xml1".as_ref()])?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|error| Error::path("chmod", path, &error))?;
        let mut fields = Map::new();
        fields.insert("Label".into(), spec.label.clone().into());
        fields.insert("ProgramArguments".into(), spec.arguments.clone().into());
        fields.insert("RunAtLoad".into(), true.into());
        fields.insert("KeepAlive".into(), false.into());
        fields.insert("AbandonProcessGroup".into(), false.into());
        fields.insert("ExitTimeOut".into(), 10.into());
        fields.insert("Umask".into(), 63.into());
        // Callers wait on these user-requested commands. Background would let
        // macOS delay and throttle them whenever the worker is busy.
        fields.insert("ProcessType".into(), "Standard".into());
        fields.insert("LimitLoadToSessionType".into(), "Background".into());
        if !spec.environment.is_empty() {
            let environment: Map<String, Value> = spec
                .environment
                .iter()
                .map(|(key, value)| (key.clone(), value.clone().into()))
                .collect();
            fields.insert("EnvironmentVariables".into(), environment.into());
        }
        for (key, value) in [
            ("WorkingDirectory", &spec.directory),
            ("StandardOutPath", &spec.stdout),
            ("StandardErrorPath", &spec.stderr),
        ] {
            if !value.is_empty() {
                fields.insert(key.into(), value.clone().into());
            }
        }
        for (key, value) in &fields {
            let encoded = json::encode(value)?;
            plutil(&[
                "-insert".as_ref(),
                key.as_ref(),
                "-json".as_ref(),
                encoded.as_ref(),
            ])?;
        }
        plutil(&["-lint".as_ref()])
    }

    pub fn start(context: &Context, path: &Path) -> (Vec<u8>, Result<()>) {
        invoke(
            context,
            "/bin/launchctl",
            &["bootstrap".as_ref(), domain().as_ref(), path.as_os_str()],
        )
    }

    pub fn inspect(context: &Context, label: &str) -> Result<State> {
        let output = process::output(
            context,
            "/bin/launchctl",
            &["print", &target(label)],
            &paths::search_path(),
            Capture::Combined,
        );
        context.check()?;
        let text = output.text();
        match output.result {
            Ok(()) => parse_state(&text),
            Err(_) if text.contains("Could not find service") => Ok(State::default()),
            Err(error) => Err(error.map(|why| format!("inspect launchd job: {why}: {text}"))),
        }
    }

    pub fn stop(context: &Context, label: &str) -> (Vec<u8>, Result<()>) {
        match inspect(context, label) {
            Err(error) => return (Vec::new(), Err(error)),
            Ok(state) if !state.exists => return (Vec::new(), Ok(())),
            Ok(_) => {}
        }
        let (out, result) = invoke(
            context,
            "/bin/launchctl",
            &["bootout".as_ref(), target(label).as_ref()],
        );
        let Err(error) = result else {
            return (out, Ok(()));
        };
        match inspect(context, label) {
            Ok(state) if !state.exists => (out, Ok(())),
            Ok(_) => (out, Err(error)),
            Err(other) => (out, Err(error.join(other))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_dictionaries_never_override_the_job() {
        for (state, exit, active, code) in [
            ("not running", "last exit code = 0", false, Some(0)),
            ("running", "last exit code = (never exited)", true, None),
            (
                "not running",
                "last exit code = 78: EX_CONFIG",
                false,
                Some(78),
            ),
            (
                "exited",
                "last terminating signal = Terminated: 15",
                false,
                Some(143),
            ),
        ] {
            let dump = format!(
                "user/501/example = {{\n\tstate = {state}\n\t{exit}\n\tpath\n\n\tresource coalition = {{\n\t\tstate = active\n\t\tlast exit code = 99\n\t}}\n\tenvironment = {{\n\t\tstate = running\n\t}}\n}}\n"
            );
            for dump in [dump.clone(), dump.replace('\t', "  ")] {
                let parsed = parse_state(&dump).unwrap();
                assert_eq!(
                    parsed,
                    State {
                        exists: true,
                        active,
                        pid: None,
                        exit_code: code
                    }
                );
            }
        }
    }

    #[test]
    fn malformed_status_fails_explicitly() {
        for dump in [
            "",
            "job = {\n\tpid = 1\n}\n",
            "job = {\n\tstate = exited\n\tlast exit code = nope\n}\n",
            "job = {\n\tstate = exited\n\tlast terminating signal = nope\n}\n",
            "job = {\n\tstate = exited\n\tlast terminating signal = Terminated: nope\n}\n",
        ] {
            assert!(parse_state(dump).is_err(), "accepted {dump:?}");
        }
        assert!(!State::default().exists);
    }
}
