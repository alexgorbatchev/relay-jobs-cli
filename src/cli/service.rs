//! Installing background services.

use super::{Session, args::Parsed};
use crate::error::{Error, Result};

pub fn install(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let settings = session.settings(parsed)?;
    settings.retention.validate()?;
    let role = parsed.string("role").unwrap_or_default();
    if role != "coordinator" && role != "worker" {
        return Err(Error::new("role must be coordinator or worker"));
    }
    if role == "worker" && parsed.changed("worker-timeout") {
        return Err(Error::new(
            "--worker-timeout applies only to the coordinator role",
        ));
    }
    if role == "coordinator" && parsed.changed("slots") {
        return Err(Error::new("--slots applies only to the worker role"));
    }
    if settings.slots < 1 {
        return Err(Error::new("slots must be positive"));
    }
    native::install(session, parsed, &role)
}

#[cfg(not(target_os = "linux"))]
mod native {
    use super::{Error, Parsed, Result, Session};

    pub fn install(_: &mut Session, _: &Parsed, _: &str) -> Result<()> {
        Err(Error::new(
            "service install requires Linux; provision macOS workers with the native launchd installation procedure",
        ))
    }
}

#[cfg(target_os = "linux")]
mod native {
    use super::{super::settings::Settings, Error, Parsed, Result, Session};
    use crate::{
        durable, paths,
        process::{self, Capture},
    };
    use std::{
        env, fs,
        path::{Path, PathBuf},
    };

    fn base(variable: Option<std::ffi::OsString>, home: &Path, fallback: &str) -> PathBuf {
        variable
            .filter(|value| !value.is_empty())
            .map_or_else(|| paths::join(home, fallback), PathBuf::from)
    }

    fn text(path: &Path) -> String {
        path.to_string_lossy().into_owned()
    }

    fn valid_unit_name(name: &str) -> bool {
        let Some(stem) = name.strip_suffix(".service") else {
            return false;
        };
        stem.starts_with(|c: char| c.is_ascii_alphanumeric())
            && stem
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    }

    pub fn install(session: &mut Session, parsed: &Parsed, role: &str) -> Result<()> {
        let settings = session.settings(parsed)?;
        let home = paths::home()?;
        let config_home = base(env::var_os("XDG_CONFIG_HOME"), &home, ".config");
        let name = parsed
            .string("name")
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| format!("relay-jobs-{role}.service"));
        if !valid_unit_name(&name) {
            return Err(Error::new("invalid unit name"));
        }
        let binary = match parsed.text("binary").filter(|path| !path.is_empty()) {
            Some(binary) => paths::absolute(Path::new(binary))?,
            None => session.executable()?,
        };
        let data_home = base(env::var_os("XDG_DATA_HOME"), &home, ".local/share");
        let target = paths::join(&data_home, "relay-jobs/bin/relay-jobs");
        if text(&target).contains(|c: char| "'\"\\".contains(c) || c < ' ' || c == '\u{7f}') {
            return Err(Error::new(
                "systemd executable paths cannot contain quotes, backslashes, or control characters; choose another XDG_DATA_HOME",
            ));
        }
        let contents = fs::read(&binary).map_err(|error| Error::path("open", &binary, &error))?;
        let _lock = super::super::upgrade::acquire(&target.with_file_name("upgrade.lock"))?;
        durable::write_file(&target, &contents, 0o755)?;
        let search = paths::search_path();
        let command: Vec<String> = command(settings, parsed, &target, role)
            .iter()
            .map(|argument| unit_quote(argument))
            .collect();
        let unit = format!(
            "[Unit]\nDescription=Remote job {role}\n\n[Service]\nType=exec\nExecStart=:{}\nEnvironment={}\nRestart=on-failure\nRestartSec=2\nTimeoutStopSec=15\nUMask=0077\n\n[Install]\nWantedBy=default.target\n",
            command.join(" "),
            unit_quote(&format!("PATH={}", search.to_string_lossy()))
        );
        let unit_path = paths::join(&config_home, Path::new("systemd/user").join(&name));
        durable::write_file(&unit_path, unit.as_bytes(), 0o600)?;
        for args in [
            &["--user", "daemon-reload"][..],
            &["--user", "enable", "--now", &name],
            &["--user", "is-active", "--quiet", &name],
        ] {
            let output = process::output(
                &session.context,
                "systemctl",
                args,
                &search,
                Capture::Combined,
            );
            let text = output.text();
            output
                .result
                .map_err(|error| error.map(|why| format!("install service: {why}: {text}")))?;
        }
        session.out.print(&format!("service: {name} active\n"))
    }

    /// The service's command line. TOML settings stay live on restart, so only
    /// actual flag overrides persist.
    fn command(settings: &Settings, parsed: &Parsed, binary: &Path, role: &str) -> Vec<String> {
        let paths = &settings.paths;
        let mut args = vec![text(binary), role.to_owned(), "serve".to_owned()];
        // A missing default file is optional, so name it only when it exists.
        let missing = fs::metadata(&paths.config)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        if !missing || parsed.changed("config") {
            args.extend(["--config".to_owned(), text(&paths.config)]);
        }
        for (name, value) in [
            ("state", text(&paths.state)),
            ("cache", text(&paths.cache)),
            ("socket", text(&paths.socket)),
            ("worker-timeout", settings.worker_timeout.to_string()),
            ("log-retention", settings.retention.logs.to_string()),
            ("partial-retention", settings.retention.partials.to_string()),
            (
                "workspace-retention",
                settings.retention.workspaces.to_string(),
            ),
            ("cleanup-interval", settings.retention.interval.to_string()),
        ] {
            if parsed.changed(name) {
                args.extend([format!("--{name}"), value]);
            }
        }
        if role == "worker" && parsed.changed("slots") {
            args.extend(["--slots".to_owned(), settings.slots.to_string()]);
        }
        args
    }

    fn unit_quote(text: &str) -> String {
        let mut out = String::from("\"");
        for c in text.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '%' => out.push_str("%%"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn unit_names_and_quoting_are_safe() {
            for name in ["relay-jobs-worker.service", "a.b_c-1.service"] {
                assert!(valid_unit_name(name));
            }
            for name in ["../bad", ".service", "-x.service", "a b.service", "x.timer"] {
                assert!(!valid_unit_name(name), "{name}");
            }
            assert_eq!(
                unit_quote("a\\b\"c%d\n\r\te $x"),
                "\"a\\\\b\\\"c%%d\\n\\r\\te $x\""
            );
        }
    }
}
