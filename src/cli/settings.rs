//! Effective settings: explicit flags first, then TOML, then role defaults.

use super::args::Parsed;
use crate::{
    duration::Span,
    error::{Error, Kind, Result},
    job::{
        config::{Config, Retention, read_config, resolve_config_path},
        model::{Paths, Role, default_paths},
    },
    paths,
};
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct Settings {
    pub paths: Paths,
    pub config: Config,
    pub worker_timeout: Span,
    pub slots: i64,
    pub retention: Retention,
}

/// The service whose defaults a command resolves. Clients use the coordinator's.
fn role(parsed: &Parsed) -> Role {
    match parsed.path.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["worker", "serve"] => Role::Worker,
        ["service", "install"] if parsed.text("role").is_some_and(|role| role == "worker") => {
            Role::Worker
        }
        _ => Role::Coordinator,
    }
}

impl Settings {
    pub fn resolve(parsed: &Parsed) -> Result<Self> {
        let role = role(parsed);
        let defaults = default_paths(role);
        let given = |name: &str, default: &Path| -> Result<PathBuf> {
            absolute(parsed.text(name).map_or(default, Path::new))
        };
        let config_path = given("config", &defaults.config)?;
        let state = given("state", &defaults.state)?;
        let cache = given("cache", &defaults.cache)?;
        let socket = parsed
            .text("socket")
            .map(|socket| absolute(Path::new(socket)))
            .transpose()?;
        let mut config = match read_config(&config_path) {
            Ok(config) => config,
            // The default file is optional; a selected one is not.
            Err(error) if error.is(Kind::NotFound) && !parsed.changed("config") => {
                Config::default()
            }
            Err(error) => return Err(error),
        };
        let worker_timeout = match parsed.duration("worker-timeout") {
            Some(timeout) => timeout,
            None => config.coordinator.timeout()?,
        };
        if !worker_timeout.is_positive() {
            return Err(Error::new("worker-timeout must be positive"));
        }
        config.coordinator.worker_timeout = Some(worker_timeout.to_string());
        for source in &mut config.coordinator.priority_sources {
            let resolved = resolve_config_path(source, &config_path)?;
            // Jobs name their source without symlinks.
            let real = paths::resolve_symlinks(&resolved);
            let directory = real.unwrap_or_else(|_| paths::clean(&resolved));
            *source = directory.to_string_lossy().into_owned();
        }
        let configured = |flag: &str, value: &str, current: PathBuf| -> Result<PathBuf> {
            if value.is_empty() || parsed.changed(flag) {
                return Ok(current);
            }
            resolve_config_path(value, &config_path)
        };
        let state = configured("state", &config.paths.state, state)?;
        let cache = configured("cache", &config.paths.cache, cache)?;
        let socket = match socket {
            Some(socket) => socket,
            None => configured("socket", &config.paths.socket, role.socket(&state))?,
        };
        let mut retention = config.retention.resolve(Retention::default())?;
        for (name, value) in [
            ("log-retention", &mut retention.logs),
            ("partial-retention", &mut retention.partials),
            ("workspace-retention", &mut retention.workspaces),
            ("cleanup-interval", &mut retention.interval),
        ] {
            if let Some(span) = parsed.duration(name) {
                *value = span;
            }
        }
        Ok(Self {
            paths: Paths {
                state,
                cache,
                socket,
                config: config_path,
            },
            slots: parsed.int("slots").or(config.worker.slots).unwrap_or(1),
            config,
            worker_timeout,
            retention,
        })
    }
}

fn absolute(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(Error::new("service paths must be nonempty"));
    }
    paths::absolute(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::args::Value;
    use std::{collections::HashMap, fs, os::unix::fs::symlink};

    #[test]
    fn priority_sources_name_real_directories_beside_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        fs::create_dir(root.join("real")).unwrap();
        symlink(root.join("real"), root.join("link")).unwrap();
        let config = root.join("relay-jobs.toml");
        let text = "[coordinator]\npriority_sources = [\"link\", \"./later/\", \"/deploy\"]\n";
        fs::write(&config, text).unwrap();
        let parsed = Parsed {
            path: vec!["coordinator".into(), "serve".into()],
            flags: HashMap::from([("config".into(), Value::Text(config.into()))]),
            operands: Vec::new(),
        };
        let settings = Settings::resolve(&parsed).unwrap();
        let want = [root.join("real"), root.join("later"), "/deploy".into()];
        let sources = settings.config.coordinator.priority_sources;
        assert_eq!(sources.iter().map(Path::new).collect::<Vec<_>>(), want);
    }
}
