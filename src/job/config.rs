//! Strict TOML user and project configuration.

use super::model::{Spec, WORKER_TIMEOUT};
use crate::{
    duration::Span,
    error::{Error, Result},
    json::{self, Shape, Shaped},
    paths,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct WorkerConfig {
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub host: String,
    pub socket: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// Skip assigning new jobs when 15-second host CPU usage is at or above this percentage (1..=100).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cpu_percent: Option<u8>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct PathConfig {
    pub state: String,
    pub cache: String,
    pub socket: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct WorkerSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slots: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docker_socket: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct CoordinatorSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_timeout: Option<String>,
    /// Directories whose jobs go ahead of other waiting jobs, with everything
    /// below them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub priority_sources: Vec<String>,
}

impl CoordinatorSettings {
    pub fn timeout(&self) -> Result<Span> {
        let Some(text) = &self.worker_timeout else {
            return Ok(WORKER_TIMEOUT.into());
        };
        Span::parse(text)
            .ok()
            .filter(|timeout| timeout.is_positive())
            .ok_or_else(|| Error::new("coordinator.worker_timeout must be a positive duration"))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct RetentionSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partials: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspaces: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval: Option<String>,
}

impl RetentionSettings {
    pub fn resolve(&self, defaults: Retention) -> Result<Retention> {
        let parse = |name: &str, value: &Option<String>, default: Span| match value {
            Some(text) => Span::parse(text)
                .map_err(|reason| Error::new(format!("retention.{name}: {reason}"))),
            None => Ok(default),
        };
        let retention = Retention {
            logs: parse("logs", &self.logs, defaults.logs)?,
            partials: parse("partials", &self.partials, defaults.partials)?,
            workspaces: parse("workspaces", &self.workspaces, defaults.workspaces)?,
            interval: parse("interval", &self.interval, defaults.interval)?,
        };
        retention.validate()?;
        Ok(retention)
    }
}

/// Bounds disposable data. Receipts, execution markers and locks never expire.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retention {
    pub logs: Span,
    pub partials: Span,
    pub workspaces: Span,
    pub interval: Span,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            logs: Span::from_hours(7 * 24),
            partials: Span::from_hours(24),
            workspaces: Span::from_hours(30 * 24),
            interval: Span::from_hours(1),
        }
    }
}

impl Retention {
    pub fn validate(&self) -> Result<()> {
        if self.logs.is_negative()
            || self.partials.is_negative()
            || self.workspaces.is_negative()
            || !self.interval.is_positive()
        {
            return Err(Error::new(
                "retention periods must be nonnegative and cleanup interval must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub coordinator: CoordinatorSettings,
    pub paths: PathConfig,
    pub worker: WorkerSettings,
    pub retention: RetentionSettings,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<WorkerConfig>,
}

impl Shaped for Config {
    const SHAPE: Shape = Shape::Object(&[
        (
            "coordinator",
            Shape::Object(&[
                ("worker_timeout", Shape::Leaf),
                ("priority_sources", Shape::List(&Shape::Leaf)),
            ]),
        ),
        (
            "paths",
            Shape::Object(&[
                ("state", Shape::Leaf),
                ("cache", Shape::Leaf),
                ("socket", Shape::Leaf),
            ]),
        ),
        (
            "worker",
            Shape::Object(&[("slots", Shape::Leaf), ("docker_socket", Shape::Leaf)]),
        ),
        (
            "retention",
            Shape::Object(&[
                ("logs", Shape::Leaf),
                ("partials", Shape::Leaf),
                ("workspaces", Shape::Leaf),
                ("interval", Shape::Leaf),
            ]),
        ),
        (
            "workers",
            Shape::List(&Shape::Object(&[
                ("name", Shape::Leaf),
                ("host", Shape::Leaf),
                ("socket", Shape::Leaf),
                ("labels", Shape::List(&Shape::Leaf)),
                ("max_cpu_percent", Shape::Leaf),
            ])),
        ),
    ]);
}

/// Reusable commands in a project's own file.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Project {
    pub jobs: BTreeMap<String, Spec>,
}

impl Shaped for Project {
    const SHAPE: Shape = Shape::Object(&[("jobs", Shape::Map(&Spec::FIELDS))]);
}

pub fn read_config(path: &Path) -> Result<Config> {
    let config: Config = json::read_toml(path)?;
    if config.worker.slots.is_some_and(|slots| slots < 1) {
        return Err(Error::new("worker.slots must be positive"));
    }
    if config
        .worker
        .docker_socket
        .as_ref()
        .is_some_and(String::is_empty)
    {
        return Err(Error::new(
            "worker.docker_socket must be a nonempty Unix socket path",
        ));
    }
    config.coordinator.timeout()?;
    if config.coordinator.priority_sources.contains(&String::new()) {
        return Err(Error::new(
            "coordinator.priority_sources must be nonempty directory paths",
        ));
    }
    config.retention.resolve(Retention::default())?;
    let mut names = HashSet::new();
    for worker in &config.workers {
        let valid = worker.name != "local"
            && valid_name(&worker.name)
            && worker.socket.starts_with('/')
            && !worker.host.contains([' ', '\t', '\n', '\r', ':'])
            && !worker.host.starts_with('-')
            && names.insert(&worker.name);
        if !valid {
            return Err(Error::new(format!(
                "invalid or duplicate worker {:?}",
                worker.name
            )));
        }
        if worker
            .max_cpu_percent
            .is_some_and(|limit| limit == 0 || limit > 100)
        {
            return Err(Error::new(format!(
                "worker {:?} max_cpu_percent must be between 1 and 100",
                worker.name
            )));
        }
    }
    Ok(config)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Expands only a leading home marker. Other relative paths are anchored to the
/// configuration file, whatever the caller's working directory.
pub fn resolve_config_path(value: &str, config: &Path) -> Result<PathBuf> {
    if value == "~" {
        return Ok(paths::clean(&paths::home()?));
    }
    if let Some(rest) = value.strip_prefix("~/") {
        let rest = rest.trim_start_matches('/');
        return Ok(paths::join(&paths::home()?, rest));
    }
    if value.starts_with('/') {
        return Ok(value.into());
    }
    let directory = config.parent().unwrap_or(Path::new(""));
    paths::absolute(&directory.join(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn user_configuration_is_strict() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay-jobs.toml");
        fs::write(
            &path,
            "[paths]\nstate = \"state\"\ncache = \"~/cache\"\n[worker]\nslots = 3\n\
             [retention]\nlogs = \"24h\"\npartials = \"30m\"\nworkspaces = \"0\"\ninterval = \"30m\"\n\
             [[workers]]\nname = \"linux\"\nhost = \"builder\"\n\
             socket = \"/run/user/1000/worker.sock\"\nlabels = [\"linux\", \"amd64\"]\n\
             max_cpu_percent = 80\n",
        )
        .unwrap();
        let config = read_config(&path).unwrap();
        let retention = config.retention.resolve(Retention::default()).unwrap();
        assert_eq!(retention.logs, Span::from_hours(24));
        assert_eq!(retention.partials, Span::from_secs(30 * 60));
        assert_eq!(retention.workspaces, Span::ZERO);
        assert_eq!(config.worker.slots, Some(3));
        assert_eq!(config.workers[0].host, "builder");
        assert_eq!(config.workers[0].max_cpu_percent, Some(80));
        assert_eq!(config.coordinator.timeout().unwrap(), Span::from_secs(1));
        for text in [
            "[coordinator]\nworker_timeout = \"0\"",
            "[coordinator]\nworker_timeout = \"-1s\"",
            "[coordinator]\nworker_timeout = \"bad\"",
            "[coordinator]\npriority_sources = [\"\"]",
            "[coordinator]\npriority_sources = \"/landing\"",
            "{\"workers\":[]}",
            "unknown = true",
            "[worker]\nslot = 2",
            "[worker]\nslots = 0",
            "[retention]\nlogs = \"7d\"",
            "[retention]\npartials = \"-1s\"",
            "[retention]\npartials = \"1d\"",
            "[retention]\nworkspaces = \"-1h\"",
            "[retention]\ninterval = \"0\"",
            "[retention]\nlogs = 24",
            "[paths]\nstate = 5",
            "[[workers]]\nname = \"local\"\nsocket = \"/tmp/worker.sock\"",
            "[[workers]]\nname = \"x\"\nhost = \"-bad\"\nsocket = \"/a\"",
            "[[workers]]\nname = \"x\"\nhost = \"a b\"\nsocket = \"/a\"",
            "[[workers]]\nname = \"x\"\nsocket = \"relative\"",
            "[[workers]]\nname = \"x y\"\nsocket = \"/a\"",
            "[[workers]]\nname = \"x\"\nsocket = \"/a\"\n[[workers]]\nname = \"x\"\nsocket = \"/b\"",
            "[[workers]]\nname = \"x\"\nsocket = \"/a\"\nmax_cpu_percent = 0",
            "[[workers]]\nname = \"x\"\nsocket = \"/a\"\nmax_cpu_percent = 101",
            "[[workers]]\nname = \"x\"\nsocket = \"/a\"\nmax_cpu_percent = -1",
            "[[workers]]\nname = \"x\"\nsocket = \"/a\"\nmax_cpu_percent = \"80\"",
        ] {
            fs::write(&path, text).unwrap();
            assert!(read_config(&path).is_err(), "accepted {text}");
        }
        fs::write(&path, "[worker]\nslots = 1\n").unwrap();
        assert!(read_config(&path).unwrap().workers.is_empty());
    }

    #[test]
    fn project_files_reject_typos() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay-jobs.toml");
        let text = "[jobs.test]\ncommand = [\"sh\", \"-c\", \"printf '%s' $VALUE\"]\ncwd = \"src\"\n\
                    exclude = [\"node_modules/\"]\nrequires = [\"sh\"]\nworkers = [\"linux\"]\n\
                    unavailable = \"local\"\n[jobs.test.env]\nVALUE = \"hello\"\n";
        fs::write(&path, text).unwrap();
        let project: Project = json::read_toml(&path).unwrap();
        let spec = &project.jobs["test"];
        assert_eq!(spec.env["VALUE"], "hello");
        assert_eq!(spec.command.len(), 3);
        fs::write(&path, text.replacen("command =", "commands =", 1)).unwrap();
        assert!(json::read_toml::<Project>(&path).is_err());
    }

    #[test]
    fn relative_paths_resolve_beside_the_file() {
        let config = Path::new("/etc/relay/relay-jobs.toml");
        let home = paths::home().unwrap();
        for (value, want) in [
            ("state", Path::new("/etc/relay/state").to_owned()),
            ("../state", Path::new("/etc/state").to_owned()),
            ("~/cache", home.join("cache")),
            ("~", paths::clean(&home)),
            ("/var/tmp/state", "/var/tmp/state".into()),
        ] {
            assert_eq!(resolve_config_path(value, config).unwrap(), want);
        }
    }
}
