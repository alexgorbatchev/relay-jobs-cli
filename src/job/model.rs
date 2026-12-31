//! Requests, durable receipts and the values workers and coordinators exchange.

use crate::{
    duration::Span,
    error::{Error, Result},
    json::{Shape, Shaped},
    paths,
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    env,
    path::{Path, PathBuf},
    time::Duration,
};

pub const QUEUED: &str = "queued";
pub const SYNCING: &str = "syncing";
pub const PREPARED: &str = "prepared";
pub const STARTING: &str = "starting";
pub const RUNNING: &str = "running";
pub const CANCELING: &str = "canceling";
pub const CANCELED: &str = "canceled";
pub const SUCCEEDED: &str = "succeeded";
pub const FAILED: &str = "failed";
pub const LOST: &str = "lost";

/// The exit code of a canceled job.
pub const CANCELED_EXIT: i32 = 130;
/// The exit code of an infrastructure failure.
pub const INFRASTRUCTURE_EXIT: i32 = 125;

pub const PROTOCOL: i64 = 3;
pub(crate) const PLATFORMS: [&str; 2] = ["linux", "macos"];
pub const POLL_INTERVAL: Duration = Duration::from_millis(25);
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
pub const WORKER_TIMEOUT: Duration = Duration::from_secs(1);
pub const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one reply may take while following a job. Giving up leaves the job
/// running unwatched, and a loaded machine can take far longer than usual.
pub const FOLLOW_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Paths {
    pub state: PathBuf,
    pub cache: PathBuf,
    pub socket: PathBuf,
    pub config: PathBuf,
}

/// The service a daemon runs. Each role has its own default state and cache
/// directories and socket, so a coordinator and a worker on one machine never
/// share daemon state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Coordinator,
    Worker,
}

impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
        }
    }

    /// The role's socket path inside a state directory.
    pub fn socket(self, state: &Path) -> PathBuf {
        paths::join(state, format!("{}.sock", self.name()))
    }
}

/// A role's XDG-based defaults. Unset or empty `XDG_CONFIG_HOME`,
/// `XDG_STATE_HOME` and `XDG_CACHE_HOME` fall back to `~/.config`,
/// `~/.local/state` and `~/.cache`. Workers use `relay-jobs-worker` directories.
pub fn default_paths(role: Role) -> Paths {
    let base = |variable: Option<std::ffi::OsString>, fallback: &str| {
        variable
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            // Without a home the path stays relative, as configured paths may.
            .unwrap_or_else(|| paths::join(&paths::home().unwrap_or_default(), fallback))
    };
    let name = match role {
        Role::Coordinator => "relay-jobs",
        Role::Worker => "relay-jobs-worker",
    };
    let state = paths::join(&base(env::var_os("XDG_STATE_HOME"), ".local/state"), name);
    Paths {
        socket: role.socket(&state),
        state,
        cache: paths::join(&base(env::var_os("XDG_CACHE_HOME"), ".cache"), name),
        config: paths::join(
            &base(env::var_os("XDG_CONFIG_HOME"), ".config"),
            "relay-jobs/relay-jobs.toml",
        ),
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Spec {
    #[serde(serialize_with = "list_or_null")]
    pub command: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub requires: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub unavailable: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docker_image: Option<String>,
}

const STRINGS: Shape = Shape::List(&Shape::Leaf);

impl Spec {
    pub(super) const FIELDS: Shape = Shape::Object(&[
        ("command", STRINGS),
        ("env", Shape::Map(&Shape::Leaf)),
        ("cwd", Shape::Leaf),
        ("exclude", STRINGS),
        ("requires", STRINGS),
        ("labels", STRINGS),
        ("workers", STRINGS),
        ("unavailable", Shape::Leaf),
        ("platform", Shape::Leaf),
        ("artifacts", STRINGS),
        ("docker_image", Shape::Leaf),
    ]);

    pub(super) fn matches_platform(&self, platform: &str) -> bool {
        (self.docker_image.is_none() || platform == "linux")
            && self
                .platform
                .as_deref()
                .is_none_or(|required| required == platform)
    }
}

/// Receipts store a command that was never set as null.
fn list_or_null<S: Serializer>(list: &[String], serializer: S) -> Result<S::Ok, S::Error> {
    if list.is_empty() {
        serializer.serialize_none()
    } else {
        list.serialize(serializer)
    }
}

/// The environment variable that tells a job which agent session submitted it.
pub const ORIGIN: &str = "RELAY_JOBS_ORIGIN";

/// What a caller asked to run. Two submissions with one ID must be equal in
/// every field, apart from who submits them.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Request {
    pub id: String,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub spec: Spec,
}

impl Shaped for Request {
    const SHAPE: Shape = Shape::Object(&[
        ("id", Shape::Leaf),
        ("source", Shape::Leaf),
        ("display_name", Shape::Leaf),
        ("spec", Spec::FIELDS),
    ]);
}

impl Request {
    /// Whether both ask for the same work. Another session may repeat a submission.
    pub fn same_work(&self, other: &Self) -> bool {
        let anonymous = |request: &Self| {
            let mut request = request.clone();
            request.spec.env.remove(ORIGIN);
            request
        };
        anonymous(self) == anonymous(other)
    }

    pub fn validate(&self) -> Result<()> {
        if !valid_id(&self.id) {
            return Err(Error::new("invalid job ID"));
        }
        let spec = &self.spec;
        if !self.source.starts_with('/') || spec.command.first().is_none_or(String::is_empty) {
            return Err(Error::new("absolute source and nonempty command required"));
        }
        if !spec.cwd.is_empty()
            && (spec.cwd.starts_with('/')
                || spec.cwd == ".."
                || (paths::clean(Path::new(&spec.cwd)) != Path::new("..")
                    && paths::clean(Path::new(&spec.cwd)).starts_with("..")))
        {
            return Err(Error::new("cwd must stay inside source"));
        }
        if !["", "fail", "local"].contains(&spec.unavailable.as_str()) {
            return Err(Error::new("unavailable must be fail or local"));
        }
        if !spec
            .platform
            .as_deref()
            .is_none_or(|p| PLATFORMS.contains(&p))
        {
            return Err(Error::new("platform must be linux or macos"));
        }
        for (key, value) in &spec.env {
            if key.is_empty() || key.contains(['=', '\0']) || value.contains('\0') {
                return Err(Error::new("invalid environment entry"));
            }
        }
        if spec.command.iter().any(|argument| argument.contains('\0')) {
            return Err(Error::new("command contains NUL"));
        }
        if let Some(image) = &spec.docker_image {
            if image.is_empty()
                || image.starts_with('-')
                || image.contains(['\0', ' ', '\t', '\n', '\r'])
            {
                return Err(Error::new("docker_image must be a Docker image reference"));
            }
            if spec.platform.as_deref() == Some("macos") || spec.unavailable == "local" {
                return Err(Error::new(
                    "managed Docker requires a Linux worker and disallows local fallback",
                ));
            }
        }
        if spec
            .exclude
            .iter()
            .any(|pattern| pattern.contains(['\n', '\r', '\0']))
        {
            return Err(Error::new("invalid exclusion"));
        }
        super::artifacts::validate_paths(&spec.artifacts)
    }
}

/// The output captured at command completion, or why it was unavailable.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Artifact {
    pub path: String,
    pub size: u64,
    pub sha256: String,
    pub mode: u32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

impl Artifact {
    pub const FIELDS: Shape = Shape::Object(&[
        ("path", Shape::Leaf),
        ("size", Shape::Leaf),
        ("sha256", Shape::Leaf),
        ("mode", Shape::Leaf),
        ("error", Shape::Leaf),
    ]);
}

/// Completed measurements. A missing observation differs from a measured zero.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Timings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_ms: Option<u64>,
}

impl Timings {
    const FIELDS: Shape = Shape::Object(&[
        ("queue_ms", Shape::Leaf),
        ("sync_ms", Shape::Leaf),
        ("execution_ms", Shape::Leaf),
    ]);

    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Span's signed nanosecond range always fits in u64 milliseconds.
pub(super) fn elapsed_ms(elapsed: impl Into<Span>) -> u64 {
    elapsed.into().round_to_millis().to_std().as_millis() as u64
}

/// A job's durable receipt, on a coordinator or a worker.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Record {
    #[serde(flatten)]
    pub request: Request,
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub worker: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub workspace: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub exit_code: i32,
    #[serde(skip_serializing_if = "is_false")]
    pub submitted: bool,
    pub lease_until: Timestamp,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sync_state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sync_binary: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sync_rsync: String,
    pub created: Timestamp,
    pub updated: Timestamp,
    #[serde(skip_serializing_if = "Timings::is_empty")]
    pub timings: Timings,
    #[serde(skip_serializing_if = "is_false")]
    pub logs_collected: bool,
    #[serde(skip_serializing_if = "is_false")]
    pub logs_expired: bool,
    #[serde(skip_serializing_if = "is_false")]
    pub artifacts_expired: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<Artifact>,
}

impl Shaped for Record {
    const SHAPE: Shape = Shape::Object(&[
        ("id", Shape::Leaf),
        ("source", Shape::Leaf),
        ("display_name", Shape::Leaf),
        ("spec", Spec::FIELDS),
        ("state", Shape::Leaf),
        ("worker", Shape::Leaf),
        ("workspace", Shape::Leaf),
        ("error", Shape::Leaf),
        ("exit_code", Shape::Leaf),
        ("submitted", Shape::Leaf),
        ("lease_until", Shape::Leaf),
        ("sync_state", Shape::Leaf),
        ("sync_binary", Shape::Leaf),
        ("sync_rsync", Shape::Leaf),
        ("created", Shape::Leaf),
        ("updated", Shape::Leaf),
        ("timings", Timings::FIELDS),
        ("logs_collected", Shape::Leaf),
        ("logs_expired", Shape::Leaf),
        ("artifacts_expired", Shape::Leaf),
        ("artifacts", Shape::List(&Artifact::FIELDS)),
    ]);
}

/// What a job listing shows of a receipt.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Summary {
    pub id: String,
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub worker: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub exit_code: i32,
    pub created: Timestamp,
    pub updated: Timestamp,
    #[serde(skip_serializing_if = "Timings::is_empty")]
    pub timings: Timings,
    #[serde(skip_serializing_if = "is_false")]
    pub logs_expired: bool,
}

impl Shaped for Summary {
    const SHAPE: Shape = Shape::Object(&[
        ("id", Shape::Leaf),
        ("state", Shape::Leaf),
        ("worker", Shape::Leaf),
        ("error", Shape::Leaf),
        ("exit_code", Shape::Leaf),
        ("created", Shape::Leaf),
        ("updated", Shape::Leaf),
        ("timings", Timings::FIELDS),
        ("logs_expired", Shape::Leaf),
    ]);
}

impl From<Record> for Summary {
    fn from(record: Record) -> Self {
        Self {
            id: record.request.id,
            state: record.state,
            worker: record.worker,
            error: record.error,
            exit_code: record.exit_code,
            created: record.created,
            updated: record.updated,
            timings: record.timings,
            logs_expired: record.logs_expired,
        }
    }
}

impl Summary {
    pub fn terminal(&self) -> bool {
        terminal(&self.state)
    }
}

fn terminal(state: &str) -> bool {
    [SUCCEEDED, FAILED, CANCELED, LOST].contains(&state)
}

impl Record {
    /// Older receipts mark expiry of all output with the log flag alone.
    pub fn artifact_expiry(&self) -> Option<&'static str> {
        if self.artifacts_expired {
            Some("job artifacts expired by explicit cleanup")
        } else if self.logs_expired {
            Some("job artifacts expired by retention policy")
        } else {
            None
        }
    }

    /// Both timestamps belong to the coordinator, even across a restart.
    pub(super) fn reserved_at(&mut self, now: Timestamp) {
        if !self.created.is_zero() && now >= self.created {
            self.timings.queue_ms = Some(elapsed_ms(now.since(self.created)));
        }
    }

    pub fn id(&self) -> &str {
        &self.request.id
    }

    pub fn terminal(&self) -> bool {
        terminal(&self.state)
    }

    /// Whether a source-sync reservation has run out.
    pub fn lease_expired(&self) -> bool {
        Timestamp::utc() > self.lease_until
    }

    pub fn finish(&mut self, state: &str, exit_code: i32) {
        self.state = state.to_owned();
        self.exit_code = exit_code;
        if self.artifacts.is_empty() {
            self.artifacts = self
                .request
                .spec
                .artifacts
                .iter()
                .map(|path| Artifact {
                    path: path.clone(),
                    error: "execution ended without capturing this artifact".into(),
                    ..Artifact::default()
                })
                .collect();
        }
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

/// A worker's answer to an availability probe.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Health {
    pub protocol: i64,
    pub busy: i64,
    pub slots: i64,
    pub warm: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub platform: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<u8>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
    #[serde(skip_serializing_if = "is_false")]
    pub managed_docker: bool,
}

impl Shaped for Health {
    const SHAPE: Shape = Shape::Object(&[
        ("protocol", Shape::Leaf),
        ("busy", Shape::Leaf),
        ("slots", Shape::Leaf),
        ("warm", Shape::Leaf),
        ("platform", Shape::Leaf),
        ("cpu_percent", Shape::Leaf),
        ("missing", STRINGS),
        ("managed_docker", Shape::Leaf),
    ]);
}

/// One configured worker in a listing.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct WorkerReceipt {
    pub name: String,
    pub health: Health,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

impl Shaped for WorkerReceipt {
    const SHAPE: Shape = Shape::Object(&[
        ("name", Shape::Leaf),
        ("health", Health::SHAPE),
        ("error", Shape::Leaf),
    ]);
}

pub fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'a'..=b'f' | b'0'..=b'9'))
}

pub fn new_id() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the operating system provides random bytes");
    hex(&bytes)
}

/// The directory and lock name of a source checkout's workspace.
pub fn workspace_key(source: &str) -> String {
    hex(&Sha256::digest(source.as_bytes())[..16])
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;

    fn request() -> Request {
        Request {
            id: new_id(),
            source: "/src".into(),
            display_name: None,
            spec: Spec {
                command: vec!["true".into()],
                ..Spec::default()
            },
        }
    }

    #[test]
    fn invalid_requests_are_rejected_with_their_reason() {
        request().validate().unwrap();
        type Change = fn(&mut Request);
        let cases: &[(&str, Change)] = &[
            ("invalid job ID", |r| r.id = "../bad".into()),
            ("invalid job ID", |r| r.id = "A".repeat(32)),
            ("absolute source and nonempty command required", |r| {
                r.source = "relative".into();
            }),
            ("absolute source and nonempty command required", |r| {
                r.spec.command.clear();
            }),
            ("absolute source and nonempty command required", |r| {
                r.spec.command = vec![String::new()];
            }),
            ("cwd must stay inside source", |r| {
                r.spec.cwd = "/tmp".into()
            }),
            ("cwd must stay inside source", |r| r.spec.cwd = "..".into()),
            ("cwd must stay inside source", |r| {
                r.spec.cwd = "a/../../b".into();
            }),
            ("unavailable must be fail or local", |r| {
                r.spec.unavailable = "always".into();
            }),
            ("platform must be linux or macos", |r| {
                r.spec.platform = Some("windows".into());
            }),
            ("platform must be linux or macos", |r| {
                r.spec.platform = Some(String::new());
            }),
            ("invalid environment entry", |r| {
                r.spec.env.insert("A=B".into(), "x".into());
            }),
            ("command contains NUL", |r| {
                r.spec.command = vec!["a\0".into()];
            }),
            ("invalid exclusion", |r| {
                r.spec.exclude = vec!["x\ny".into()]
            }),
            ("invalid or duplicate artifact path \"../secret\"", |r| {
                r.spec.artifacts = vec!["../secret".into()]
            }),
            ("invalid or duplicate artifact path \"output\"", |r| {
                r.spec.artifacts = vec!["output".into(), "output".into()]
            }),
            ("artifact paths overlap at \"out/tool\"", |r| {
                r.spec.artifacts = vec!["out/tool".into(), "out".into()]
            }),
        ];
        for &(reason, change) in cases {
            let mut changed = request();
            change(&mut changed);
            assert_eq!(changed.validate().unwrap_err().message(), reason);
        }
    }

    #[test]
    fn reservation_uses_only_a_valid_coordinator_interval() {
        let now = Timestamp::utc();
        for (created, expected) in [
            (Timestamp::default(), None),
            (now.plus(Span::from_secs(1)), None),
            (now, Some(0)),
            (now.plus(Span::from_nanos(-499_999)), Some(0)),
            (now.plus(Span::from_nanos(-500_000)), Some(1)),
        ] {
            let mut record = Record {
                created,
                ..Default::default()
            };
            record.reserved_at(now);
            assert_eq!(record.timings.queue_ms, expected);
        }
    }

    #[test]
    fn timing_fields_follow_the_receipt_decoding_rules() {
        let data = br#"{"timings":{"QUEUE_MS":0,"sync_ms":null,"new_field":2}}"#;
        assert!(
            json::decode_strict::<Record>(data)
                .unwrap_err()
                .contains("new_field")
        );
        let record = json::decode_reply::<Record>(data).unwrap();
        assert_eq!(record.timings.queue_ms, Some(0));
        assert_eq!(record.timings.sync_ms, None);
        assert_eq!(json::encode(&record.timings).unwrap(), r#"{"queue_ms":0}"#);
        assert!(json::decode_strict::<Record>(br#"{"timings":{"sync_ms":-1}}"#).is_err());
    }

    #[test]
    fn receipts_keep_their_stored_bytes() {
        let stored = r#"{"id":"0123456789abcdef0123456789abcdef","source":"/src","spec":{"command":["sh","-c","a \u0026\u0026 b \u003e c"],"env":{"A":"1","B":"2"},"cwd":"sub","exclude":["x/"],"requires":["sh"],"labels":["linux"],"workers":["w"],"unavailable":"local"},"state":"prepared","worker":"w","workspace":"/w","error":"e","exit_code":-1,"submitted":true,"lease_until":"2026-11-30T16:48:44.123456789-08:00","sync_state":"/s","sync_binary":"/b","sync_rsync":"/r","created":"2026-12-01T00:43:44.5Z","updated":"2026-12-01T00:43:44Z","logs_collected":true,"logs_expired":true}"#;
        let record: Record = json::decode_strict(stored.as_bytes()).unwrap();
        assert_eq!(json::encode(&record).unwrap(), stored);
        let empty = r#"{"id":"","source":"","spec":{"command":null},"state":"","exit_code":0,"lease_until":"0001-01-01T00:00:00Z","created":"0001-01-01T00:00:00Z","updated":"0001-01-01T00:00:00Z"}"#;
        assert_eq!(json::encode(&Record::default()).unwrap(), empty);
        assert_eq!(
            json::decode_strict::<Record>(empty.as_bytes()).unwrap(),
            Record::default()
        );
        assert_eq!(workspace_key("/src"), "56c9e1c4b5360a5b089004396ed37fe3");
        assert!(valid_id(&new_id()) && valid_id(&workspace_key("/src")));
    }

    #[test]
    fn roles_and_defaults_are_separate() {
        assert_eq!(
            Role::Worker.socket(Path::new("/s")),
            Path::new("/s/worker.sock")
        );
        assert_eq!(
            Role::Coordinator.socket(Path::new("/s")),
            Path::new("/s/coordinator.sock")
        );
        let (coordinator, worker) = (
            default_paths(Role::Coordinator),
            default_paths(Role::Worker),
        );
        assert_ne!(coordinator.state, worker.state);
        assert_ne!(coordinator.cache, worker.cache);
        assert_eq!(coordinator.config, worker.config);
    }

    #[test]
    fn equality_is_exhaustive_and_ignores_empty_collections() {
        let base = request();
        let mut same = base.clone();
        same.spec.env = BTreeMap::new();
        let round_trip: Request =
            json::decode_strict(json::encode(&same).unwrap().as_bytes()).unwrap();
        assert_eq!(base, round_trip);
        same.spec.env.insert("CHANGED".into(), "value".into());
        assert_ne!(base, same);
        assert!(!base.same_work(&same));
        let mut elsewhere = base.clone();
        elsewhere
            .spec
            .env
            .insert(ORIGIN.into(), "agent=codex".into());
        assert!(base.same_work(&elsewhere));
        let mut record = Record {
            request: base,
            ..Record::default()
        };
        assert!(!record.terminal() && record.lease_expired());
        record.finish(LOST, INFRASTRUCTURE_EXIT);
        assert!(record.terminal());
        let health = Health {
            protocol: PROTOCOL,
            ..Health::default()
        };
        assert_eq!(
            json::encode(&WorkerReceipt {
                name: "w".into(),
                health,
                error: String::new()
            })
            .unwrap(),
            r#"{"name":"w","health":{"protocol":3,"busy":0,"slots":0,"warm":false}}"#
        );
    }
}
