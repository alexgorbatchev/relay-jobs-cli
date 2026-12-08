use super::{Service, service_settings, until};
use crate::{
    cli::args::Parsed,
    context::Context,
    error::{Error, Result},
    job::model::Role,
    paths,
    process::{self, Capture},
};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

const ROLES: [Role; 2] = [Role::Coordinator, Role::Worker];

pub fn target(home: &Path) -> PathBuf {
    let base = if cfg!(target_os = "linux") {
        home_base("XDG_DATA_HOME", home, ".local/share")
    } else {
        home.join(".local/share")
    };
    base.join("relay-jobs/bin/relay-jobs")
}

fn home_base(variable: &str, home: &Path, fallback: &str) -> PathBuf {
    env::var_os(variable)
        .filter(|value| !value.is_empty())
        .map_or_else(|| home.join(fallback), PathBuf::from)
}

pub fn installed(home: &Path) -> Result<bool> {
    for role in ROLES {
        let file = definition(home, role);
        match fs::metadata(&file) {
            Ok(info) if info.is_file() => return Ok(true),
            Ok(_) => return Err(Error::new("service definition must be a regular file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::path("stat", &file, &error)),
        }
    }
    Ok(false)
}

fn command(context: &Context, program: &str, args: &[&str]) -> Result<String> {
    let executable = std::ffi::OsStr::new(program);
    let mut command = process::command(executable, &paths::search_path())?;
    command.args(args);
    #[cfg(target_os = "linux")]
    if env::var_os("XDG_RUNTIME_DIR").is_none_or(|value| value.is_empty()) {
        // A package hook can run from SSH without PAM's user-bus environment.
        command.env(
            "XDG_RUNTIME_DIR",
            format!("/run/user/{}", rustix::process::getuid().as_raw()),
        );
    }
    let output = process::captured(context, command, executable, Capture::Combined);
    let text = output.text();
    output.result.map_err(|error| {
        error.map(|message| format!("{program} {}: {message}: {}", args.join(" "), text.trim()))
    })?;
    Ok(text)
}

fn pid_changed(context: &Context, service: &Service, pid: impl Fn() -> Result<u32>) -> Result<()> {
    until(context, || {
        let current = pid()?;
        if current == 0 || current == service.pid {
            return Err(Error::new(format!("{} did not restart", service.name)));
        }
        Ok(())
    })
}

#[cfg(target_os = "linux")]
pub fn discover(
    context: &Context,
    home: &Path,
    target: &Path,
    parsed: &Parsed,
) -> Result<Vec<Service>> {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};
    let mut services = Vec::new();
    for role in ROLES {
        let unit = definition(home, role);
        let Ok(source) = super::read(&unit) else {
            if !unit
                .try_exists()
                .map_err(|error| Error::path("stat", &unit, &error))?
            {
                continue;
            }
            return Err(Error::new(format!(
                "cannot read service definition {}",
                unit.display()
            )));
        };
        let expected = format!(
            "ExecStart=:\"{}\" \"{}\" \"serve\"",
            target.to_string_lossy().replace('%', "%%"),
            role.name()
        );
        if !source
            .split(|byte| *byte == b'\n')
            .any(|line| line.starts_with(expected.as_bytes()))
        {
            return Err(Error::new(format!(
                "{} does not use the managed Relay Jobs binary",
                unit.display()
            )));
        }
        let name = format!("relay-jobs-{}.service", role.name());
        let pid = linux_pid(context, &name)?;
        if pid == 0 {
            continue;
        }
        let exe = PathBuf::from(format!("/proc/{pid}/exe"));
        let actual = fs::read_link(&exe).map_err(|error| Error::path("readlink", &exe, &error))?;
        let real_target = fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
        if super::super::without_deletion_mark(actual) != real_target {
            return Err(Error::new(format!(
                "{name} is not running the managed Relay Jobs executable"
            )));
        }
        let argv = super::read(&PathBuf::from(format!("/proc/{pid}/cmdline")))?;
        let argv = argv
            .strip_suffix(&[0])
            .unwrap_or(&argv)
            .split(|byte| *byte == 0)
            .skip(1)
            .map(|arg| OsString::from_vec(arg.to_vec()))
            .collect();
        services.push(Service {
            role,
            name,
            pid,
            settings: service_settings(role, argv, parsed)?,
        });
    }
    Ok(services)
}

#[cfg(target_os = "linux")]
fn definition(home: &Path, role: Role) -> PathBuf {
    home_base("XDG_CONFIG_HOME", home, ".config")
        .join(format!("systemd/user/relay-jobs-{}.service", role.name()))
}

#[cfg(target_os = "linux")]
fn linux_pid(context: &Context, name: &str) -> Result<u32> {
    command(
        context,
        "systemctl",
        &["--user", "show", "--property=MainPID", "--value", name],
    )?
    .trim()
    .parse()
    .map_err(|error| Error::new(format!("{name} has an invalid main PID: {error}")))
}

#[cfg(target_os = "linux")]
pub fn needs_restart(services: &[Service], target: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(target) = fs::metadata(target) else {
        return true;
    };
    services.iter().any(|service| {
        fs::metadata(format!("/proc/{}/exe", service.pid)).map_or(true, |running| {
            (running.dev(), running.ino()) != (target.dev(), target.ino())
        })
    })
}

#[cfg(target_os = "linux")]
pub fn restart(context: &Context, service: &Service, _: &Path) -> Result<()> {
    command(context, "systemctl", &["--user", "restart", &service.name])?;
    pid_changed(context, service, || linux_pid(context, &service.name))
}

#[cfg(target_os = "macos")]
fn definition(home: &Path, role: Role) -> PathBuf {
    home.join(format!(
        "Library/LaunchAgents/com.relay-jobs.{}.plist",
        role.name()
    ))
}

#[cfg(target_os = "macos")]
fn launch_info(context: &Context, name: &str) -> Result<Option<String>> {
    match command(context, "launchctl", &["print", name]) {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if error.message().contains("Could not find service")
                || error.message().contains("Could not find domain") =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "macos")]
fn property<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let prefix = format!("\t{name} = ");
    text.lines().find_map(|line| line.strip_prefix(&prefix))
}

#[cfg(target_os = "macos")]
pub fn discover(
    context: &Context,
    home: &Path,
    target: &Path,
    parsed: &Parsed,
) -> Result<Vec<Service>> {
    let uid = rustix::process::getuid().as_raw();
    let mut services = Vec::new();
    for role in ROLES {
        let plist = definition(home, role);
        if !plist
            .try_exists()
            .map_err(|error| Error::path("stat", &plist, &error))?
        {
            continue;
        }
        let name = format!("gui/{uid}/com.relay-jobs.{}", role.name());
        let Some(info) = launch_info(context, &name)? else {
            continue;
        };
        let pid = property(&info, "pid")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        if pid == 0 {
            continue;
        }
        let Some(program) = property(&info, "program") else {
            return Err(Error::new(format!("{name} does not report its executable")));
        };
        let migration = if Path::new(program) == target {
            None
        } else if program.ends_with("/relay-jobs/current/relay-jobs") {
            Some(plist)
        } else {
            return Err(Error::new(format!(
                "{name} does not use a managed Relay Jobs executable"
            )));
        };
        let arguments = command(
            context,
            "plutil",
            &[
                "-extract",
                "ProgramArguments",
                "json",
                "-o",
                "-",
                &definition(home, role).to_string_lossy(),
            ],
        )?;
        let arguments: Vec<String> = serde_json::from_str(&arguments)
            .map_err(|error| Error::new(format!("invalid LaunchAgent arguments: {error}")))?;
        services.push(Service {
            role,
            name,
            pid,
            settings: service_settings(
                role,
                arguments.into_iter().skip(1).map(Into::into).collect(),
                parsed,
            )?,
            migration,
        });
    }
    Ok(services)
}

#[cfg(target_os = "macos")]
pub fn needs_restart(services: &[Service], _: &Path) -> bool {
    // launchctl exposes the executable path but not which inode is running.
    !services.is_empty()
}

#[cfg(target_os = "macos")]
pub fn restart(context: &Context, service: &Service, target: &Path) -> Result<()> {
    if let Some(source) = &service.migration {
        let parent = target.parent().expect("the managed binary has a directory");
        let temporary = crate::durable::TemporaryDirectory::create(parent, "launchd-")?;
        let plist = temporary
            .path()
            .join(source.file_name().expect("known launch agent name"));
        let target_text = target.to_string_lossy();
        let plist_text = plist.to_string_lossy();
        command(
            context,
            "plutil",
            &[
                "-replace",
                "ProgramArguments.0",
                "-string",
                &target_text,
                "-o",
                &plist_text,
                &source.to_string_lossy(),
            ],
        )?;
        command(context, "launchctl", &["bootout", &service.name])?;
        let (domain, _) = service
            .name
            .rsplit_once('/')
            .expect("known launch agent domain");
        command(context, "launchctl", &["bootstrap", domain, &plist_text])?;
    } else {
        command(context, "launchctl", &["kill", "SIGTERM", &service.name])?;
    }
    pid_changed(context, service, || {
        let info = launch_info(context, &service.name)?;
        Ok(info
            .as_deref()
            .and_then(|text| property(text, "pid"))
            .and_then(|value| value.parse().ok())
            .unwrap_or(0))
    })
}
