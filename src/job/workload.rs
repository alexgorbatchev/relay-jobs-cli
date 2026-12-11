//! Best-effort publication of a running workload for local process monitors.
use std::{
    fs,
    path::{Path, PathBuf},
};

use serde::Serialize;

use super::model::Record;

#[derive(Serialize)]
struct Annotation<'a> {
    version: u8,
    id: &'a str,
    title: &'a str,
    project: Option<&'a str>,
    pid: u32,
    start: u64,
    boot_id: Option<String>,
    cgroup: Option<String>,
}

pub(super) struct Published(PathBuf);

impl Published {
    pub(super) fn for_process(record: &Record, pid: u32) -> Option<Self> {
        publish(&crate::paths::home().ok()?, record, pid)
    }
}

impl Drop for Published {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn publish(home: &Path, record: &Record, pid: u32) -> Option<Published> {
    let (start, boot_id, cgroup) = identity(record, pid)?;
    let request = &record.request;
    let executable = request
        .spec
        .command
        .first()
        .and_then(|program| basename(program));
    let title = request
        .display_name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .or(executable)
        .unwrap_or("Relay job");
    let annotation = Annotation {
        version: 1,
        id: record.id(),
        title: shorten(title),
        project: basename(&request.source).map(shorten),
        pid,
        start,
        boot_id,
        cgroup,
    };
    let data = serde_json::to_vec(&annotation).ok()?;
    if data.len() > 4096 {
        return None;
    }
    let path = home
        .join(".cache/syswatch/workloads")
        .join(format!("{}.json", record.id()));
    crate::durable::write_file(&path, &data, 0o600).ok()?;
    Some(Published(path))
}

fn basename(path: &str) -> Option<&str> {
    Path::new(path).file_name()?.to_str()
}

fn shorten(text: &str) -> &str {
    &text[..text.floor_char_boundary(text.len().min(160))]
}

#[cfg(target_os = "linux")]
fn identity(record: &Record, pid: u32) -> Option<(u64, Option<String>, Option<String>)> {
    let proc = PathBuf::from(format!("/proc/{pid}"));
    let stat = fs::read_to_string(proc.join("stat")).ok()?;
    let start = stat
        .rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(19)?
        .parse()
        .ok()?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let unit = super::backend::unit(record.id());
    let cgroups = fs::read_to_string(proc.join("cgroup")).ok();
    let cgroup = cgroups.as_deref().and_then(|text| {
        let path = text.lines().find_map(|line| line.strip_prefix("0::"))?;
        // Only the dedicated execution unit can claim the entire cgroup.
        (path.rsplit('/').next()? == unit).then(|| path.to_owned())
    });
    Some((start, Some(boot.trim().to_owned()), cgroup))
}

#[cfg(target_os = "macos")]
fn identity(_: &Record, pid: u32) -> Option<(u64, Option<String>, Option<String>)> {
    let pid = i32::try_from(pid).ok()?;
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: proc_pidinfo writes at most the supplied size to this buffer.
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        return None;
    }
    // SAFETY: the full structure was read.
    let info = unsafe { info.assume_init() };
    Some((
        info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
        None,
        None,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::model::{Request, Spec};

    #[test]
    fn publishes_named_run_without_arguments_and_removes_it_on_drop() {
        let home = tempfile::tempdir().unwrap();
        let record = Record {
            request: Request {
                id: crate::job::model::new_id(),
                source: "/work/copper".into(),
                display_name: Some("integration".into()),
                spec: Spec {
                    command: vec!["/bin/sh".into(), "secret".into()],
                    ..Spec::default()
                },
            },
            ..Record::default()
        };
        let run = publish(home.path(), &record, std::process::id()).unwrap();
        let file = run.0.clone();
        let contents = fs::read_to_string(&file).unwrap();
        let note: serde_json::Value = serde_json::from_str(&contents).unwrap();
        assert_eq!(note["id"], record.id());
        assert_eq!(note["title"], "integration");
        assert_eq!(note["project"], "copper");
        assert_eq!(note["pid"], std::process::id());
        assert!(note["start"].as_u64().unwrap() > 0);
        assert!(!contents.contains("secret"));
        drop(run);
        assert!(!file.exists());
    }
}
