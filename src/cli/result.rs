//! Job results and verified, atomic downloads.

use super::{Session, args::Parsed, jobs, output};
use crate::{
    context::{Context, block_on},
    durable,
    error::{Error, Result},
    job::{
        artifacts::{checksum, valid_path},
        cleanup::{CLEANUP_TIMEOUT, CleanupReport, CleanupRequest},
        model::{Artifact, POLL_INTERVAL, Record, hex},
        rpc::{LOG_CHUNK, Rpc},
    },
    paths,
    timestamp::Timestamp,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

pub(super) fn cleanup(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let id = jobs::operand(parsed);
    let workspace_dir = parsed
        .text("workspace-dir")
        .map(|value| {
            value
                .to_str()
                .map(|dir| dir.strip_suffix('/').unwrap_or(dir).to_owned())
                .ok_or_else(|| Error::new("workspace directory must be UTF-8"))
        })
        .transpose()?;
    let input = CleanupRequest {
        artifacts: parsed.is_set("artifacts"),
        workspace_dir,
        apply: parsed.is_set("apply"),
    };
    input.validate(&id)?;
    let report: CleanupReport = session
        .rpc(parsed)?
        .limited(CLEANUP_TIMEOUT + crate::job::model::CONNECT_TIMEOUT)
        .call(
            &session.context,
            hyper::Method::POST,
            &format!("/jobs/{id}/cleanup"),
            Some(&input),
        )?;
    if cli_deps::is_agent_mode() {
        return output::print_json(&mut session.out, &report);
    }
    let action = if report.applied { "Removed" } else { "Preview" };
    let target = match report.workspace_dir {
        Some(dir) => format!("Shared workspace directory {dir}"),
        None => "Saved artifacts (logs kept)".to_owned(),
    };
    let worker = if report.worker.is_empty() {
        "unassigned"
    } else {
        &report.worker
    };
    let counts = report.counts;
    let mut text = format!(
        "{action}: {target}\nJob: {id}\nWorker: {worker}\nFiles: {}\n",
        counts.files
    );
    if !report.artifacts {
        text.push_str(&format!("Directories: {}\n", counts.directories));
    }
    text.push_str(&format!("Bytes: {}\n", counts.bytes));
    if !report.applied && (counts.files > 0 || counts.directories > 0) {
        if !report.artifacts {
            text.push_str("Deleting this directory can remove newer builds and force a rebuild.\n");
        }
        text.push_str("Run again with --apply to delete.\n");
    }
    session.out.print(&text)
}

pub(super) fn show(session: &mut Session, parsed: &Parsed) -> Result<()> {
    let id = jobs::operand(parsed);
    let rpc = session.rpc(parsed)?;
    let wait = parsed.is_set("wait");
    let record = loop {
        let record = jobs::get_record(&session.context, &rpc, &id)?;
        if record.terminal() || !wait {
            break record;
        }
        session.context.sleep(POLL_INTERVAL);
        session.context.check()?;
    };
    print(session, &record)?;
    if let Some(directory) = parsed.text("output") {
        download(&session.context, &rpc, &record, Path::new(directory))?;
    }
    if wait && record.exit_code != 0 {
        return Err(Error::job_exit(record.exit_code));
    }
    Ok(())
}

#[derive(Serialize)]
struct ResultArtifact<'a> {
    path: &'a str,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<u32>,
    #[serde(skip_serializing_if = "String::is_empty")]
    error: String,
}

#[derive(Serialize)]
struct JobResult<'a> {
    #[serde(flatten)]
    receipt: output::JobReceipt,
    artifacts: Vec<ResultArtifact<'a>>,
}

fn print(session: &mut Session, record: &Record) -> Result<()> {
    let result = JobResult {
        receipt: output::JobReceipt::new(&record.clone().into(), Timestamp::utc()),
        artifacts: record
            .request
            .spec
            .artifacts
            .iter()
            .enumerate()
            .map(|(index, path)| {
                let mut entry = ResultArtifact {
                    path,
                    state: "pending",
                    size: None,
                    sha256: None,
                    mode: None,
                    error: String::new(),
                };
                if let Some(artifact) = record.artifacts.get(index) {
                    if artifact.error.is_empty() {
                        entry.state = if record.artifact_expiry().is_some() {
                            "expired"
                        } else {
                            "available"
                        };
                        entry.size = Some(artifact.size);
                        entry.sha256 = Some(&artifact.sha256);
                        entry.mode = Some(artifact.mode);
                    } else {
                        entry.state = "unavailable";
                        entry.error = paths::display(&artifact.error);
                    }
                }
                entry
            })
            .collect(),
    };
    if cli_deps::is_agent_mode() {
        return output::print_json(&mut session.out, &result);
    }
    let mut text = result.receipt.human();
    if result.artifacts.is_empty() {
        text.push_str("Artifacts: none\n");
    } else {
        text.push_str("Artifacts:\n");
        for entry in result.artifacts {
            text.push_str(&format!("  {}  {}", entry.path, entry.state));
            if let Some(size) = entry.size {
                text.push_str(&format!(" ({size} bytes)"));
            }
            if !entry.error.is_empty() {
                text.push_str(&format!(" ({})", entry.error));
            }
            text.push('\n');
        }
    }
    session.out.print(&text)
}

fn download(context: &Context, rpc: &Rpc, record: &Record, directory: &Path) -> Result<()> {
    if !record.terminal() {
        return Err(Error::new(
            "job is still active; use --wait to download when it finishes",
        ));
    }
    if record.request.spec.artifacts.is_empty() {
        return Ok(());
    }
    if let Some(reason) = record.artifact_expiry() {
        return Err(Error::new(reason));
    }
    durable::ensure_directory(directory)?;
    let root = paths::resolve_symlinks(directory)?;
    let mut unavailable = Vec::new();
    for (index, name) in record.request.spec.artifacts.iter().enumerate() {
        let Some(artifact) = record
            .artifacts
            .get(index)
            .filter(|item| item.error.is_empty())
        else {
            unavailable.push(name.as_str());
            continue;
        };
        if artifact.path != *name || !valid_path(name) {
            return Err(Error::new("invalid path in artifact manifest"));
        }
        let path = destination(&root, name)?;
        fetch_file(context, rpc, record.id(), index, artifact, &path)?;
    }
    if !unavailable.is_empty() {
        return Err(Error::new(format!(
            "artifacts unavailable: {}",
            unavailable.join(", ")
        )));
    }
    Ok(())
}

fn destination(root: &Path, name: &str) -> Result<PathBuf> {
    let mut directory = root.to_owned();
    let mut components = name.split('/').peekable();
    while let Some(component) = components.next() {
        directory.push(component);
        if components.peek().is_some() {
            match fs::symlink_metadata(&directory) {
                Ok(info) if info.is_dir() => {}
                Ok(_) => {
                    return Err(Error::new(format!(
                        "artifact directory is not a regular directory: {}",
                        directory.display()
                    )));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    durable::ensure_directory(&directory)?
                }
                Err(error) => return Err(Error::path("stat", &directory, &error)),
            }
        }
    }
    Ok(directory)
}

fn fetch_file(
    context: &Context,
    rpc: &Rpc,
    id: &str,
    index: usize,
    artifact: &Artifact,
    path: &Path,
) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(info) => {
            if info.is_file()
                && info.len() == artifact.size
                && info.permissions().mode() & 0o777 == artifact.mode
            {
                let mut file =
                    File::open(path).map_err(|error| Error::path("open", path, &error))?;
                let (size, sha256) = checksum(context, &mut file, &mut io::sink())?;
                if size == artifact.size && sha256 == artifact.sha256 {
                    return Ok(());
                }
            }
            return Err(Error::new(format!(
                "artifact destination already exists: {}",
                path.display()
            )));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(Error::path("stat", path, &error)),
    }
    durable::create_with(path, artifact.mode & 0o777, |file| {
        let mut offset = 0;
        let mut hasher = Sha256::new();
        while offset < artifact.size {
            let data = block_on(rpc.read_artifact(context, id, index, offset))?;
            if data.len() as u64 != (artifact.size - offset).min(LOG_CHUNK) {
                return Err(Error::new(format!(
                    "unexpected byte count downloading {}",
                    artifact.path
                )));
            }
            file.write_all(&data)
                .map_err(|error| Error::path("write", path, &error))?;
            hasher.update(&data);
            offset += data.len() as u64;
        }
        if hex(&hasher.finalize()) != artifact.sha256 {
            return Err(Error::new(format!(
                "artifact checksum mismatch: {}",
                artifact.path
            )));
        }
        Ok(())
    })
}
