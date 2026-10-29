//! Checkpoints present only in the explicit fault-injection test build.

use std::{io, path::Path};

use crate::domain::{AttemptId, RequestId};

/// Lose a response after its owner has applied the operation.
/// The caller's operation deadline also bounds an explicitly held response.
pub(crate) async fn reply(root: &Path, name: &str, binding: &str) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    if hold_reply(root, name, binding).await? {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "injected lost response after owner side effect",
        ));
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, binding);
    Ok(())
}

/// Hold a successful response until the operator releases its selected flag.
#[cfg(feature = "fault-injection")]
pub(crate) async fn delay_reply(root: &Path, name: &str, binding: &str) -> io::Result<()> {
    hold_reply(root, name, binding).await?;
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn hold_reply(root: &Path, name: &str, binding: &str) -> io::Result<bool> {
    for selector in [name.to_owned(), format!("{name}-{binding}")] {
        let flag = root.join("faults").join(selector);
        if !tokio::fs::try_exists(&flag).await? {
            continue;
        }
        let reached = flag.with_extension("reached");
        if !tokio::fs::try_exists(&reached).await? {
            let record = serde_json::json!({
                "binding":binding,
                "process":crate::host::process_identity(std::process::id())?,
                "host_boot_id":crate::host::boot_id()?,
            });
            tokio::task::spawn_blocking(move || crate::host::atomic_json(&reached, &record))
                .await
                .map_err(io::Error::other)??;
        }
        if tokio::fs::try_exists(flag.with_extension("hold")).await? {
            while tokio::fs::try_exists(&flag).await? {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
        return Ok(true);
    }
    Ok(false)
}

pub(crate) fn restart_delay(root: &Path, normal_ms: u64) -> u64 {
    #[cfg(feature = "fault-injection")]
    if root.join("faults/restart_fast_backoff").exists() {
        return 10;
    }
    let _ = root;
    normal_ms
}

/// Reject a launch only after the controller has committed its grant.
#[cfg(feature = "fault-injection")]
pub(crate) async fn reject_egress_launch(root: &Path, attempt: AttemptId) -> io::Result<()> {
    use tokio::io::AsyncReadExt as _;
    let flag = root.join("faults/egress_launch_rejected");
    let file = match tokio::fs::File::open(&flag).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut selection = Vec::new();
    file.take(32).read_to_end(&mut selection).await?;
    let code = match selection.as_slice() {
        b"permission_denied\n" => crate::error::Category::PermissionDenied,
        b"quota_exceeded\n" => crate::error::Category::QuotaExceeded,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid rejection fault selection",
            ));
        }
    };
    let reached = flag.with_extension("reached");
    tokio::task::spawn_blocking(move || {
        crate::host::atomic_json(&reached, &serde_json::json!({"attempt":attempt}))
    })
    .await
    .map_err(io::Error::other)??;
    Err(crate::error::BoundaryError::new(
        code,
        "REJECTION_CANARY: raw controller diagnostic must not be persisted",
    )
    .into_io())
}

pub(crate) fn admit(root: &Path, attempt: AttemptId) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    for (name, kind, reason) in [
        (
            "worker_admission_failed",
            io::ErrorKind::Other,
            "injected admission failure before any allocation",
        ),
        (
            "worker_admission_busy",
            io::ErrorKind::WouldBlock,
            "injected admission capacity pressure",
        ),
    ] {
        let flag = root.join("faults").join(name);
        if flag.exists() {
            crate::host::atomic_json(
                &flag.with_extension("reached"),
                &serde_json::json!({"attempt":attempt}),
            )?;
            return Err(io::Error::new(kind, reason));
        }
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, attempt);
    Ok(())
}

pub(crate) fn restart_capacity(root: &Path, attempt: AttemptId) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        let flag = root.join("faults/restart_capacity_busy");
        if flag.exists() {
            crate::host::atomic_json(
                &flag.with_extension("reached"),
                &serde_json::json!({"attempt":attempt}),
            )?;
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "injected restart capacity pressure",
            ));
        }
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, attempt);
    Ok(())
}

/// Hold a declared replica before any instance or VM attempt is allocated.
pub(crate) fn service_capacity(root: &Path, request: RequestId) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        let flag = root.join("faults/service_capacity_busy");
        if flag.exists() {
            crate::host::atomic_json(
                &flag.with_extension("reached"),
                &serde_json::json!({"request_id":request}),
            )?;
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "injected service capacity pressure",
            ));
        }
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, request);
    Ok(())
}

/// Controller checkpoints report readiness without blocking lifecycle requests.
pub(crate) fn run_blocked(root: &Path, name: &str, request: RequestId) -> io::Result<bool> {
    #[cfg(feature = "fault-injection")]
    for name in [name.to_owned(), format!("{name}-{request}")] {
        let flag = root.join("faults").join(name);
        if flag.exists() {
            let reached = flag.with_extension("reached");
            if !reached.exists() {
                crate::host::atomic_json(
                    &reached,
                    &serde_json::json!({"request_id":request,"process":crate::host::process_identity(std::process::id())?,"host_boot_id":crate::host::boot_id()?}),
                )?;
            }
            return Ok(true);
        }
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, request);
    Ok(false)
}

pub(crate) fn checkpoint(root: &Path, name: &str, attempt: AttemptId) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        wait(root, name, serde_json::json!({"attempt":attempt}))?;
        wait(
            root,
            &format!("{name}-{attempt}"),
            serde_json::json!({"attempt":attempt}),
        )?;
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, attempt);
    Ok(())
}

pub(crate) fn transfer_checkpoint(
    root: &Path,
    name: &str,
    transfer: crate::domain::TransferId,
) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        wait(root, name, serde_json::json!({"transfer":transfer}))?;
        wait(
            root,
            &format!("{name}-{transfer}"),
            serde_json::json!({"transfer":transfer}),
        )?;
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, transfer);
    Ok(())
}

pub(crate) fn prune_checkpoint(root: &Path, name: &str, request: RequestId) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        wait(root, name, serde_json::json!({"request_id":request}))?;
        wait(
            root,
            &format!("{name}-{request}"),
            serde_json::json!({"request_id":request}),
        )?;
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, request);
    Ok(())
}

pub(crate) fn publisher_checkpoint(
    root: &Path,
    name: &str,
    workload: crate::domain::WorkloadId,
) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        wait(root, name, serde_json::json!({"workload":workload}))?;
        wait(
            root,
            &format!("{name}-{workload}"),
            serde_json::json!({"workload":workload}),
        )?;
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = (root, name, workload);
    Ok(())
}

#[cfg(feature = "fault-injection")]
fn wait(root: &Path, name: &str, mut record: serde_json::Value) -> io::Result<()> {
    let flag = root.join("faults").join(name);
    if flag.exists() {
        record["process"] =
            serde_json::to_value(crate::host::process_identity(std::process::id())?)
                .map_err(io::Error::other)?;
        record["host_boot_id"] = crate::host::boot_id()?.into();
        crate::host::atomic_json(&flag.with_extension("reached"), &record)?;
        while flag.exists() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    Ok(())
}
