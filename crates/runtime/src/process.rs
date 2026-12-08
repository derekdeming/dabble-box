use crate::{Result, RuntimeError};
use dabblebox_core::protocol::ExecResult;
use std::{
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command, sync::Notify};
use tokio_util::sync::CancellationToken;

struct OutputBudget {
    remaining: AtomicUsize,
    limited: AtomicBool,
    notify: Notify,
}
async fn capture(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    budget: Arc<OutputBudget>,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(bytes);
        }
        let previous = budget
            .remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                Some(remaining.saturating_sub(count))
            })
            .map_err(|_| RuntimeError::Worker)?;
        let accepted = count.min(previous);
        bytes.extend_from_slice(&buffer[..accepted]);
        if accepted < count {
            budget.limited.store(true, Ordering::Release);
            budget.notify.notify_one();
            return Ok(bytes);
        }
    }
}

pub async fn run_limited(
    mut command: Command,
    output_bytes: usize,
    deadline: Duration,
    cancellation: CancellationToken,
) -> Result<ExecResult> {
    if output_bytes == 0 || output_bytes > 2 * 1024 * 1024 || deadline.is_zero() {
        return Err(RuntimeError::Configuration(
            "invalid child process limits".into(),
        ));
    }
    let end = tokio::time::Instant::now() + deadline;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| RuntimeError::Child("stdout pipe missing".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| RuntimeError::Child("stderr pipe missing".into()))?;
    let budget = Arc::new(OutputBudget {
        remaining: AtomicUsize::new(output_bytes),
        limited: AtomicBool::new(false),
        notify: Notify::new(),
    });
    let readers = async {
        tokio::try_join!(
            capture(stdout, budget.clone()),
            capture(stderr, budget.clone())
        )
    };
    tokio::pin!(readers);
    let mut timed_out = false;
    let mut cancelled = false;
    let output = tokio::select! {
        result = &mut readers => Some(result?),
        _ = budget.notify.notified() => None,
        _ = tokio::time::sleep_until(end) => { timed_out = true; None },
        _ = cancellation.cancelled() => { cancelled = true; None },
    };
    if output.is_none() && child.try_wait()?.is_none() {
        child.kill().await?;
    }
    let status = match tokio::time::timeout_at(end, child.wait()).await {
        Ok(result) => result?,
        Err(_) => {
            if child.try_wait()?.is_none() {
                child.kill().await?;
            }
            timed_out = true;
            child.wait().await?
        }
    };
    let (stdout, stderr) = match output {
        Some(output) => output,
        None => tokio::time::timeout(Duration::from_secs(1), readers)
            .await
            .map_err(|_| RuntimeError::Deadline)??,
    };
    if cancelled {
        return Err(RuntimeError::Cancelled);
    }
    Ok(ExecResult {
        exit_code: status.code(),
        timed_out,
        output_limited: budget.limited.load(Ordering::Acquire),
        stdout,
        stderr,
    })
}

pub async fn run_checked(
    program: &std::path::Path,
    arguments: &[String],
    deadline: Duration,
) -> Result<()> {
    let mut command = Command::new(program);
    command.args(arguments);
    let result = run_limited(command, 64 * 1024, deadline, CancellationToken::new()).await?;
    if result.exit_code != Some(0) || result.timed_out || result.output_limited {
        return Err(RuntimeError::Child(format!(
            "{} did not complete successfully",
            program.display()
        )));
    }
    Ok(())
}
