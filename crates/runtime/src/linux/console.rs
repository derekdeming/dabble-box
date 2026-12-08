use crate::{Result, RuntimeError};
use std::{collections::VecDeque, path::PathBuf, time::Duration};
use tokio::{
    io::AsyncReadExt,
    process::{ChildStderr, ChildStdout},
    task::JoinHandle,
};

/// Drain guest/VMM output without allowing it to fill host memory or block the VMM.
/// Only a bounded tail is retained in the host's private diagnostic directory.
pub struct Console {
    worker: Option<JoinHandle<Result<()>>>,
}
impl Console {
    pub fn start(mut stdout: ChildStdout, mut stderr: ChildStderr, path: PathBuf) -> Self {
        let worker = tokio::spawn(async move {
            let mut tail = VecDeque::with_capacity(64 * 1024);
            let (mut output, mut errors) = ([0_u8; 4096], [0_u8; 4096]);
            let (mut out_open, mut err_open) = (true, true);
            while out_open || err_open {
                let bytes = tokio::select! {
                    result = stdout.read(&mut output), if out_open => { let count = result?; out_open = count != 0; &output[..count] }
                    result = stderr.read(&mut errors), if err_open => { let count = result?; err_open = count != 0; &errors[..count] }
                };
                let remove = (tail.len() + bytes.len()).saturating_sub(64 * 1024);
                tail.drain(..remove);
                tail.extend(bytes);
            }
            tokio::fs::create_dir_all(path.parent().ok_or(RuntimeError::Worker)?).await?;
            let bytes: Vec<u8> = tail.into_iter().collect();
            tokio::fs::write(path, bytes).await?;
            Ok(())
        });
        Self {
            worker: Some(worker),
        }
    }
    pub async fn finish(mut self, deadline: Duration) -> Result<()> {
        let mut worker = self.worker.take().ok_or(RuntimeError::Worker)?;
        match tokio::time::timeout(deadline, &mut worker).await {
            Ok(result) => result.map_err(|_| RuntimeError::Worker)?,
            Err(_) => {
                worker.abort();
                let _ = worker.await;
                Err(RuntimeError::Deadline)
            }
        }
    }
}
impl Drop for Console {
    fn drop(&mut self) {
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}
