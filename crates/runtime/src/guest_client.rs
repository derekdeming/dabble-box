use crate::{
    Result, RuntimeError,
    framing::{read_frame, write_frame},
};
use dabblebox_core::{
    API_VERSION, SandboxId,
    protocol::{GUEST_PORT, GuestOperation, GuestReply, GuestRequest, GuestResponse, Identity},
};
use std::{io::ErrorKind, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::{Instant, sleep, timeout, timeout_at},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct GuestClient {
    socket: PathBuf,
}
impl GuestClient {
    pub fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    async fn connect(&self) -> Result<Option<BufReader<UnixStream>>> {
        let mut stream = UnixStream::connect(&self.socket).await?;
        stream
            .write_all(format!("CONNECT {GUEST_PORT}\n").as_bytes())
            .await?;
        let mut stream = BufReader::new(stream);
        let mut response = Vec::new();
        (&mut stream)
            .take(128)
            .read_until(b'\n', &mut response)
            .await?;
        Ok((response.starts_with(b"OK ") && response.ends_with(b"\n")).then_some(stream))
    }

    async fn exchange(
        mut stream: BufReader<UnixStream>,
        operation: GuestOperation,
    ) -> Result<GuestReply> {
        let request = GuestRequest::new(operation);
        write_frame(&mut stream, &request).await?;
        let reply: GuestResponse = read_frame(&mut stream).await?;
        if reply.version != API_VERSION || reply.request_id != request.request_id {
            return Err(RuntimeError::Protocol(
                "guest response identity mismatch".into(),
            ));
        }
        match reply.reply {
            GuestReply::Error { code, message } => {
                Err(RuntimeError::Protocol(format!("guest {code}: {message}")))
            }
            reply => Ok(reply),
        }
    }

    pub async fn request(
        &self,
        operation: GuestOperation,
        deadline: Duration,
    ) -> Result<GuestReply> {
        timeout(deadline, async {
            let stream = self.connect().await?.ok_or_else(|| {
                RuntimeError::Protocol("vsock connection was not accepted".into())
            })?;
            Self::exchange(stream, operation).await
        })
        .await
        .map_err(|_| RuntimeError::Deadline)?
    }

    // Retry only the transport handshake. Once an operation is sent, a missing
    // reply leaves its outcome unknown and the caller must tear down the VM.
    async fn wait_connection(
        &self,
        check_health: &mut impl FnMut() -> Result<()>,
    ) -> Result<BufReader<UnixStream>> {
        let mut delay = Duration::from_millis(1);
        loop {
            check_health()?;
            match self.connect().await {
                Ok(Some(stream)) => return Ok(stream),
                Ok(None) => {}
                Err(RuntimeError::Io(e))
                    if matches!(
                        e.kind(),
                        ErrorKind::NotFound
                            | ErrorKind::ConnectionRefused
                            | ErrorKind::ConnectionReset
                            | ErrorKind::BrokenPipe
                    ) => {}
                Err(e) => return Err(e),
            }
            sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(50));
        }
    }

    pub async fn admit(
        &self,
        sandbox: SandboxId,
        generation: u64,
        until: Instant,
        mut check_health: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        timeout_at(until, async {
            let stream = self.wait_connection(&mut check_health).await?;
            let mut entropy = vec![0; 32];
            getrandom::fill(&mut entropy)
                .map_err(|_| RuntimeError::Configuration("host entropy unavailable".into()))?;
            let identity = Identity {
                sandbox,
                generation,
                machine_id: Uuid::new_v4(),
                unix_ms: crate::unix_ms()?,
                entropy,
            };
            let reply = Self::exchange(stream, GuestOperation::Reidentify { identity }).await?;
            if !matches!(reply, GuestReply::Acknowledged) {
                return Err(RuntimeError::Protocol("unexpected reidentify reply".into()));
            }
            let stream = self.wait_connection(&mut check_health).await?;
            let reply = Self::exchange(
                stream,
                GuestOperation::Release {
                    sandbox,
                    generation,
                },
            )
            .await?;
            if !matches!(reply, GuestReply::Acknowledged) {
                return Err(RuntimeError::Protocol("unexpected release reply".into()));
            }
            Ok(())
        })
        .await
        .map_err(|_| RuntimeError::Deadline)?
    }
}
