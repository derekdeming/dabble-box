use crate::{
    Result, RuntimeError,
    framing::{read_frame, write_frame},
};
use dabblebox_core::{
    API_VERSION,
    protocol::{GUEST_PORT, GuestOperation, GuestReply, GuestRequest, GuestResponse},
};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

#[derive(Clone)]
pub struct GuestClient {
    socket: PathBuf,
}
impl GuestClient {
    pub fn new(socket: PathBuf) -> Self {
        Self { socket }
    }
    pub async fn request(
        &self,
        operation: GuestOperation,
        deadline: Duration,
    ) -> Result<GuestReply> {
        tokio::time::timeout(deadline, async {
            let mut stream = UnixStream::connect(&self.socket).await?;
            stream
                .write_all(format!("CONNECT {GUEST_PORT}\n").as_bytes())
                .await?;
            let mut stream = BufReader::new(stream);
            let mut response = Vec::new();
            use tokio::io::AsyncReadExt;
            (&mut stream)
                .take(128)
                .read_until(b'\n', &mut response)
                .await?;
            if !response.starts_with(b"OK ") || !response.ends_with(b"\n") {
                return Err(RuntimeError::Protocol(
                    "vsock connection was not accepted".into(),
                ));
            }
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
        })
        .await
        .map_err(|_| RuntimeError::Deadline)?
    }
}
