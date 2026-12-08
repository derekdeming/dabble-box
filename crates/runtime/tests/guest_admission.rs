#![cfg(feature = "host")]
#![allow(clippy::unwrap_used)]

use dabblebox_core::{
    API_VERSION, SandboxId,
    protocol::{GUEST_PORT, GuestOperation, GuestReply, GuestRequest, GuestResponse},
};
use dabblebox_runtime::{
    RuntimeError,
    framing::{read_frame, write_frame},
    guest_client::GuestClient,
};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    time::{Instant, sleep, timeout},
};

async fn accept(listener: &UnixListener) -> BufReader<UnixStream> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("CONNECT {GUEST_PORT}\n"));
    stream.get_mut().write_all(b"OK 1\n").await.unwrap();
    stream
}

async fn reply(stream: &mut BufReader<UnixStream>, request: GuestRequest, reply: GuestReply) {
    write_frame(
        stream,
        &GuestResponse {
            version: API_VERSION,
            request_id: request.request_id,
            reply,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_slow_identity_reply_can_finish_within_the_startup_deadline() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("vsock");
    let client = GuestClient::new(socket.clone());
    let sandbox = SandboxId::new();
    let server = async {
        // The VM socket and guest listener become available in separate stages.
        sleep(Duration::from_millis(15)).await;
        let listener = UnixListener::bind(socket).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut unavailable = BufReader::new(stream);
        unavailable.read_line(&mut String::new()).await.unwrap();
        unavailable.get_mut().shutdown().await.unwrap();
        let mut stream = accept(&listener).await;
        let request: GuestRequest = read_frame(&mut stream).await.unwrap();
        assert!(
            matches!(&request.operation, GuestOperation::Reidentify { identity } if identity.sandbox == sandbox && identity.generation == 1 && identity.validate().is_ok())
        );
        sleep(Duration::from_millis(2150)).await;
        reply(&mut stream, request, GuestReply::Acknowledged).await;
        let mut stream = accept(&listener).await;
        let request: GuestRequest = read_frame(&mut stream).await.unwrap();
        assert!(
            matches!(request.operation, GuestOperation::Release {sandbox: id, generation: 1} if id == sandbox)
        );
        reply(&mut stream, request, GuestReply::Acknowledged).await;
    };
    let until = Instant::now() + Duration::from_secs(8);
    let (result, serving) = tokio::join!(
        client.admit(sandbox, 1, until, || Ok(())),
        timeout(Duration::from_secs(9), server)
    );
    result.unwrap();
    serving.unwrap();
}

#[tokio::test]
async fn an_unacknowledged_identity_expires_without_releasing_the_guest() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("vsock");
    let listener = UnixListener::bind(&socket).unwrap();
    let client = GuestClient::new(socket);
    let server = async {
        let mut stream = accept(&listener).await;
        let request: GuestRequest = read_frame(&mut stream).await.unwrap();
        assert!(matches!(
            request.operation,
            GuestOperation::Reidentify { .. }
        ));
        // The client closes its one outstanding request at the deadline.
        assert_eq!(stream.read_line(&mut String::new()).await.unwrap(), 0);
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    };
    let until = Instant::now() + Duration::from_millis(200);
    let (result, serving) = tokio::join!(
        client.admit(SandboxId::new(), 1, until, || Ok(())),
        timeout(Duration::from_secs(3), server)
    );
    assert!(matches!(result, Err(RuntimeError::Deadline)));
    serving.unwrap();
}

#[tokio::test]
async fn a_release_reply_must_acknowledge_the_operation() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("vsock");
    let listener = UnixListener::bind(&socket).unwrap();
    let client = GuestClient::new(socket);
    let server = async {
        let mut stream = accept(&listener).await;
        let identity = read_frame(&mut stream).await.unwrap();
        reply(&mut stream, identity, GuestReply::Acknowledged).await;
        let mut stream = accept(&listener).await;
        let release = read_frame(&mut stream).await.unwrap();
        reply(
            &mut stream,
            release,
            GuestReply::Status {
                ready: false,
                active_commands: 0,
            },
        )
        .await;
    };
    let until = Instant::now() + Duration::from_secs(2);
    let (result, serving) = tokio::join!(
        client.admit(SandboxId::new(), 1, until, || Ok(())),
        timeout(Duration::from_secs(3), server)
    );
    assert!(
        matches!(result, Err(RuntimeError::Protocol(message)) if message == "unexpected release reply")
    );
    serving.unwrap();
}
