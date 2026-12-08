#![allow(clippy::unwrap_used)]
use dabblebox_runtime::{
    framing::{read_frame, write_frame},
    process::run_limited,
};
use std::time::Duration;
use tokio::{io::AsyncWriteExt, process::Command};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn framed_io_preserves_messages_and_rejects_oversized_headers_before_allocation() {
    let (mut writer, mut reader) = tokio::io::duplex(4096);
    let send = tokio::spawn(async move {
        write_frame(&mut writer, &vec!["hello", "world"])
            .await
            .unwrap();
        writer.write_u32(u32::MAX).await.unwrap();
    });
    assert_eq!(
        read_frame::<Vec<String>>(&mut reader).await.unwrap(),
        ["hello", "world"]
    );
    assert!(read_frame::<Vec<String>>(&mut reader).await.is_err());
    send.await.unwrap();
}
#[tokio::test]
async fn child_output_and_lifetime_are_bounded() {
    let result = run_limited(
        Command::new("/usr/bin/yes"),
        4096,
        Duration::from_secs(5),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(result.output_limited);
    assert!(result.stdout.len() + result.stderr.len() <= 4096);
    let mut command = Command::new("/bin/sleep");
    command.arg("10");
    let before = std::time::Instant::now();
    let result = run_limited(
        command,
        4096,
        Duration::from_millis(50),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(result.timed_out);
    assert!(before.elapsed() < Duration::from_secs(2));
}
