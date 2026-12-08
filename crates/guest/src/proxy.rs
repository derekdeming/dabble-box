use dabblebox_core::protocol::{PROXY_PORT, ProxyReply, ProxyTarget};
use dabblebox_runtime::{
    Result, RuntimeError,
    framing::{read_frame_with_limit, write_frame},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tokio_vsock::{VsockAddr, VsockStream};

pub async fn run(maximum: usize, stop: CancellationToken) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:18080").await?;
    let slots = Arc::new(Semaphore::new(maximum));
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            _=stop.cancelled()=>break,
            Some(result)=tasks.join_next(),if !tasks.is_empty()=>{if let Err(error)=result {tracing::warn!(error=%error,"guest proxy worker exited");}},
            accepted=listener.accept()=>{let (stream,_)=accepted?;let Ok(permit)=slots.clone().try_acquire_owned() else {continue;};tasks.spawn(async move {let _permit=permit;match tokio::time::timeout(Duration::from_secs(300),serve(stream)).await {Ok(Ok(()))=>{},_=>tracing::debug!("guest proxy connection ended")}});}
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}
async fn serve(mut client: TcpStream) -> Result<()> {
    let (header, end) = tokio::time::timeout(Duration::from_secs(5), async {
        let mut header = Vec::new();
        let mut buffer = [0; 4096];
        loop {
            let available = (16_usize * 1024)
                .saturating_sub(header.len())
                .min(buffer.len());
            if available == 0 {
                return Err(RuntimeError::Protocol("proxy header too large".into()));
            }
            let count = client.read(&mut buffer[..available]).await?;
            if count == 0 {
                return Err(RuntimeError::Protocol("incomplete proxy header".into()));
            }
            let search = header.len().saturating_sub(3);
            header.extend_from_slice(&buffer[..count]);
            if let Some(index) = header[search..]
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
            {
                return Ok((header, search + index + 4));
            }
        }
    })
    .await
    .map_err(|_| RuntimeError::Deadline)??;
    let text = std::str::from_utf8(&header[..end])
        .map_err(|_| RuntimeError::Protocol("proxy header is not UTF8".into()))?;
    let mut lines = text.split("\r\n");
    let line = lines
        .next()
        .ok_or_else(|| RuntimeError::Protocol("proxy request line missing".into()))?;
    let parts = line.split_whitespace().collect::<Vec<_>>();
    if parts.len() != 3 || !matches!(parts[2], "HTTP/1.0" | "HTTP/1.1") {
        return Err(RuntimeError::Protocol("unsupported proxy request".into()));
    }
    let connect = parts[0] == "CONNECT";
    let (host, port, path) = if connect {
        let authority: http::uri::Authority = parts[1]
            .parse()
            .map_err(|_| RuntimeError::Protocol("invalid CONNECT authority".into()))?;
        let port = authority
            .port_u16()
            .ok_or_else(|| RuntimeError::Protocol("CONNECT needs an explicit port".into()))?;
        (authority.host().to_ascii_lowercase(), port, String::new())
    } else {
        let uri: http::Uri = parts[1]
            .parse()
            .map_err(|_| RuntimeError::Protocol("invalid proxy URI".into()))?;
        if uri.scheme_str() != Some("http") {
            return Err(RuntimeError::Protocol("use CONNECT for HTTPS".into()));
        }
        (
            uri.host()
                .ok_or_else(|| RuntimeError::Protocol("proxy host missing".into()))?
                .to_ascii_lowercase(),
            uri.port_u16().unwrap_or(80),
            uri.path_and_query()
                .map_or("/", |path| path.as_str())
                .to_owned(),
        )
    };
    let mut upstream =
        VsockStream::connect(VsockAddr::new(libc::VMADDR_CID_HOST, PROXY_PORT)).await?;
    write_frame(&mut upstream, &ProxyTarget { host, port }).await?;
    let reply: ProxyReply = read_frame_with_limit(&mut upstream, 4096).await?;
    if !reply.accepted {
        client
            .write_all(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            .await?;
        return Ok(());
    }
    if connect {
        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
    } else {
        let mut outgoing = format!("{} {} {}\r\n", parts[0], path, parts[2]);
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let name = line
                .split(':')
                .next()
                .ok_or_else(|| RuntimeError::Protocol("proxy header".into()))?;
            if name.eq_ignore_ascii_case("proxy-authorization")
                || name.eq_ignore_ascii_case("proxy-connection")
            {
                continue;
            }
            outgoing.push_str(line);
            outgoing.push_str("\r\n");
        }
        outgoing.push_str("\r\n");
        upstream.write_all(outgoing.as_bytes()).await?;
    }
    if end < header.len() {
        upstream.write_all(&header[end..]).await?;
    }
    tokio::io::copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
