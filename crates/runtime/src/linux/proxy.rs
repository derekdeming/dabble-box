use crate::{
    Result, RuntimeError,
    framing::{read_frame_with_limit, write_frame},
};
use dabblebox_core::{
    policy::{EgressPolicy, public_address},
    protocol::{ProxyReply, ProxyTarget},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpStream, UnixListener, UnixStream},
    sync::Semaphore,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

pub struct ProxyService {
    pub gate: Arc<AtomicBool>,
    stop: CancellationToken,
    worker: Option<JoinHandle<Result<()>>>,
}
impl ProxyService {
    pub fn start(
        path: &Path,
        uid: u32,
        policy: EgressPolicy,
        maximum_connections: usize,
        deadline: Duration,
    ) -> Result<Self> {
        policy.validate()?;
        if maximum_connections == 0 || maximum_connections > 1024 || deadline.is_zero() {
            return Err(RuntimeError::Configuration("invalid proxy limits".into()));
        }
        let listener = UnixListener::bind(path)?;
        super::filesystem::set_owner(path, uid, uid)?;
        let gate = Arc::new(AtomicBool::new(false));
        let admitted = gate.clone();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let worker = tokio::spawn(async move {
            let slots = Arc::new(Semaphore::new(maximum_connections));
            let policy = Arc::new(policy);
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _=stopped.cancelled()=>break,
                    Some(result)=connections.join_next(),if !connections.is_empty()=>{if let Err(error)=result {tracing::warn!(error=%error,"proxy worker stopped");}},
                    accepted=listener.accept()=>{
                        let (stream,_)=accepted?;
                        let Ok(permit)=slots.clone().try_acquire_owned() else {tracing::warn!("proxy connection limit reached");continue;};
                        let policy=policy.clone();let gate=admitted.clone();let cancelled=stopped.clone();
                        connections.spawn(async move {
                            let _permit=permit;
                            let result=tokio::select! {_=cancelled.cancelled()=>Ok(()),result=tokio::time::timeout(deadline,serve(stream,&policy,&gate))=>result.map_err(|_|RuntimeError::Deadline).and_then(|result|result)};
                            if let Err(error)=result {tracing::warn!(error=%error,"proxy connection ended");}
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self {
            gate,
            stop,
            worker: Some(worker),
        })
    }
    pub fn open(&self) {
        self.gate.store(true, Ordering::Release);
    }
    pub fn close(&self) {
        self.gate.store(false, Ordering::Release);
    }
    pub async fn stop(mut self) -> Result<()> {
        self.stop.cancel();
        if let Some(worker) = self.worker.take() {
            worker.await.map_err(|_| RuntimeError::Worker)??;
        }
        Ok(())
    }
}
impl Drop for ProxyService {
    fn drop(&mut self) {
        self.gate.store(false, Ordering::Release);
        self.stop.cancel();
    }
}

async fn serve(mut stream: UnixStream, policy: &EgressPolicy, gate: &AtomicBool) -> Result<()> {
    let target: ProxyTarget = read_frame_with_limit(&mut stream, 4096).await?;
    if !gate.load(Ordering::Acquire) || !policy.permits(&target.host, target.port) {
        write_frame(
            &mut stream,
            &ProxyReply {
                accepted: false,
                message: "egress denied".into(),
            },
        )
        .await?;
        return Ok(());
    }
    let addresses = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::lookup_host((target.host.as_str(), target.port)),
    )
    .await
    .map_err(|_| RuntimeError::Deadline)??
    .take(65)
    .collect::<Vec<_>>();
    if addresses.is_empty()
        || addresses.len() > 64
        || addresses
            .iter()
            .any(|address| !public_address(address.ip()))
    {
        write_frame(
            &mut stream,
            &ProxyReply {
                accepted: false,
                message: "destination is not a public address".into(),
            },
        )
        .await?;
        return Ok(());
    }
    let address = addresses[0];
    let mut upstream = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(address))
        .await
        .map_err(|_| RuntimeError::Deadline)??;
    if !gate.load(Ordering::Acquire) {
        return Err(RuntimeError::Protocol(
            "egress gate closed during connection".into(),
        ));
    }
    write_frame(
        &mut stream,
        &ProxyReply {
            accepted: true,
            message: String::new(),
        },
    )
    .await?;
    // Re-check admission while forwarding so snapshot quiescence closes existing tunnels too.
    let forwarding = tokio::io::copy_bidirectional(&mut stream, &mut upstream);
    tokio::pin!(forwarding);
    let mut check = tokio::time::interval(Duration::from_millis(25));
    loop {
        tokio::select! {result=&mut forwarding=>{result?;return Ok(());},_=check.tick()=>{if !gate.load(Ordering::Acquire){return Ok(());}}}
    }
}
