use crate::{
    config::GuestConfig,
    files, proxy,
    services::Services,
    workloads::{self, ProcessGroup},
};
use dabblebox_core::{
    API_VERSION,
    protocol::{GUEST_PORT, GuestOperation, GuestReply, GuestRequest, GuestResponse, Identity},
    state::RestoreGate,
};
use dabblebox_runtime::{
    Result, RuntimeError,
    framing::{read_frame, write_frame},
    process::run_limited,
};
use std::{collections::BTreeSet, os::fd::AsRawFd, sync::Arc, time::Duration};
use tokio::{
    io::AsyncReadExt,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tokio_vsock::{VsockAddr, VsockListener, VsockStream};
use uuid::Uuid;

struct Envelope {
    request: GuestRequest,
    reply: oneshot::Sender<GuestReply>,
    cancel: CancellationToken,
}
struct Agent {
    config: Arc<GuestConfig>,
    gate: RestoreGate,
    identity: Option<Identity>,
    snapshot: Option<Uuid>,
    services: Services,
    consumed: BTreeSet<Uuid>,
    poisoned: bool,
}

pub async fn run(config: GuestConfig) -> Result<()> {
    let config = Arc::new(config);
    let stop = CancellationToken::new();
    let (sender, receiver) = mpsc::channel(config.maximum_connections);
    let actor_stop = stop.clone();
    let actor_config = config.clone();
    let mut actor = tokio::spawn(async move {
        Agent {
            config: actor_config,
            gate: RestoreGate::default(),
            identity: None,
            snapshot: None,
            services: Services::default(),
            consumed: BTreeSet::new(),
            poisoned: false,
        }
        .run(receiver, actor_stop)
        .await
    });
    let proxy_stop = stop.clone();
    let connections = config.maximum_connections;
    let mut proxy = tokio::spawn(async move { proxy::run(connections, proxy_stop).await });
    let listener = VsockListener::bind(VsockAddr::new(libc::VMADDR_CID_ANY, GUEST_PORT))?;
    let slots = Arc::new(Semaphore::new(config.maximum_connections));
    let mut clients = JoinSet::new();
    let outcome = loop {
        tokio::select! {
            result=&mut actor=>break result.map_err(|_|RuntimeError::Worker)?,
            result=&mut proxy=>break result.map_err(|_|RuntimeError::Worker)?,
            _=tokio::signal::ctrl_c()=>break Ok(()),
            Some(result)=clients.join_next(),if !clients.is_empty()=>{if let Err(error)=result{tracing::warn!(error=%error,"guest connection task failed");}},
            accepted=listener.accept()=>{
                let (stream,address)=accepted?;
                if address.cid()!=libc::VMADDR_CID_HOST{continue;}
                let Ok(permit)=slots.clone().try_acquire_owned() else{tracing::warn!("guest connection limit reached");continue;};let sender=sender.clone();
                clients.spawn(async move{let _permit=permit;if let Err(error)=connection(stream,sender).await{tracing::debug!(error=%error,"guest connection closed");}});
            }
        }
    };
    stop.cancel();
    drop(sender);
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    if !actor.is_finished() {
        actor.await.map_err(|_| RuntimeError::Worker)??;
    }
    if !proxy.is_finished() {
        proxy.await.map_err(|_| RuntimeError::Worker)??;
    }
    outcome
}

async fn connection(mut stream: VsockStream, sender: mpsc::Sender<Envelope>) -> Result<()> {
    let request: GuestRequest =
        tokio::time::timeout(Duration::from_secs(5), read_frame(&mut stream))
            .await
            .map_err(|_| RuntimeError::Deadline)??;
    let id = request.request_id;
    if request.version != API_VERSION {
        return Err(RuntimeError::Protocol(
            "guest protocol version mismatch".into(),
        ));
    }
    let (reply, mut receiver) = oneshot::channel();
    let cancel = CancellationToken::new();
    let value = Envelope {
        request,
        reply,
        cancel: cancel.clone(),
    };
    if let Err(error) = sender.try_send(value) {
        let response = GuestResponse {
            version: API_VERSION,
            request_id: id,
            reply: GuestReply::Error {
                code: "busy".into(),
                message: "guest request queue is full".into(),
            },
        };
        write_frame(&mut stream, &response).await?;
        drop(error);
        return Ok(());
    }
    let mut byte = [0];
    let reply = tokio::select! {
        result=&mut receiver=>result.map_err(|_|RuntimeError::Worker)?,
        _=stream.read(&mut byte)=>{cancel.cancel();let _=receiver.await;return Err(RuntimeError::Cancelled);}
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        write_frame(
            &mut stream,
            &GuestResponse {
                version: API_VERSION,
                request_id: id,
                reply,
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Deadline)??;
    Ok(())
}

impl Agent {
    async fn run(
        mut self,
        mut receiver: mpsc::Receiver<Envelope>,
        stop: CancellationToken,
    ) -> Result<()> {
        let mut jobs: JoinSet<(oneshot::Sender<GuestReply>, GuestReply)> = JoinSet::new();
        let mut health = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _=stop.cancelled()=>break,
                Some(result)=jobs.join_next(),if !jobs.is_empty()=>{match result {Ok((sender, reply))=>{let _=sender.send(reply);},Err(_)=>{self.poisoned=true;self.gate.close();break;}}},
                _=health.tick()=>{if let Err(error)=self.services.health(){tracing::error!(error=%error,"warm service failure");self.poisoned=true;self.gate.close();break;}},
                message=receiver.recv()=>{
                    let Some(message)=message else {break;};
                    if message.cancel.is_cancelled(){continue;}
                    if let GuestOperation::Execute {request}=&message.request.operation {
                        let problem=if self.poisoned||!self.gate.is_ready(){Some("guest is not ready")}
                            else if jobs.len()>=self.config.maximum_commands{Some("command concurrency limit reached")}
                            else if self.consumed.len()>=self.config.maximum_command_history{Some("command identity capacity reached")}
                            else if self.consumed.contains(&message.request.request_id){Some("command identity already consumed")}
                            else {None};
                        if let Some(problem)=problem {let _=message.reply.send(GuestReply::Error {code:"conflict".into(),message:problem.into()});continue;}
                        if let Err(error)=request.validate(){let _=message.reply.send(error_reply(error.into()));continue;}
                        self.consumed.insert(message.request.request_id);let config=self.config.clone();let request=request.clone();
                        jobs.spawn(async move {
                            let outcome=async {
                                let group=ProcessGroup::create(message.request.request_id,config.maximum_processes).await?;
                                let outcome=match workloads::command(&request,&config,Some(&group)).await {
                                    Ok(command)=>run_limited(command,request.output_bytes,Duration::from_millis(request.timeout_ms),message.cancel).await,
                                    Err(error)=>Err(error),
                                };
                                group.cleanup().await?;outcome
                            }.await;
                            let reply=match outcome {Ok(output)=>GuestReply::Execution {output},Err(error)=>error_reply(error)};(message.reply,reply)
                        });
                        continue;
                    }
                    let active=jobs.len();let reply=match self.apply(message.request.operation,active).await {Ok(reply)=>reply,Err(error)=>{tracing::warn!(error=%error,"guest operation rejected");error_reply(error)}};
                    let _=message.reply.send(reply);
                    if self.poisoned { break; }
                }
            }
        }
        jobs.abort_all();
        while jobs.join_next().await.is_some() {}
        self.services.shutdown().await?;
        if self.poisoned {
            return Err(RuntimeError::Protocol(
                "guest lifecycle became uncertain".into(),
            ));
        }
        Ok(())
    }
    async fn apply(&mut self, operation: GuestOperation, active: usize) -> Result<GuestReply> {
        match operation {
            GuestOperation::Status => Ok(GuestReply::Status {
                ready: self.gate.is_ready() && !self.poisoned,
                active_commands: active,
            }),
            GuestOperation::Reidentify { identity } => {
                identity.validate()?;
                if self.gate.is_ready() || active != 0 {
                    return Err(RuntimeError::Protocol(
                        "reidentification requires a closed workload gate".into(),
                    ));
                }
                let copy = identity.clone();
                let root = self.config.command_root();
                tokio::task::spawn_blocking(move || install_identity(&copy, &root))
                    .await
                    .map_err(|_| RuntimeError::Worker)??;
                self.gate.begin(identity.sandbox, identity.generation);
                self.identity = Some(identity);
                self.snapshot = None;
                self.consumed.clear();
                Ok(GuestReply::Acknowledged)
            }
            GuestOperation::Release {
                sandbox,
                generation,
            } => {
                if self.poisoned {
                    return Err(RuntimeError::Protocol(
                        "guest lifecycle is uncertain".into(),
                    ));
                }
                let identity = self
                    .identity
                    .as_ref()
                    .ok_or_else(|| RuntimeError::Protocol("identity is not installed".into()))?;
                if identity.sandbox != sandbox
                    || identity.generation != generation
                    || self.gate.is_ready()
                {
                    return Err(RuntimeError::Protocol("stale or duplicate release".into()));
                }
                if let Err(error) = self.services.release(&self.config).await {
                    self.poisoned = true;
                    return Err(error);
                }
                self.gate.release(sandbox, generation)?;
                Ok(GuestReply::Acknowledged)
            }
            GuestOperation::Quiesce { operation_id } => {
                if self.poisoned || !self.gate.is_ready() || active != 0 {
                    return Err(RuntimeError::Protocol(
                        "snapshot requires an idle ready guest".into(),
                    ));
                }
                self.gate.close();
                self.snapshot = Some(operation_id);
                let result = async {
                    self.services.prepare(&self.config).await?;
                    workloads::freeze(
                        true,
                        Duration::from_millis(self.config.lifecycle_timeout_ms),
                    )
                    .await?;
                    workloads::flush_filesystem(self.config.clone()).await
                }
                .await;
                if let Err(error) = result {
                    self.poisoned = true;
                    return Err(error);
                }
                Ok(GuestReply::Acknowledged)
            }
            GuestOperation::ContinueOriginal { operation_id } => {
                if self.poisoned || self.snapshot != Some(operation_id) {
                    return Err(RuntimeError::Protocol(
                        "snapshot continuation identity mismatch".into(),
                    ));
                }
                if let Err(error) = self.services.continue_original(&self.config).await {
                    self.poisoned = true;
                    return Err(error);
                }
                let identity = self
                    .identity
                    .as_ref()
                    .ok_or_else(|| RuntimeError::Protocol("identity missing".into()))?;
                self.gate.release(identity.sandbox, identity.generation)?;
                self.snapshot = None;
                Ok(GuestReply::Acknowledged)
            }
            GuestOperation::ReadFile { path, max_bytes } => {
                if !self.gate.is_ready() {
                    return Err(RuntimeError::Protocol("guest is not ready".into()));
                }
                let root = self.config.command_root().join(&self.config.workspace);
                let data =
                    tokio::task::spawn_blocking(move || files::read(&root, &path, max_bytes))
                        .await
                        .map_err(|_| RuntimeError::Worker)??;
                Ok(GuestReply::File { data })
            }
            GuestOperation::WriteFile { path, data } => {
                if !self.gate.is_ready() {
                    return Err(RuntimeError::Protocol("guest is not ready".into()));
                }
                let root = self.config.command_root().join(&self.config.workspace);
                let config = self.config.clone();
                tokio::task::spawn_blocking(move || {
                    files::write(
                        &root,
                        &path,
                        &data,
                        config.workload_uid,
                        config.workload_gid,
                    )
                })
                .await
                .map_err(|_| RuntimeError::Worker)??;
                Ok(GuestReply::Acknowledged)
            }
            GuestOperation::Execute { .. } => Err(RuntimeError::Protocol(
                "execute must use the command queue".into(),
            )),
        }
    }
}
fn error_reply(error: RuntimeError) -> GuestReply {
    GuestReply::Error {
        code: "rejected".into(),
        message: error.to_string(),
    }
}
fn install_identity(identity: &Identity, command_root: &std::path::Path) -> Result<()> {
    let name = format!("box-{}", identity.sandbox);
    if unsafe { libc::sethostname(name.as_ptr().cast(), name.len()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    std::fs::write(
        "/etc/machine-id",
        format!("{}\n", identity.machine_id.simple()),
    )?;
    if command_root != std::path::Path::new("/") {
        std::fs::write(
            command_root.join("etc/machine-id"),
            format!("{}\n", identity.machine_id.simple()),
        )?;
    }
    #[repr(C)]
    struct Entropy {
        bits: i32,
        bytes: i32,
        data: [u8; 32],
    }
    let mut entropy = Entropy {
        bits: 256,
        bytes: 32,
        data: [0; 32],
    };
    entropy.data.copy_from_slice(&identity.entropy);
    let random = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/urandom")?;
    if unsafe { libc::ioctl(random.as_raw_fd(), 0x4008_5203_u64, &entropy) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // Mixing entropy alone does not immediately replace an already initialized CRNG.
    // RNDRESEEDCRNG forces the next kernel random output to use this child's seed.
    if unsafe { libc::ioctl(random.as_raw_fd(), 0x5207_u64) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let time = libc::timespec {
        tv_sec: i64::try_from(identity.unix_ms / 1000)
            .map_err(|_| RuntimeError::Protocol("clock overflow".into()))?,
        tv_nsec: ((identity.unix_ms % 1000) * 1_000_000) as i64,
    };
    if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &time) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
