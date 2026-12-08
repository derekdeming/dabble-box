use crate::{
    journal::{Record, discard_uncertain},
    manager::Manager,
};
use dabblebox_core::{
    manifest::SnapshotManifest,
    protocol::{CaptureSnapshot, GuestOperation, GuestReply, SandboxView},
    state::SandboxState,
};
use dabblebox_runtime::{
    Result, RuntimeError,
    linux::vm::{CapturedSnapshot, VirtualMachine, VmSource},
    unix_ms,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

#[derive(Clone)]
pub struct Handle {
    pub sender: mpsc::Sender<VmCommand>,
    pub current: watch::Receiver<SandboxView>,
}
pub enum VmCommand {
    Guest(
        GuestOperation,
        Duration,
        oneshot::Sender<Result<GuestReply>>,
    ),
    Capture(CaptureSnapshot, oneshot::Sender<Result<CapturedSnapshot>>),
    Published(Arc<SnapshotManifest>),
    PublicationFailed,
    Stop(oneshot::Sender<Result<SandboxView>>),
}
impl Handle {
    pub async fn wait_ready(&self, deadline: Duration) -> Result<SandboxView> {
        let mut current = self.current.clone();
        tokio::time::timeout(deadline, async move {
            loop {
                let view = current.borrow().clone();
                match view.state {
                    SandboxState::Ready => return Ok(view),
                    SandboxState::Stopped | SandboxState::Failed => {
                        return Err(RuntimeError::Child(
                            view.failure.unwrap_or_else(|| "sandbox is stopped".into()),
                        ));
                    }
                    _ => current.changed().await.map_err(|_| RuntimeError::Worker)?,
                }
            }
        })
        .await
        .map_err(|_| RuntimeError::Deadline)?
    }
    pub async fn request(
        &self,
        operation: GuestOperation,
        deadline: Duration,
    ) -> Result<GuestReply> {
        let (sender, receiver) = oneshot::channel();
        self.sender
            .send(VmCommand::Guest(operation, deadline, sender))
            .await
            .map_err(|_| RuntimeError::Worker)?;
        receiver.await.map_err(|_| RuntimeError::Worker)?
    }
}

pub async fn run(
    manager: Arc<Manager>,
    mut record: Record,
    source: VmSource,
    mut commands: mpsc::Receiver<VmCommand>,
    views: watch::Sender<SandboxView>,
) {
    let started = VirtualMachine::start(
        record.view.id,
        record.request.tenant.clone(),
        record.request.resources,
        source,
        record.request.egress.clone(),
        record.uid,
        manager.config.runtime.clone(),
        manager.repository.clone(),
        manager.catalog.clone(),
        manager.slots.clone(),
    )
    .await;
    let mut vm = match started {
        Ok(vm) => vm,
        Err(error) => {
            record.view.state = SandboxState::Failed;
            record.view.failure = Some(error.to_string());
            let clean = discard_uncertain(&manager.config.runtime, &record)
                .await
                .is_ok();
            if let Err(error) = manager.finished(&mut record, clean).await {
                tracing::error!(error=%error,"failed startup journal update");
            }
            let _ = views.send(record.view);
            return;
        }
    };
    record.view.state = SandboxState::Ready;
    if let Err(error) = manager.update(&mut record).await {
        tracing::error!(error=%error,"ready journal update failed");
        let _ = vm.shutdown().await;
        record.view.state = SandboxState::Failed;
        record.view.failure = Some(error.to_string());
        let clean = discard_uncertain(&manager.config.runtime, &record)
            .await
            .is_ok();
        let _ = manager.finished(&mut record, clean).await;
        let _ = views.send(record.view);
        return;
    }
    let _ = views.send(record.view.clone());
    let mut jobs: JoinSet<(oneshot::Sender<Result<GuestReply>>, Result<GuestReply>)> =
        JoinSet::new();
    let mut health = tokio::time::interval(Duration::from_millis(250));
    let mut stop_reply = None;
    let failure = loop {
        tokio::select! {
            _=manager.stop.cancelled()=>break None,
            Some(result)=jobs.join_next(),if !jobs.is_empty()=>{match result {Ok((reply,result))=>{let _=reply.send(result);},Err(error)=>break Some(format!("guest request worker failed: {error}"))}},
            _=health.tick()=>{
                match unix_ms(){Ok(now) if now>=record.view.expires_unix_ms=>break None,Err(error)=>break Some(error.to_string()),_=>{}}
                if let Err(error)=vm.check_health(){break Some(error.to_string());}
            }
            command=commands.recv()=>{
                let Some(command)=command else{break None;};
                match command {
                    VmCommand::Guest(operation,deadline,mut reply)=>{
                        if record.view.state!=SandboxState::Ready||jobs.len()>=32{let _=reply.send(Err(RuntimeError::Configuration("sandbox is busy or not ready".into())));continue;}
                        let guest=vm.guest.clone();jobs.spawn(async move {let result=tokio::select! {result=guest.request(operation,deadline)=>result,_=reply.closed()=>Err(RuntimeError::Cancelled)};(reply,result)});
                    }
                    VmCommand::Capture(request,reply)=>{
                        if !jobs.is_empty(){let _=reply.send(Err(RuntimeError::Configuration("snapshot requires idle commands and file transfers".into())));continue;}
                        if let Err(error)=vm.validate_capture(&request){let _=reply.send(Err(error));continue;}
                        record.view.state=SandboxState::Quiescing;if let Err(error)=manager.update(&mut record).await{let _=reply.send(Err(error));break Some("snapshot journal failed".into());}let _=views.send(record.view.clone());
                        let result=tokio::select! {_=manager.stop.cancelled()=>Err(RuntimeError::Cancelled),result=vm.capture(request)=>result};
                        match result {
                            Ok(captured)=>{record.view.state=SandboxState::Ready;if let Err(error)=manager.update(&mut record).await{let _=reply.send(Err(error));break Some("snapshot journal failed".into());}let _=views.send(record.view.clone());let _=reply.send(Ok(captured));}
                            Err(error)=>{let message=error.to_string();let _=reply.send(Err(error));break Some(message);}
                        }
                    }
                    VmCommand::Published(manifest)=>vm.commit_snapshot(manifest),
                    VmCommand::PublicationFailed=>vm.invalidate_snapshot_base(),
                    VmCommand::Stop(reply)=>{stop_reply=Some(reply);break None;}
                }
            }
        }
    };
    record.view.state = SandboxState::Stopping;
    let _ = views.send(record.view.clone());
    if let Err(error) = manager.update(&mut record).await {
        tracing::error!(error=%error,"stopping journal update failed");
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
    let cleanup = vm.shutdown().await;
    let (clean, failure) = match cleanup {
        Ok(()) => (true, failure),
        Err(error) => {
            tracing::error!(error=%error,"VM shutdown failed");
            let clean = discard_uncertain(&manager.config.runtime, &record)
                .await
                .is_ok();
            (clean, Some(error.to_string()))
        }
    };
    record.view.state = if failure.is_some() {
        SandboxState::Failed
    } else {
        SandboxState::Stopped
    };
    record.view.failure = failure;
    if let Err(error) = manager.finished(&mut record, clean).await {
        tracing::error!(error=%error,"terminal journal update failed");
    }
    let _ = views.send(record.view.clone());
    if let Some(reply) = stop_reply {
        let _ = reply.send(if clean {
            Ok(record.view)
        } else {
            Err(RuntimeError::Worker)
        });
    }
}
