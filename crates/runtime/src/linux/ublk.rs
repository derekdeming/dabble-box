use crate::{Result, RuntimeError, linux::overlay::OverlayDisk};
use libublk::{
    BufDesc, BufDescList, UblkFlags, UblkIORes,
    ctrl::{UblkCtrl, UblkCtrlBuilder},
    io::{UblkDev, UblkQueue},
};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

pub struct BlockDevice {
    pub path: PathBuf,
    id: i32,
    worker: tokio::task::JoinHandle<Result<()>>,
}
impl BlockDevice {
    pub async fn start(disk: Arc<OverlayDisk>, deadline: std::time::Duration) -> Result<Self> {
        let runtime = tokio::runtime::Handle::current();
        let (sender, receiver) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || -> Result<()> {
            let control = UblkCtrlBuilder::default()
                .name("dabblebox")
                .id(-1)
                .nr_queues(1)
                .depth(32)
                .io_buf_bytes(128 * 1024)
                .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
                .build()
                .map_err(|e| RuntimeError::Protocol(format!("ublk create: {e}")))?;
            let error = Arc::new(Mutex::new(None));
            let queue_error = error.clone();
            let size = disk.bytes();
            let id = control.dev_info().dev_id as i32;
            let queue = move |qid: u16, dev: &UblkDev| {
                let result = (|| -> Result<()> {
                    let mut buffers = dev.alloc_queue_io_bufs();
                    let queue = UblkQueue::new(qid, dev)
                        .map_err(|e| RuntimeError::Protocol(format!("ublk queue: {e}")))?
                        .submit_fetch_commands_unified(BufDescList::Slices(Some(&buffers)))
                        .map_err(|e| RuntimeError::Protocol(format!("ublk fetch: {e}")))?;
                    queue.wait_and_handle_io(|q, tag, _| {
                        let descriptor = q.get_iod(tag);
                        let offset = descriptor.start_sector.checked_mul(512);
                        let count = (descriptor.nr_sectors as usize).checked_mul(512);
                        let operation = descriptor.op_flags & 0xff;
                        let outcome = (|| -> Result<i32> {
                            let offset = offset.ok_or_else(|| {
                                RuntimeError::Protocol("ublk offset overflow".into())
                            })?;
                            let count = count.ok_or_else(|| {
                                RuntimeError::Protocol("ublk length overflow".into())
                            })?;
                            let buffer = buffers.get_mut(tag as usize).ok_or_else(|| {
                                RuntimeError::Protocol("ublk tag outside queue".into())
                            })?;
                            if count > buffer.as_slice().len() {
                                return Err(RuntimeError::Protocol(
                                    "ublk request exceeds buffer".into(),
                                ));
                            }
                            match operation {
                                libublk::sys::UBLK_IO_OP_READ => {
                                    let data = runtime.block_on(disk.read(offset, count))?;
                                    buffer.as_mut_slice()[..count].copy_from_slice(&data);
                                }
                                libublk::sys::UBLK_IO_OP_WRITE => {
                                    runtime.block_on(
                                        disk.write(offset, &buffer.as_slice()[..count]),
                                    )?;
                                    if descriptor.op_flags & libublk::sys::UBLK_IO_F_FUA != 0 {
                                        disk.flush()?;
                                    }
                                }
                                libublk::sys::UBLK_IO_OP_FLUSH => {
                                    disk.flush()?;
                                    return Ok(0);
                                }
                                _ => {
                                    return Err(RuntimeError::Protocol(
                                        "unsupported ublk operation".into(),
                                    ));
                                }
                            }
                            Ok(count as i32)
                        })();
                        let result = match outcome {
                            Ok(result) => result,
                            Err(error) => {
                                tracing::warn!(error=%error,"ublk I/O rejected");
                                -libc::EIO
                            }
                        };
                        if let Some(buffer) = buffers.get(tag as usize) {
                            if let Err(error) = q.complete_io_cmd_unified(
                                tag,
                                BufDesc::Slice(buffer.as_slice()),
                                Ok(UblkIORes::Result(result)),
                            ) {
                                tracing::warn!(error=%error,"ublk completion failed");
                            }
                        }
                    });
                    Ok(())
                })();
                if let Err(problem) = result {
                    if let Ok(mut state) = queue_error.lock() {
                        *state = Some(problem);
                    }
                    if let Ok(ctrl) = UblkCtrl::new_simple(id) {
                        let _ = ctrl.kill_dev();
                    }
                }
            };
            let started = control.run_target(
                move |dev| {
                    dev.set_default_params(size);
                    Ok(())
                },
                queue,
                move |ctrl| {
                    if sender
                        .send((
                            ctrl.dev_info().dev_id as i32,
                            PathBuf::from(ctrl.get_bdev_path()),
                        ))
                        .is_err()
                    {
                        let _ = ctrl.kill_dev();
                    }
                },
            );
            started.map_err(|e| RuntimeError::Protocol(format!("ublk target: {e}")))?;
            let problem = error.lock().map_err(|_| RuntimeError::Worker)?.take();
            if let Some(problem) = problem {
                return Err(problem);
            }
            Ok(())
        });
        let (id, path) = tokio::time::timeout(deadline, receiver)
            .await
            .map_err(|_| RuntimeError::Deadline)?
            .map_err(|_| RuntimeError::Worker)?;
        Ok(Self { path, id, worker })
    }
    pub fn is_finished(&self) -> bool {
        self.worker.is_finished()
    }
    pub async fn stop(self) -> Result<()> {
        let id = self.id;
        tokio::task::spawn_blocking(move || {
            UblkCtrl::new_simple(id)
                .and_then(|ctrl| ctrl.kill_dev())
                .map_err(|e| RuntimeError::Protocol(format!("ublk stop: {e}")))
        })
        .await
        .map_err(|_| RuntimeError::Worker)??;
        self.worker.await.map_err(|_| RuntimeError::Worker)??;
        Ok(())
    }
}
