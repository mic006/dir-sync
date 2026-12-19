//! Manage one `Tree` on a remote machine
//!
//! Spawn a dir-sync process via SSH on the remote machine
//! and control this instance

use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

use crate::config::ConfigRef;
use crate::generic::prost_stream::{ProstRead, ProstWrite};
use crate::generic::task_tracker::{TaskExit, TaskTracker};
use crate::proto::remote::{Request, Response};
use crate::proto::{
    self, ActionReq, ActionRsp, MetadataSnap, MyDirEntry, PROTO_NULL_VALUE,
    REMOTE_PROTOCOL_VERSION, RemoteReq, RemoteRsp, Timestamp,
};
use crate::tree::{
    ActionReqSender, ActionRspReceiver, Tree, TreeMetadataState, TreePath, TreeWalkOutput,
};

enum RemoteRequest {
    SaveSnap(bool),
    Terminate,
}

#[derive(PartialEq, Debug)]
enum RemoteEvent {
    SnapSaved,
}

/// Event waited on by `TreeRemote::save_snap` so stale action responses can be drained.
enum SaveSnapWaitEvent {
    /// Whether an incoming `ActionRsp` was received (`false` means disconnected).
    ActionRsp(bool),
    Response(Result<RemoteEvent, flume::RecvError>),
}

pub struct TreeRemote {
    /// Fully qualified name = "hostname:path"
    fqn: String,
    /// Instance of `dir-sync` running on remote over SSH
    child: Child,
    /// Action requester
    sender_act_req: ActionReqSender,
    /// Action responder
    receiver_act_rsp: ActionRspReceiver,
    /// Current state
    metadata_state: TreeMetadataState,
    /// Sender for generic request
    sender_request: flume::Sender<RemoteRequest>,
    /// Receiver for generic response
    receiver_response: flume::Receiver<RemoteEvent>,
}

impl TreeRemote {
    /// Spawn the walking of a remote directory
    ///
    /// # Errors
    /// - failure to spawn dir-sync process over SSH
    /// - communication errors
    #[allow(clippy::cast_possible_truncation)]
    pub async fn spawn(
        log: bool,
        config: ConfigRef,
        task_tracker: &TaskTracker,
        tp: &TreePath,          // path to walk
        ts: Timestamp,          // reference timestamp
        sync_fqns: Vec<String>, // other paths to perform synchronization with
    ) -> anyhow::Result<Self> {
        let fqn = tp.fqn.clone();
        // 1. spawn instance
        log::info!("tree_remote[{fqn}]: spawning child process over ssh");
        // use same path as the one used on local machine
        let dir_sync_path = std::env::current_exe()?;
        let dir_sync_path = dir_sync_path.to_str().unwrap();
        let mut cmd = Command::new("ssh");
        cmd.arg("-e")
            .arg("none")
            .arg(&tp.hostname)
            .arg(dir_sync_path)
            .arg("--remote")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if log {
            cmd.args(["--log", "stderr", "--debug"]);
        }
        let mut child = cmd.spawn()?;

        let mut remote_in = ProstWrite::new(child.stdin.take().unwrap());
        let mut remote_out = ProstRead::new(child.stdout.take().unwrap());
        let remote_err = child.stderr.take().unwrap();

        task_tracker.spawn({
            let fqn = fqn.clone();
            async move { Self::stderr_task(fqn, remote_err).await }
        })?;

        // 2. check protocol version
        let remote_version = remote_out.recv::<Response>().await.map_err(|err| {
            anyhow::anyhow!(
                "tree_remote[{fqn}]: failure when spawning dir-sync process via SSH on {}: {err}",
                tp.hostname
            )
        })?;
        let Some(RemoteRsp::Version(version)) = remote_version.rsp else {
            anyhow::bail!("internal error: expecting RemoteRsp::Version");
        };
        anyhow::ensure!(
            version == REMOTE_PROTOCOL_VERSION,
            "remote protocol version mismatch, need to have compatible versions ont the machines"
        );

        // 3. spawn output watchers
        // expecting a single result
        let (sender_snap, receiver_snap) = flume::bounded(1);
        // Bounded to limit in-flight requests; callers keep draining act_rsp to avoid deadlocks.
        let (sender_act_req, receiver_act_req) = flume::bounded(config.perf_fs_queue_size);
        // Bounded to limit in-flight responses
        let (sender_act_rsp, receiver_act_rsp) = flume::bounded(config.perf_fs_queue_size);
        let (sender_request, receiver_request) = flume::bounded(2);
        let (sender_response, receiver_response) = flume::bounded(2);

        task_tracker.spawn({
            let fqn = fqn.clone();
            async move {
                Self::stdout_task(
                    fqn,
                    remote_out,
                    sender_snap,
                    sender_act_rsp,
                    sender_response,
                )
                .await
            }
        })?;

        // 4. send configuration
        log::debug!("tree_remote[{fqn}]: send configuration");
        remote_in
            .send(&Request {
                req: Some(RemoteReq::Config(proto::remote::Config {
                    path: tp.path.clone(),
                    ts: Some(ts),
                    sync_fqns,
                    perf_data_buffer_size: config.perf_data_buffer_size as u64,
                    perf_fs_queue_size: config.perf_fs_queue_size as u32,
                    filter_ignore_name: config.filter_ignore_name.clone(),
                    filter_ignore_path: config.filter_ignore_path.clone(),
                    filter_white_list: config.filter_white_list.clone(),
                })),
            })
            .await?;

        // 5. spawn action sender
        task_tracker.spawn(async move {
            Self::stdin_task(remote_in, receiver_act_req, receiver_request).await
        })?;

        Ok(Self {
            fqn,
            child,
            sender_act_req,
            receiver_act_rsp,
            metadata_state: TreeMetadataState::Processing(receiver_snap),
            sender_request,
            receiver_response,
        })
    }

    async fn stdin_task<S: AsyncWriteExt + Unpin>(
        mut remote_in: ProstWrite<S>,
        receiver_act_req: flume::Receiver<Arc<ActionReq>>,
        receiver_request: flume::Receiver<RemoteRequest>,
    ) -> anyhow::Result<TaskExit> {
        loop {
            tokio::select! {
                act_req = receiver_act_req.recv_async() => {
                    if let Ok(act_req) = act_req {
                        remote_in
                            .send(&Request {
                                req: Some(RemoteReq::ActionReq(proto::action::ActionReq {
                                    req: Some((*act_req).clone()),
                                })),
                            })
                            .await?;
                    } else {
                        break;
                    }
                }
                gen_req = receiver_request.recv_async() => {
                    if let Ok(gen_req) = gen_req {
                        match gen_req {
                            RemoteRequest::SaveSnap(sync) => {
                                remote_in
                                    .send(&Request {
                                        req: Some(RemoteReq::SaveSnap(sync)),
                                    })
                                    .await?;
                            }
                            RemoteRequest::Terminate => {
                                remote_in
                                    .send(&Request {
                                        req: Some(RemoteReq::Terminate(PROTO_NULL_VALUE)),
                                    })
                                    .await?;
                            }
                        }
                    } else {
                        break;
                    }
                }
            }
        }
        Ok(TaskExit::SecondaryTaskKeepRunning)
    }

    async fn stdout_task<S: AsyncReadExt + Unpin>(
        fqn: String,
        mut remote_out: ProstRead<S>,
        sender_snap: flume::Sender<TreeWalkOutput>,
        sender_act_rsp: flume::Sender<ActionRsp>,
        sender_response: flume::Sender<RemoteEvent>,
    ) -> anyhow::Result<TaskExit> {
        while let Ok(rsp) = remote_out.recv::<Response>().await {
            match rsp.rsp {
                Some(RemoteRsp::Version(_)) => {
                    anyhow::bail!("internal error: unexpected RemoteRsp Version");
                }
                Some(RemoteRsp::WalkOutput(output)) => {
                    log::debug!("tree_remote[{fqn}]: walkoutput received");
                    sender_snap
                        .send_async(TreeWalkOutput {
                            snap: Arc::new(Mutex::new(output.snap.unwrap())),
                            prev_sync_snap: output.prev_sync_snap,
                        })
                        .await?;
                }
                Some(RemoteRsp::ActionRsp(action_rsp)) => {
                    sender_act_rsp.send_async(action_rsp.rsp.unwrap()).await?;
                }
                Some(RemoteRsp::SnapSaved(_)) => {
                    log::debug!("tree_remote[{fqn}]: snap saved");
                    sender_response.send_async(RemoteEvent::SnapSaved).await?;
                }
                None => {
                    anyhow::bail!("internal error: missing RemoteRsp");
                }
            }
        }
        Ok(TaskExit::SecondaryTaskKeepRunning)
    }

    async fn stderr_task<S: AsyncReadExt + Unpin>(
        fqn: String,
        remote_err: S,
    ) -> anyhow::Result<TaskExit> {
        let mut remote_err_lines = tokio::io::BufReader::new(remote_err).lines();
        while let Some(line) = remote_err_lines.next_line().await? {
            log::info!("tree_remote[{fqn}]: stderr; {line}");
        }
        Ok(TaskExit::SecondaryTaskKeepRunning)
    }
}

#[async_trait::async_trait]
impl Tree for TreeRemote {
    async fn wait_for_tree(&mut self) -> anyhow::Result<()> {
        if let TreeMetadataState::Processing(receiver_snap) = &self.metadata_state {
            let snap = receiver_snap.recv_async().await?;
            self.metadata_state = TreeMetadataState::Received(snap);
        }
        Ok(())
    }

    fn get_root_entry(&self) -> anyhow::Result<MutexGuard<'_, MyDirEntry>> {
        let TreeMetadataState::Received(output) = &self.metadata_state else {
            anyhow::bail!("inconsistent state, call wait_for_tree() first");
        };
        Ok(output.snap.lock().unwrap())
    }

    fn get_fs_action_requester(&self) -> &ActionReqSender {
        &self.sender_act_req
    }

    fn get_fs_action_responder(&self) -> &ActionRspReceiver {
        &self.receiver_act_rsp
    }

    fn save_snap(&mut self, sync: bool) {
        if let TreeMetadataState::Received(_output) =
            std::mem::replace(&mut self.metadata_state, TreeMetadataState::Terminated)
        {
            if self
                .sender_request
                .send(RemoteRequest::SaveSnap(sync))
                .is_err()
            {
                log::error!("tree_remote[{}]: failed to save snap", self.fqn);
                return;
            }

            // wait for response while draining any stale ActionRsp so stdout_task cannot block
            // on a full act_rsp channel before delivering RemoteEvent::SnapSaved
            let mut drain_act_rsp = true;
            loop {
                let selector = flume::Selector::new()
                    .recv(&self.receiver_response, SaveSnapWaitEvent::Response);
                let selector = if drain_act_rsp {
                    selector.recv(&self.receiver_act_rsp, |res| {
                        SaveSnapWaitEvent::ActionRsp(res.is_ok())
                    })
                } else {
                    selector
                };
                match selector.wait() {
                    SaveSnapWaitEvent::ActionRsp(true) => {
                        // discard stale action response
                    }
                    SaveSnapWaitEvent::ActionRsp(false) => {
                        // channel disconnected; stop polling it and wait for response/disconnect
                        drain_act_rsp = false;
                    }
                    SaveSnapWaitEvent::Response(Ok(RemoteEvent::SnapSaved)) => {
                        // all good
                        break;
                    }
                    SaveSnapWaitEvent::Response(Err(err)) => {
                        log::error!(
                            "tree_remote[{}]: error while expecting SnapSaved response: {err:?}",
                            self.fqn
                        );
                        break;
                    }
                }
            }
        }
    }

    async fn terminate(&mut self) {
        log::info!(
            "tree_remote[{}]: send termination request to child",
            self.fqn
        );
        let _ignored = self
            .sender_request
            .send_async(RemoteRequest::Terminate)
            .await;
        match self.child.wait().await {
            Ok(status) => {
                log::info!(
                    "tree_remote[{}]: child terminated with status {status:?}",
                    self.fqn
                );
            }
            Err(err) => {
                log::info!(
                    "tree_remote[{}]: error while terminating child process; {err}",
                    self.fqn
                );
            }
        }
    }

    fn take_prev_sync_snap(&mut self) -> Option<MetadataSnap> {
        if let TreeMetadataState::Received(output) = &mut self.metadata_state {
            output.prev_sync_snap.take()
        } else {
            None
        }
    }
}
