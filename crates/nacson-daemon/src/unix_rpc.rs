use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::ErrorKind;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nacson_core::{CoreCommand, PayloadSelection};
use nacson_proto::{
    Etag, GlobalThreadRef, RpcCommand, RpcError, RpcResponse, SeqCursor, ThreadKind,
    TimelineEvent, TimelinePage, WorkerMail,
};
use nacson_vcs_pty::{VcsError, WorktreeManager};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::watch;

use crate::{DaemonError, DaemonState, HistoryLookup};

pub const MAX_UNIX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

pub(crate) fn accept_error_backoff(err: &std::io::Error) -> Option<Duration> {
    match err.kind() {
        ErrorKind::Interrupted | ErrorKind::ConnectionAborted | ErrorKind::WouldBlock => None,
        _ => Some(ACCEPT_ERROR_BACKOFF),
    }
}

pub(crate) struct BoundUnixSocket {
    listener: Option<UnixListener>,
    path: PathBuf,
    inode: Option<(u64, u64)>,
    lock_file: Option<File>,
}

pub(crate) struct DisarmedUnixSocket {
    pub(crate) listener: UnixListener,
    pub(crate) path: PathBuf,
    pub(crate) inode: Option<(u64, u64)>,
    pub(crate) lock_file: File,
}

impl BoundUnixSocket {
    pub(crate) fn into_disarmed_parts(mut self) -> DisarmedUnixSocket {
        DisarmedUnixSocket {
            listener: self
                .listener
                .take()
                .expect("BoundUnixSocket listener must be present"),
            path: std::mem::take(&mut self.path),
            inode: self.inode.take(),
            lock_file: self
                .lock_file
                .take()
                .expect("BoundUnixSocket lock_file must be present"),
        }
    }
}

impl Drop for BoundUnixSocket {
    fn drop(&mut self) {
        if self.inode.is_some() {
            let _ = self.listener.take();
            cleanup_owned_socket(&self.path, self.inode.take());
            let _ = self.lock_file.take();
        }
    }
}

pub(crate) fn ensure_private_dir(path: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DaemonError::UnsafeSocketPath(format!(
                    "directory must not be a symlink: {}",
                    path.display()
                )));
            }
            if !meta.is_dir() {
                return Err(DaemonError::UnsafeSocketPath(format!(
                    "path is not a directory: {}",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            DirBuilder::new().recursive(true).mode(0o700).create(path)?;
        }
        Err(err) => return Err(err.into()),
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

pub(crate) fn bind_unix_socket(socket_path: &Path) -> Result<BoundUnixSocket, DaemonError> {
    let parent = socket_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            DaemonError::InvalidConfig(format!(
                "socket path must have a parent directory: {}",
                socket_path.display()
            ))
        })?;
    let file_name = socket_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            DaemonError::InvalidConfig(format!(
                "socket path must end with a valid UTF-8 filename: {}",
                socket_path.display()
            ))
        })?;

    ensure_private_dir(parent)?;
    let lock_path = parent.join(format!(".{file_name}.lock"));
    let lock_file = acquire_socket_lock(&lock_path, socket_path)?;

    match fs::symlink_metadata(socket_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DaemonError::UnsafeSocketPath(format!(
                    "socket path must not be a symlink: {}",
                    socket_path.display()
                )));
            }
            if !meta.file_type().is_socket() {
                return Err(DaemonError::UnsafeSocketPath(format!(
                    "existing path is not a Unix socket: {}",
                    socket_path.display()
                )));
            }
            if std::os::unix::net::UnixStream::connect(socket_path).is_ok() {
                return Err(DaemonError::SocketInUse(socket_path.to_path_buf()));
            }
            fs::remove_file(socket_path)?;
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    let listener = UnixListener::bind(socket_path)?;
    if let Err(err) = fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600)) {
        let _ = fs::remove_file(socket_path);
        return Err(err.into());
    }
    let meta = match fs::symlink_metadata(socket_path) {
        Ok(meta) => meta,
        Err(err) => {
            let _ = fs::remove_file(socket_path);
            return Err(err.into());
        }
    };

    Ok(BoundUnixSocket {
        listener: Some(listener),
        path: socket_path.to_path_buf(),
        inode: Some((meta.dev(), meta.ino())),
        lock_file: Some(lock_file),
    })
}

pub(crate) fn cleanup_owned_socket(path: &Path, inode: Option<(u64, u64)>) {
    let Some((expected_dev, expected_ino)) = inode else {
        return;
    };
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_socket()
        && meta.dev() == expected_dev
        && meta.ino() == expected_ino
    {
        let _ = fs::remove_file(path);
    }
}

fn acquire_socket_lock(lock_path: &Path, socket_path: &Path) -> Result<File, DaemonError> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(lock_path)?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == ErrorKind::WouldBlock {
            return Err(DaemonError::SocketInUse(socket_path.to_path_buf()));
        }
        return Err(err.into());
    }
    Ok(file)
}

pub(crate) async fn serve_unix_rpc(
    listener: UnixListener,
    state: Arc<DaemonState>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut clients = tokio::task::JoinSet::new();
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let client_state = Arc::clone(&state);
                    let client_shutdown = shutdown_rx.clone();
                    clients.spawn(async move {
                        handle_client(stream, client_state, client_shutdown).await;
                    });
                }
                Err(err) => {
                    if let Some(delay) = accept_error_backoff(&err) {
                        tokio::select! {
                            changed = shutdown_rx.changed() => {
                                if changed.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                    continue;
                }
            },
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    }
    while clients.join_next().await.is_some() {}
}

async fn handle_client(
    mut stream: UnixStream,
    state: Arc<DaemonState>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        let frame = tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return;
                }
                continue;
            }
            frame = read_frame_bytes(&mut stream) => frame,
        };

        let bytes = match frame {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return,
            Err(FrameReadError::InvalidLength(len)) => {
                let err = RpcResponse::Error(RpcError::InvalidRequest(format!(
                    "frame size {len} outside 1..={MAX_UNIX_FRAME_BYTES}"
                )));
                let _ = write_frame(&mut stream, &err).await;
                return;
            }
            Err(FrameReadError::Io(_)) => return,
        };

        let cmd: RpcCommand = match postcard::from_bytes(&bytes) {
            Ok(cmd) => cmd,
            Err(err) => {
                let resp = RpcResponse::Error(RpcError::InvalidRequest(format!(
                    "invalid postcard command: {err}"
                )));
                let _ = write_frame(&mut stream, &resp).await;
                return;
            }
        };

        if let RpcCommand::SubscribeDeltas { since } = cmd {
            stream_deltas(&mut stream, &state, since, &mut shutdown_rx).await;
            return;
        }

        let resp = dispatch_rpc(&state, cmd).await;
        if write_frame(&mut stream, &resp).await.is_err() {
            return;
        }
    }
}

async fn stream_deltas(
    stream: &mut UnixStream,
    state: &DaemonState,
    since: SeqCursor,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let (replay, truncated, mut rx) = match state.store.subscribe_deltas_checked(since) {
        Ok(sub) => sub,
        Err(err) => {
            let _ = write_frame(stream, &RpcResponse::Error(RpcError::Internal(err.to_string())))
                .await;
            return;
        }
    };
    if truncated {
        let latest_seq = replay.last().map(|e| e.seq).unwrap_or(since);
        let _ = write_frame(
            stream,
            &RpcResponse::Error(RpcError::DeltaReplayTruncated { latest_seq }),
        )
        .await;
        return;
    }
    let mut last_sent_seq = replay.last().map_or(since.0, |e| e.seq.0);
    if write_frame(stream, &RpcResponse::Deltas { events: replay })
        .await
        .is_err()
    {
        return;
    }

    loop {
        if *shutdown_rx.borrow() {
            return;
        }
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return;
                }
            }
            recv = rx.recv() => match recv {
                Ok(event) => {
                    if event.seq.0 <= last_sent_seq {
                        continue;
                    }
                    let next_seq = event.seq.0;
                    if write_frame(stream, &event).await.is_err() {
                        return;
                    }
                    last_sent_seq = next_seq;
                }
                Err(RecvError::Lagged(_)) | Err(RecvError::Closed) => return,
            }
        }
    }
}

async fn dispatch_rpc(state: &DaemonState, cmd: RpcCommand) -> RpcResponse {
    match cmd {
        RpcCommand::GetCatalog => {
            let snap = state.merged_catalog_snapshot();
            RpcResponse::Catalog {
                summaries: snap.summaries.clone(),
                etag: snap.payload.etag.clone(),
            }
        }
        RpcCommand::GetCatalogConditional { if_none_match } => {
            let snap = state.merged_catalog_snapshot();
            match snap
                .payload
                .select(if_none_match.as_ref().map(Etag::as_str), None, true)
            {
                PayloadSelection::NotModified { etag } => RpcResponse::NotModified { etag },
                PayloadSelection::Hit { .. } => RpcResponse::Catalog {
                    summaries: snap.summaries.clone(),
                    etag: snap.payload.etag.clone(),
                },
            }
        }
        RpcCommand::GetHistoryPage {
            thread_ref,
            before_seq,
        } => dispatch_history_page(state, thread_ref, before_seq, None).await,
        RpcCommand::GetHistoryPageConditional {
            thread_ref,
            before_seq,
            if_none_match,
        } => dispatch_history_page(state, thread_ref, before_seq, if_none_match).await,
        RpcCommand::SwitchThreadDriver { thread_ref, driver } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::SwitchThreadDriver {
                    thread_id: thread_ref.thread_id.clone(),
                    driver: driver.clone(),
                },
                RpcCommand::SwitchThreadDriver {
                    thread_ref: thread_ref.clone(),
                    driver,
                },
            )
            .await
        }
        RpcCommand::SubscribeDeltas { .. } => {
            RpcResponse::Error(RpcError::InvalidRequest("handled on stream path".into()))
        }
        RpcCommand::CreateThread {
            thread_id,
            title,
            kind,
            provenance,
            pinned,
        } => {
            let worktree_path = match &kind {
                ThreadKind::WorktreeAgent { worktree_path, .. } => Some(worktree_path.clone()),
                ThreadKind::BotSession { .. } | ThreadKind::BotGroupRoom { .. } => None,
            };
            match state.apply_local_and_rebuild(
                CoreCommand::CreateThread {
                    thread_id: thread_id.clone(),
                    title,
                    kind,
                    provenance,
                    pinned,
                },
                worktree_path.map(|path| (thread_id, path)),
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::AppendPrompt {
            thread_ref,
            text,
            trigger_source,
        } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::AppendPrompt {
                    thread_id: thread_ref.thread_id.clone(),
                    text: text.clone(),
                    trigger_source,
                },
                RpcCommand::AppendPrompt {
                    thread_ref: thread_ref.clone(),
                    text,
                    trigger_source,
                },
            )
            .await
        }
        RpcCommand::ResolveGate {
            thread_ref,
            gate_id,
            approved,
            answer,
        } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::ResolveGate {
                    thread_id: thread_ref.thread_id.clone(),
                    gate_id: gate_id.clone(),
                    approved,
                    answer: answer.clone(),
                },
                RpcCommand::ResolveGate {
                    thread_ref: thread_ref.clone(),
                    gate_id,
                    approved,
                    answer,
                },
            )
            .await
        }
        RpcCommand::DeliverWorkerMail { mail } => {
            let env_id = mail_child_env(&mail).clone();
            if env_id == state.env_id {
                match state.apply_local_and_rebuild(CoreCommand::DeliverWorkerMail { mail }, None) {
                    Ok(seq) => RpcResponse::Ack { seq },
                    Err(err) => RpcResponse::Error(err),
                }
            } else {
                match state
                    .catalog
                    .dispatch_command(&env_id, RpcCommand::DeliverWorkerMail { mail })
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                }
            }
        }
        RpcCommand::SetPinned { thread_ref, pinned } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::SetPinned {
                    thread_id: thread_ref.thread_id.clone(),
                    pinned,
                },
                RpcCommand::SetPinned {
                    thread_ref: thread_ref.clone(),
                    pinned,
                },
            )
            .await
        }
        RpcCommand::SnoozeThread {
            thread_ref,
            snoozed,
        } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::SnoozeThread {
                    thread_id: thread_ref.thread_id.clone(),
                    snoozed,
                },
                RpcCommand::SnoozeThread {
                    thread_ref: thread_ref.clone(),
                    snoozed,
                },
            )
            .await
        }
        RpcCommand::SettleThread { thread_ref } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::SettleThread {
                    thread_id: thread_ref.thread_id.clone(),
                },
                RpcCommand::SettleThread {
                    thread_ref: thread_ref.clone(),
                },
            )
            .await
        }
        RpcCommand::GetDiffSnapshot { thread_ref } => {
            if thread_ref.environment_id != state.env_id {
                let env_id = thread_ref.environment_id.clone();
                return match state
                    .catalog
                    .dispatch_command(&env_id, RpcCommand::GetDiffSnapshot { thread_ref })
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                };
            }
            let Some(wt_path) = state.worktree_path(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(format!(
                    "worktree thread not found: {}",
                    thread_ref.thread_id
                )));
            };
            match tokio::task::spawn_blocking(move || WorktreeManager::diff_snapshot(&wt_path)).await
            {
                Ok(Ok(files)) => RpcResponse::DiffSnapshot { files },
                Ok(Err(err)) => RpcResponse::Error(RpcError::Internal(err.to_string())),
                Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
            }
        }
        RpcCommand::ExpandFilePatch {
            thread_ref,
            rel_path,
        } => {
            if thread_ref.environment_id != state.env_id {
                let env_id = thread_ref.environment_id.clone();
                return match state
                    .catalog
                    .dispatch_command(
                        &env_id,
                        RpcCommand::ExpandFilePatch {
                            thread_ref,
                            rel_path,
                        },
                    )
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                };
            }
            let Some(wt_path) = state.worktree_path(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(format!(
                    "worktree thread not found: {}",
                    thread_ref.thread_id
                )));
            };
            let rel_clone = rel_path.clone();
            match tokio::task::spawn_blocking(move || {
                WorktreeManager::expand_file_patch(&wt_path, &rel_clone)
            })
            .await
            {
                Ok(Ok(patch)) => RpcResponse::FilePatch { rel_path, patch },
                Ok(Err(err)) => map_vcs_err(err),
                Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
            }
        }
        RpcCommand::StopThreadRun { thread_ref } => {
            dispatch_local_or_remote(
                state,
                &thread_ref,
                CoreCommand::SetActiveRun {
                    thread_id: thread_ref.thread_id.clone(),
                    run_id: None,
                },
                RpcCommand::StopThreadRun {
                    thread_ref: thread_ref.clone(),
                },
            )
            .await
        }
        RpcCommand::CommitWorktree {
            thread_ref,
            message,
        } => {
            if thread_ref.environment_id != state.env_id {
                let env_id = thread_ref.environment_id.clone();
                return match state
                    .catalog
                    .dispatch_command(
                        &env_id,
                        RpcCommand::CommitWorktree {
                            thread_ref,
                            message,
                        },
                    )
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                };
            }
            let Some(wt_path) = state.worktree_path(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(format!(
                    "worktree thread not found: {}",
                    thread_ref.thread_id
                )));
            };
            match tokio::task::spawn_blocking(move || {
                WorktreeManager::commit_all(&wt_path, &message)
            })
            .await
            {
                Ok(Ok(commit_oid)) => RpcResponse::CommitCreated { commit_oid },
                Ok(Err(err)) => map_vcs_err(err),
                Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
            }
        }
        RpcCommand::PushWorktree { thread_ref, remote } => {
            if thread_ref.environment_id != state.env_id {
                let env_id = thread_ref.environment_id.clone();
                return match state
                    .catalog
                    .dispatch_command(&env_id, RpcCommand::PushWorktree { thread_ref, remote })
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                };
            }
            let Some(wt_path) = state.worktree_path(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(format!(
                    "worktree thread not found: {}",
                    thread_ref.thread_id
                )));
            };
            let branch = match state.store.worktree_branch(&thread_ref.thread_id) {
                Ok(branch) => branch,
                Err(err) => return map_core_err(err),
            };
            let remote_clone = remote.clone();
            let branch_clone = branch.clone();
            match tokio::task::spawn_blocking(move || {
                WorktreeManager::push_branch(&wt_path, &remote_clone, &branch_clone)
            })
            .await
            {
                Ok(Ok(())) => RpcResponse::BranchPushed { remote, branch },
                Ok(Err(err)) => map_vcs_err(err),
                Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
            }
        }
        RpcCommand::OpenWorktreePr {
            thread_ref,
            title,
            body,
            base,
        } => {
            if thread_ref.environment_id != state.env_id {
                let env_id = thread_ref.environment_id.clone();
                return match state
                    .catalog
                    .dispatch_command(
                        &env_id,
                        RpcCommand::OpenWorktreePr {
                            thread_ref,
                            title,
                            body,
                            base,
                        },
                    )
                    .await
                {
                    Ok(resp) => resp,
                    Err(err) => RpcResponse::Error(err),
                };
            }
            let Some(wt_path) = state.worktree_path(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(format!(
                    "worktree thread not found: {}",
                    thread_ref.thread_id
                )));
            };
            let pr_url = match tokio::task::spawn_blocking(move || {
                WorktreeManager::create_pull_request(&wt_path, &title, &body, base.as_deref())
            })
            .await
            {
                Ok(Ok(pr_url)) => pr_url,
                Ok(Err(err)) => return map_vcs_err(err),
                Err(err) => return RpcResponse::Error(RpcError::Internal(err.to_string())),
            };
            if let Err(err) = state.apply_local_and_rebuild(
                CoreCommand::LinkPullRequest {
                    thread_id: thread_ref.thread_id,
                    pr_url: pr_url.clone(),
                },
                None,
            ) {
                return RpcResponse::Error(err);
            }
            RpcResponse::PullRequestOpened { pr_url }
        }
    }
}

async fn dispatch_history_page(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    before_seq: Option<SeqCursor>,
    if_none_match: Option<Etag>,
) -> RpcResponse {
    if thread_ref.environment_id == state.env_id {
        match state.history_payload(
            &thread_ref.thread_id,
            Some(&thread_ref.environment_id),
            before_seq,
        ) {
            Ok(HistoryLookup::Found(payload)) => {
                match payload.select(if_none_match.as_ref().map(Etag::as_str), None, true) {
                    PayloadSelection::NotModified { etag } => RpcResponse::NotModified { etag },
                    PayloadSelection::Hit { .. } => {
                        match postcard::from_bytes::<TimelinePage>(&payload.postcard_bytes) {
                            Ok(page) => RpcResponse::HistoryPage(page),
                            Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
                        }
                    }
                }
            }
            Ok(HistoryLookup::NotFound) => {
                RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0))
            }
            Ok(HistoryLookup::Ambiguous(envs)) => RpcResponse::Error(RpcError::InvalidRequest(
                format!(
                    "ambiguous thread id: {}; environments: {envs:?}",
                    thread_ref.thread_id
                ),
            )),
            Err(err) => map_core_err(err),
        }
    } else {
        let env_id = thread_ref.environment_id.clone();
        let cmd = match if_none_match {
            Some(etag) => RpcCommand::GetHistoryPageConditional {
                thread_ref,
                before_seq,
                if_none_match: Some(etag),
            },
            None => RpcCommand::GetHistoryPage {
                thread_ref,
                before_seq,
            },
        };
        match state.catalog.dispatch_command(&env_id, cmd).await {
            Ok(RpcResponse::HistoryPage(page)) => {
                let _ = state.cache_remote_history_page(&page, before_seq);
                RpcResponse::HistoryPage(page)
            }
            Ok(other) => other,
            Err(err) => RpcResponse::Error(err),
        }
    }
}

async fn dispatch_local_or_remote(
    state: &DaemonState,
    thread_ref: &GlobalThreadRef,
    local_cmd: CoreCommand,
    remote_cmd: RpcCommand,
) -> RpcResponse {
    if thread_ref.environment_id == state.env_id {
        match state.apply_local_and_rebuild(local_cmd, None) {
            Ok(seq) => RpcResponse::Ack { seq },
            Err(err) => RpcResponse::Error(err),
        }
    } else {
        match state
            .catalog
            .dispatch_command(&thread_ref.environment_id, remote_cmd)
            .await
        {
            Ok(resp) => resp,
            Err(err) => RpcResponse::Error(err),
        }
    }
}

fn mail_child_env(mail: &WorkerMail) -> &nacson_proto::EnvironmentId {
    match mail {
        WorkerMail::WorkerDone { child, .. }
        | WorkerMail::WorkerFailed { child, .. }
        | WorkerMail::DecisionGateRequested { child, .. } => &child.environment_id,
    }
}

fn map_vcs_err(err: VcsError) -> RpcResponse {
    match err {
        VcsError::InvalidBranch(_)
        | VcsError::InvalidPath(_)
        | VcsError::InvalidRemote(_)
        | VcsError::EmptyCommitMessage
        | VcsError::EmptyPullRequestTitle
        | VcsError::BinaryFile(_) => RpcResponse::Error(RpcError::InvalidRequest(err.to_string())),
        VcsError::NotFound(_) => RpcResponse::Error(RpcError::NotFound(err.to_string())),
        other => RpcResponse::Error(RpcError::Internal(other.to_string())),
    }
}

fn map_core_err(err: nacson_core::CoreError) -> RpcResponse {
    match err {
        nacson_core::CoreError::ThreadNotFound(id) => RpcResponse::Error(RpcError::NotFound(id.0)),
        nacson_core::CoreError::GateNotFound { thread_id, gate_id } => RpcResponse::Error(
            RpcError::NotFound(format!("gate {gate_id} on thread {thread_id}")),
        ),
        nacson_core::CoreError::ThreadAlreadyExists(id) => {
            RpcResponse::Error(RpcError::InvalidRequest(format!("thread already exists: {id}")))
        }
        nacson_core::CoreError::InvalidState(msg) => {
            RpcResponse::Error(RpcError::InvalidRequest(msg))
        }
        other => RpcResponse::Error(RpcError::Internal(other.to_string())),
    }
}

enum FrameReadError {
    InvalidLength(u32),
    Io(std::io::Error),
}

async fn read_frame_bytes(stream: &mut UnixStream) -> Result<Option<Vec<u8>>, FrameReadError> {
    let mut len_buf = [0u8; 4];
    let mut filled = 0;
    while filled < 4 {
        let n = stream
            .read(&mut len_buf[filled..])
            .await
            .map_err(FrameReadError::Io)?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(FrameReadError::Io(std::io::Error::from(
                ErrorKind::UnexpectedEof,
            )));
        }
        filled += n;
    }
    let len = u32::from_be_bytes(len_buf);
    if len == 0 || (len as usize) > MAX_UNIX_FRAME_BYTES {
        return Err(FrameReadError::InvalidLength(len));
    }
    let mut payload = vec![0u8; len as usize];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(FrameReadError::Io)?;
    Ok(Some(payload))
}

async fn write_frame<T: Serialize>(stream: &mut UnixStream, value: &T) -> Result<(), DaemonError> {
    let bytes = postcard::to_allocvec(value).map_err(|err| DaemonError::Protocol(err.to_string()))?;
    if bytes.is_empty() || bytes.len() > MAX_UNIX_FRAME_BYTES {
        return Err(DaemonError::Protocol(format!(
            "encoded frame size {} outside 1..={MAX_UNIX_FRAME_BYTES}",
            bytes.len()
        )));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| DaemonError::Protocol("frame length overflow".into()))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_typed_frame<T: DeserializeOwned>(
    stream: &mut UnixStream,
) -> Result<Option<T>, DaemonError> {
    let bytes = match read_frame_bytes(stream).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Ok(None),
        Err(FrameReadError::InvalidLength(len)) => {
            return Err(DaemonError::Protocol(format!(
                "frame size {len} outside 1..={MAX_UNIX_FRAME_BYTES}"
            )));
        }
        Err(FrameReadError::Io(err)) => return Err(err.into()),
    };
    let value =
        postcard::from_bytes(&bytes).map_err(|err| DaemonError::Protocol(err.to_string()))?;
    Ok(Some(value))
}

pub struct UnixRpcClient;

impl UnixRpcClient {
    pub async fn send_command(
        socket_path: &Path,
        cmd: &RpcCommand,
    ) -> Result<RpcResponse, DaemonError> {
        let mut stream = UnixStream::connect(socket_path).await?;
        write_frame(&mut stream, cmd).await?;
        read_typed_frame(&mut stream)
            .await?
            .ok_or_else(|| DaemonError::Protocol("unexpected EOF waiting for RPC response".into()))
    }

    pub async fn subscribe_deltas(
        socket_path: &Path,
        since: SeqCursor,
    ) -> Result<(Vec<TimelineEvent>, DeltaStream), DaemonError> {
        let mut stream = UnixStream::connect(socket_path).await?;
        write_frame(&mut stream, &RpcCommand::SubscribeDeltas { since }).await?;
        let resp: RpcResponse = read_typed_frame(&mut stream)
            .await?
            .ok_or_else(|| DaemonError::Protocol("unexpected EOF waiting for replay frame".into()))?;
        match resp {
            RpcResponse::Deltas { events } => Ok((events, DeltaStream { stream })),
            RpcResponse::Error(err) => Err(DaemonError::Rpc(err)),
            other => Err(DaemonError::Protocol(format!(
                "expected Deltas replay frame, got {other:?}"
            ))),
        }
    }
}

pub struct DeltaStream {
    stream: UnixStream,
}

impl DeltaStream {
    pub async fn next_event(&mut self) -> Result<Option<TimelineEvent>, DaemonError> {
        read_typed_frame(&mut self.stream).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accept_error_backoff_retries_transient_errors_immediately_and_backs_off_resource_errors() {
        for kind in [
            ErrorKind::Interrupted,
            ErrorKind::ConnectionAborted,
            ErrorKind::WouldBlock,
        ] {
            let err = std::io::Error::from(kind);
            assert_eq!(accept_error_backoff(&err), None, "expected immediate retry for {kind:?}");
        }

        for err in [
            std::io::Error::from(ErrorKind::OutOfMemory),
            std::io::Error::from_raw_os_error(libc::EMFILE),
            std::io::Error::from_raw_os_error(libc::ENFILE),
            std::io::Error::from_raw_os_error(libc::ENOBUFS),
        ] {
            assert_eq!(
                accept_error_backoff(&err),
                Some(Duration::from_millis(50)),
                "expected 50ms backoff for {err:?}"
            );
        }
    }
}
