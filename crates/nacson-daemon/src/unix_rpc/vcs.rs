use nacson_core::CoreCommand;
use nacson_proto::{GlobalThreadRef, RpcCommand, RpcError, RpcResponse};
use nacson_vcs_pty::{VcsError, WorktreeManager};

use crate::DaemonState;

use super::map_core_err;

pub(super) async fn handle_get_diff_snapshot(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
) -> RpcResponse {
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
    match tokio::task::spawn_blocking(move || WorktreeManager::diff_snapshot(&wt_path)).await {
        Ok(Ok(files)) => RpcResponse::DiffSnapshot { files },
        Ok(Err(err)) => map_vcs_err(err),
        Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
    }
}

pub(super) async fn handle_expand_file_patch(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    rel_path: String,
) -> RpcResponse {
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

pub(super) async fn handle_stage_diff_hunk(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    rel_path: String,
    hunk_patch: String,
    staged: bool,
) -> RpcResponse {
    if thread_ref.environment_id != state.env_id {
        let env_id = thread_ref.environment_id.clone();
        return match state
            .catalog
            .dispatch_command(
                &env_id,
                RpcCommand::StageDiffHunk {
                    thread_ref,
                    rel_path,
                    hunk_patch,
                    staged,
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
        WorktreeManager::stage_hunk_patch(&wt_path, &rel_path, &hunk_patch, staged)
    })
    .await
    {
        Ok(Ok(())) => RpcResponse::Ack {
            seq: state.store.latest_seq(),
        },
        Ok(Err(err)) => map_vcs_err(err),
        Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
    }
}

pub(super) async fn handle_commit_worktree(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    message: String,
) -> RpcResponse {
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
    match tokio::task::spawn_blocking(move || WorktreeManager::commit_all(&wt_path, &message)).await
    {
        Ok(Ok(commit_oid)) => RpcResponse::CommitCreated { commit_oid },
        Ok(Err(err)) => map_vcs_err(err),
        Err(err) => RpcResponse::Error(RpcError::Internal(err.to_string())),
    }
}

pub(super) async fn handle_push_worktree(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    remote: String,
) -> RpcResponse {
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

pub(super) async fn handle_open_worktree_pr(
    state: &DaemonState,
    thread_ref: GlobalThreadRef,
    title: String,
    body: String,
    base: Option<String>,
) -> RpcResponse {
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

pub(super) fn map_vcs_err(err: VcsError) -> RpcResponse {
    match err {
        VcsError::InvalidBranch(_)
        | VcsError::InvalidPath(_)
        | VcsError::InvalidPatch(_)
        | VcsError::InvalidRemote(_)
        | VcsError::EmptyCommitMessage
        | VcsError::EmptyPullRequestTitle
        | VcsError::BinaryFile(_) => RpcResponse::Error(RpcError::InvalidRequest(err.to_string())),
        VcsError::NotFound(_) => RpcResponse::Error(RpcError::NotFound(err.to_string())),
        other => RpcResponse::Error(RpcError::Internal(other.to_string())),
    }
}
