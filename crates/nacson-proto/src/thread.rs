use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::ids::{DispatchId, Etag, GlobalThreadRef, ProjectId, SeqCursor};
use crate::wire::ProtoError;

pub const MAX_SUMMARY_WIRE_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DriverKind {
    ClaudeStreamJson { binary: String },
    Acp { binary: String, args: Vec<String> },
    CodexAppServer { binary: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThreadKind {
    WorktreeAgent {
        project_id: ProjectId,
        branch: String,
        worktree_path: PathBuf,
        driver: DriverKind,
    },
    BotSession {
        profile: String,
        driver: DriverKind,
        tokens_used: u64,
        handoff_at_tokens: u64,
    },
    BotGroupRoom {
        participants: Vec<String>,
        lead_bot: String,
        max_bot_turns: u8,
    },
}

impl ThreadKind {
    pub fn tag(&self) -> ThreadKindTag {
        match self {
            Self::WorktreeAgent { .. } => ThreadKindTag::WorktreeAgent,
            Self::BotSession { .. } => ThreadKindTag::BotSession,
            Self::BotGroupRoom { .. } => ThreadKindTag::BotGroupRoom,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ThreadKindTag {
    WorktreeAgent,
    BotSession,
    BotGroupRoom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ShelfBucket {
    Pinned,
    ActiveNeedsAttention,
    Working,
    Snoozed,
    Settled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TriggerSource {
    Operator,
    EditorSessionBridge,
    GatewayChannel,
    GroupRoom,
    Handoff,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Provenance {
    pub parent_thread: GlobalThreadRef,
    pub trigger_source: TriggerSource,
    pub root_dispatch_id: DispatchId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerMail {
    WorkerDone {
        child: GlobalThreadRef,
        diff_added: u32,
        diff_removed: u32,
        summary: String,
    },
    WorkerFailed {
        child: GlobalThreadRef,
        reason: String,
    },
    DecisionGateRequested {
        child: GlobalThreadRef,
        gate_id: String,
        question: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSummary {
    pub thread_ref: GlobalThreadRef,
    pub title: String,
    pub kind: ThreadKindTag,
    pub project_id: Option<ProjectId>,
    pub bucket: ShelfBucket,
    pub unread: bool,
    pub needs_gate: bool,
    pub parent_thread: Option<GlobalThreadRef>,
    pub diff_stats: Option<(u32, u32)>,
    pub history_etag: Etag,
    pub last_seq: SeqCursor,
}

impl ThreadSummary {
    #[allow(clippy::too_many_arguments)]
    pub fn new_bounded(
        thread_ref: GlobalThreadRef,
        title: String,
        kind: ThreadKindTag,
        project_id: Option<ProjectId>,
        bucket: ShelfBucket,
        unread: bool,
        needs_gate: bool,
        parent_thread: Option<GlobalThreadRef>,
        diff_stats: Option<(u32, u32)>,
        history_etag: Etag,
        last_seq: SeqCursor,
    ) -> Self {
        let mut summary = Self {
            thread_ref,
            title: String::new(),
            kind,
            project_id,
            bucket,
            unread,
            needs_gate,
            parent_thread,
            diff_stats,
            history_etag,
            last_seq,
        };

        let base_len = postcard::to_allocvec(&summary).map(|b| b.len()).unwrap_or(usize::MAX);
        if base_len >= MAX_SUMMARY_WIRE_BYTES {
            return summary;
        }

        // Base serialization already holds a 1-byte varint for the empty title;
        // trimming from that upper bound handles multi-byte varint growth cleanly.
        let byte_budget = MAX_SUMMARY_WIRE_BYTES - base_len;
        let mut truncated = truncate_utf8_boundary(&title, byte_budget).to_owned();
        loop {
            summary.title = truncated;
            match postcard::to_allocvec(&summary) {
                Ok(bytes) if bytes.len() <= MAX_SUMMARY_WIRE_BYTES => break,
                _ if summary.title.is_empty() => break,
                _ => {
                    truncated = summary.title;
                    truncated.pop();
                }
            }
        }
        summary
    }

    pub fn to_bounded_postcard(&self) -> Result<Vec<u8>, ProtoError> {
        let bytes = postcard::to_allocvec(self).map_err(|e| ProtoError::Postcard(e.to_string()))?;
        if bytes.len() > MAX_SUMMARY_WIRE_BYTES {
            return Err(ProtoError::SummaryExceedsWireLimit {
                actual: bytes.len(),
                max: MAX_SUMMARY_WIRE_BYTES,
            });
        }
        Ok(bytes)
    }
}

fn truncate_utf8_boundary(value: &str, max_bytes: usize) -> &str {
    let mut end = max_bytes.min(value.len());
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}
