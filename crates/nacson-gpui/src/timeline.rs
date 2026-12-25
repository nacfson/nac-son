use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use gpui::{
    Context, EventEmitter, Font, FontWeight, InteractiveElement, IntoElement, ParentElement,
    Pixels, Render, Rgba, SharedString, StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, ProjectId, Provenance, RpcCommand, RpcError,
    RpcResponse, SeqCursor, ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEvent,
    TimelineEventBody, TimelinePage, TriggerSource, WorkerMail,
};
use serde::{Deserialize, Serialize};

use crate::client::LocalDaemonClient;
use crate::sidebar::kind_badge;
use crate::theme::{MIN_FONT_PX, OpenCodePlexTheme};

pub const THREAD_REFERENCE_VERSION: u32 = 1;
pub const TIMELINE_HEADER_FONT_PX: f32 = 14.0;
pub const TIMELINE_BODY_FONT_PX: f32 = 14.0;
pub const TIMELINE_CALLOUT_FONT_PX: f32 = 14.0;
pub const TIMELINE_META_FONT_PX: f32 = MIN_FONT_PX;
pub const TIMELINE_BADGE_FONT_PX: f32 = MIN_FONT_PX;
pub const COMPOSER_SHORTCUT_HINT: &str =
    "/approve [gate_id] [answer]  /deny [gate_id] [reason]  /stop  /status";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionCandidate {
    pub handle: String,
    pub thread_ref: GlobalThreadRef,
    pub title: String,
    pub kind: ThreadKindTag,
    pub project_id: Option<ProjectId>,
    pub diff_stats: Option<(u32, u32)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_pr_url: Option<String>,
}

impl MentionCandidate {
    pub fn with_active_pr_url(mut self, url: Option<String>) -> Self {
        self.active_pr_url = url;
        self
    }

    pub fn copy_reference(&self) -> String {
        copy_thread_reference(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReferenceSource {
    pub environment_id: EnvironmentId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReferenceRecord {
    pub handle: String,
    pub thread_id: ThreadId,
    pub title: String,
    pub kind: ThreadKindTag,
    pub project_id: Option<ProjectId>,
    pub diff_stats: Option<(u32, u32)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReferencePayload {
    pub version: u32,
    pub source: ThreadReferenceSource,
    pub records: Vec<ThreadReferenceRecord>,
}

impl ThreadReferencePayload {
    pub fn from_candidate(candidate: &MentionCandidate) -> Self {
        Self {
            version: THREAD_REFERENCE_VERSION,
            source: ThreadReferenceSource {
                environment_id: candidate.thread_ref.environment_id.clone(),
            },
            records: vec![record_from_candidate(candidate)],
        }
    }

    pub fn group_by_environment(candidates: &[MentionCandidate]) -> Vec<Self> {
        let mut by_env: BTreeMap<EnvironmentId, Vec<ThreadReferenceRecord>> = BTreeMap::new();
        for candidate in candidates {
            by_env
                .entry(candidate.thread_ref.environment_id.clone())
                .or_default()
                .push(record_from_candidate(candidate));
        }
        by_env
            .into_iter()
            .map(|(environment_id, records)| Self {
                version: THREAD_REFERENCE_VERSION,
                source: ThreadReferenceSource { environment_id },
                records,
            })
            .collect()
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("ThreadReferencePayload contains only JSON-safe types")
    }

    pub fn to_json_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

fn record_from_candidate(candidate: &MentionCandidate) -> ThreadReferenceRecord {
    ThreadReferenceRecord {
        handle: candidate.handle.clone(),
        thread_id: candidate.thread_ref.thread_id.clone(),
        title: candidate.title.clone(),
        kind: candidate.kind,
        project_id: candidate.project_id.clone(),
        diff_stats: candidate.diff_stats,
        pr_url: normalized_pr_url(candidate.active_pr_url.as_deref()),
    }
}

fn normalized_pr_url(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|url| !url.is_empty())
        .map(str::to_owned)
}

pub fn copy_thread_reference(candidate: &MentionCandidate) -> String {
    if let Some(url) = normalized_pr_url(candidate.active_pr_url.as_deref()) {
        url
    } else {
        format!(
            "{} ({}:{})",
            candidate.handle,
            candidate.thread_ref.environment_id,
            candidate.thread_ref.thread_id
        )
    }
}

fn normalize_handle_body(title: &str, fallback: &ThreadId) -> String {
    let trimmed = title.trim().trim_start_matches('@');
    let mut out = String::with_capacity(trimmed.len());
    let mut pending_dash = false;
    for ch in trimmed.chars() {
        if ch.is_whitespace() {
            if !out.is_empty() {
                pending_dash = true;
            }
            continue;
        }
        if ch.is_alphanumeric() || matches!(ch, '/' | '-' | '_' | '.') {
            if pending_dash && !out.ends_with('-') && !out.ends_with('/') {
                out.push('-');
            }
            pending_dash = false;
            out.push(ch.to_ascii_lowercase());
        } else if !out.is_empty() {
            pending_dash = true;
        }
    }
    let cleaned = out.trim_matches('-').to_owned();
    if cleaned.is_empty() {
        fallback.as_str().to_owned()
    } else {
        cleaned
    }
}

fn candidate_from_summary(summary: &ThreadSummary) -> MentionCandidate {
    let handle = format!(
        "@{}",
        normalize_handle_body(&summary.title, &summary.thread_ref.thread_id)
    );
    MentionCandidate {
        handle,
        thread_ref: summary.thread_ref.clone(),
        title: summary.title.clone(),
        kind: summary.kind,
        project_id: summary.project_id.clone(),
        diff_stats: summary.diff_stats,
        active_pr_url: None,
    }
}

fn mention_match_rank(query: &str, candidate: &MentionCandidate, title_lower: &str) -> Option<u8> {
    if query.is_empty() {
        return Some(0);
    }
    let handle_body = candidate
        .handle
        .strip_prefix('@')
        .unwrap_or(&candidate.handle)
        .to_ascii_lowercase();
    if handle_body == query {
        Some(0)
    } else if title_lower == query {
        Some(1)
    } else if handle_body.starts_with(query)
        || handle_body
            .split('/')
            .any(|segment| segment.starts_with(query))
    {
        Some(2)
    } else if title_lower.starts_with(query) {
        Some(3)
    } else if handle_body.contains(query) {
        Some(4)
    } else if title_lower.contains(query) {
        Some(5)
    } else if candidate
        .thread_ref
        .thread_id
        .as_str()
        .to_ascii_lowercase()
        .contains(query)
    {
        Some(6)
    } else if candidate
        .project_id
        .as_ref()
        .is_some_and(|p| p.as_str().to_ascii_lowercase().contains(query))
    {
        Some(7)
    } else if candidate
        .thread_ref
        .environment_id
        .as_str()
        .to_ascii_lowercase()
        .contains(query)
    {
        Some(8)
    } else {
        None
    }
}

pub fn resolve_at_query(query: &str, summaries: &[ThreadSummary]) -> Vec<MentionCandidate> {
    let normalized = query.trim().trim_start_matches('@').to_ascii_lowercase();
    let mut ranked: Vec<(u8, SeqCursor, MentionCandidate)> = summaries
        .iter()
        .filter_map(|summary| {
            let candidate = candidate_from_summary(summary);
            let title_lower = summary.title.to_ascii_lowercase();
            let rank = mention_match_rank(&normalized, &candidate, &title_lower)?;
            Some((rank, summary.last_seq, candidate))
        })
        .collect();

    ranked.sort_by(|(rank_a, seq_a, cand_a), (rank_b, seq_b, cand_b)| {
        rank_a
            .cmp(rank_b)
            .then_with(|| seq_b.cmp(seq_a))
            .then_with(|| cand_a.handle.cmp(&cand_b.handle))
            .then_with(|| cand_a.thread_ref.cmp(&cand_b.thread_ref))
    });
    ranked.into_iter().map(|(_, _, cand)| cand).collect()
}

pub fn extract_active_at_query(composer_text: &str) -> Option<&str> {
    let at_idx = composer_text.rfind('@')?;
    // Require start-of-input or whitespace before `@` so email addresses stay plain text.
    if at_idx > 0
        && !composer_text[..at_idx]
            .chars()
            .next_back()
            .is_some_and(char::is_whitespace)
    {
        return None;
    }
    let after = &composer_text[at_idx + 1..];
    if after.chars().any(char::is_whitespace) {
        return None;
    }
    Some(after)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComposerCommand {
    Approve {
        gate_id: Option<String>,
        answer: Option<String>,
    },
    Deny {
        gate_id: Option<String>,
        reason: Option<String>,
    },
    Stop,
    Status,
    Prompt(String),
}

pub fn parse_composer_input(input: &str) -> ComposerCommand {
    let trimmed = input.trim();
    if trimmed == "/stop" {
        return ComposerCommand::Stop;
    }
    if trimmed == "/status" {
        return ComposerCommand::Status;
    }
    if let Some(rest) = strip_slash_verb(trimmed, "/approve") {
        let (gate_id, answer) = split_optional_gate_args(rest);
        return ComposerCommand::Approve { gate_id, answer };
    }
    if let Some(rest) = strip_slash_verb(trimmed, "/deny") {
        let (gate_id, reason) = split_optional_gate_args(rest);
        return ComposerCommand::Deny { gate_id, reason };
    }
    ComposerCommand::Prompt(input.to_owned())
}

fn strip_slash_verb<'a>(input: &'a str, verb: &str) -> Option<&'a str> {
    if input == verb {
        return Some("");
    }
    input
        .strip_prefix(verb)
        .filter(|rest| rest.starts_with(char::is_whitespace))
        .map(str::trim)
}

fn split_optional_gate_args(rest: &str) -> (Option<String>, Option<String>) {
    let trimmed = rest.trim();
    if trimmed.is_empty() {
        return (None, None);
    }
    match trimmed.split_once(char::is_whitespace) {
        Some((id, tail)) => {
            let note = tail.trim();
            let note_opt = (!note.is_empty()).then(|| note.to_owned());
            (Some(id.to_owned()), note_opt)
        }
        None => (Some(trimmed.to_owned()), None),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextSegment {
    Prose(String),
    Callout(String),
}

pub fn split_prose_and_callouts(text: &str) -> Vec<TextSegment> {
    let mut segments = Vec::new();
    let mut in_callout: Option<bool> = None;
    let mut buf: Vec<String> = Vec::new();

    for line in text.lines() {
        let trimmed_start = line.trim_start();
        let (is_callout, content) = if let Some(after_gt) = trimmed_start.strip_prefix('>') {
            let body = after_gt.strip_prefix(' ').unwrap_or(after_gt);
            (true, body)
        } else {
            (false, line)
        };

        if let Some(current_kind) = in_callout
            && current_kind != is_callout
            && !buf.is_empty()
        {
            flush_segment(&mut segments, current_kind, &mut buf);
        }
        in_callout = Some(is_callout);
        buf.push(content.to_owned());
    }

    if let Some(current_kind) = in_callout
        && !buf.is_empty()
    {
        flush_segment(&mut segments, current_kind, &mut buf);
    }
    segments
}

fn flush_segment(segments: &mut Vec<TextSegment>, is_callout: bool, buf: &mut Vec<String>) {
    let joined = buf.join("\n");
    buf.clear();
    if is_callout {
        segments.push(TextSegment::Callout(joined));
    } else {
        segments.push(TextSegment::Prose(joined));
    }
}

fn format_u64_grouped(value: u64) -> String {
    let digits = value.to_string();
    let len = digits.len();
    let mut out = String::with_capacity(len + len / 3);
    for (idx, ch) in digits.chars().enumerate() {
        if idx > 0 && (len - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

pub fn format_token_progress(tokens_used: u64, handoff_at_tokens: u64) -> String {
    format!(
        "{} / {} tok",
        format_u64_grouped(tokens_used),
        format_u64_grouped(handoff_at_tokens)
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeSeverity {
    Info,
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UiNotice {
    pub severity: NoticeSeverity,
    pub message: String,
    pub offline_environment: Option<EnvironmentId>,
}

impl UiNotice {
    pub fn offline(environment_id: EnvironmentId) -> Self {
        let message = format!(
            "Host '{environment_id}' is offline — write rejected with no retry queued."
        );
        Self {
            severity: NoticeSeverity::Error,
            message,
            offline_environment: Some(environment_id),
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        Self {
            severity: NoticeSeverity::Error,
            message: message.into(),
            offline_environment: None,
        }
    }

    pub fn warning(message: impl Into<String>) -> Self {
        Self {
            severity: NoticeSeverity::Warning,
            message: message.into(),
            offline_environment: None,
        }
    }

    pub fn info(message: impl Into<String>) -> Self {
        Self {
            severity: NoticeSeverity::Info,
            message: message.into(),
            offline_environment: None,
        }
    }

    pub fn from_rpc_error(err: RpcError) -> Self {
        match err {
            RpcError::EnvironmentOffline { environment_id } => Self::offline(environment_id),
            other => Self::error(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserThreadAction {
    SendPrompt {
        text: String,
        mentions: Vec<MentionCandidate>,
    },
    ApproveGate {
        gate_id: String,
        answer: Option<String>,
    },
    DenyGate {
        gate_id: String,
        answer: Option<String>,
    },
    SwitchDriver(DriverKind),
    SetPinned(bool),
    SetSnoozed(bool),
    Settle,
    Commit {
        message: String,
    },
    Push,
    OpenPr {
        title: String,
    },
    JumpToThread(GlobalThreadRef),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateResolution {
    pub approved: bool,
    pub answer: Option<String>,
}

enum TimelineTransport {
    Daemon(Arc<LocalDaemonClient>),
    Offline(EnvironmentId),
}

impl TimelineTransport {
    async fn send(&self, env: &EnvironmentId, cmd: RpcCommand) -> Result<RpcResponse, RpcError> {
        match self {
            Self::Daemon(client) => client.send_command(env, cmd).await,
            Self::Offline(offline_env) => Err(RpcError::EnvironmentOffline {
                environment_id: offline_env.clone(),
            }),
        }
    }
}

pub struct TimelineController {
    transport: TimelineTransport,
    thread_ref: GlobalThreadRef,
    title: String,
    thread_kind: Option<ThreadKind>,
    provenance: Option<Provenance>,
    current_driver: DriverKind,
    events: Vec<TimelineEvent>,
    resolved_gates: BTreeMap<String, GateResolution>,
    pinned: bool,
    snoozed: bool,
    settled: bool,
    active_pr_url: Option<String>,
    active_notice: Option<UiNotice>,
    last_jump_target: Option<GlobalThreadRef>,
}

impl TimelineController {
    pub fn new(
        client: Arc<LocalDaemonClient>,
        thread_ref: GlobalThreadRef,
        driver: DriverKind,
    ) -> Self {
        let title = thread_ref.thread_id.as_str().to_owned();
        Self {
            transport: TimelineTransport::Daemon(client),
            thread_ref,
            title,
            thread_kind: None,
            provenance: None,
            current_driver: driver,
            events: Vec::new(),
            resolved_gates: BTreeMap::new(),
            pinned: false,
            snoozed: false,
            settled: false,
            active_pr_url: None,
            active_notice: None,
            last_jump_target: None,
        }
    }

    pub fn new_with_offline_host(host: impl Into<EnvironmentId>, driver: DriverKind) -> Self {
        let env: EnvironmentId = host.into();
        let thread_ref = GlobalThreadRef::new(env.clone(), ThreadId::from("offline-thread"));
        let title = thread_ref.thread_id.as_str().to_owned();
        Self {
            transport: TimelineTransport::Offline(env),
            thread_ref,
            title,
            thread_kind: None,
            provenance: None,
            current_driver: driver,
            events: Vec::new(),
            resolved_gates: BTreeMap::new(),
            pinned: false,
            snoozed: false,
            settled: false,
            active_pr_url: None,
            active_notice: None,
            last_jump_target: None,
        }
    }

    pub fn thread_ref(&self) -> &GlobalThreadRef {
        &self.thread_ref
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn set_title(&mut self, title: String) {
        self.title = title;
    }

    pub fn thread_kind(&self) -> Option<&ThreadKind> {
        self.thread_kind.as_ref()
    }

    pub fn set_thread_kind(&mut self, kind: ThreadKind) {
        if let Some(driver) = driver_from_thread_kind(&kind) {
            self.current_driver = driver.clone();
        }
        self.thread_kind = Some(kind);
    }

    pub fn provenance(&self) -> Option<&Provenance> {
        self.provenance.as_ref()
    }

    pub fn current_driver(&self) -> &DriverKind {
        &self.current_driver
    }

    pub fn events(&self) -> &[TimelineEvent] {
        &self.events
    }

    pub fn is_pinned(&self) -> bool {
        self.pinned
    }

    pub fn is_snoozed(&self) -> bool {
        self.snoozed
    }

    pub fn is_settled(&self) -> bool {
        self.settled
    }

    pub fn active_pr_url(&self) -> Option<&str> {
        self.active_pr_url.as_deref()
    }

    pub fn set_active_pr_url(&mut self, url: Option<String>) {
        self.active_pr_url = url;
    }

    pub fn active_notice(&self) -> Option<&UiNotice> {
        self.active_notice.as_ref()
    }

    pub fn clear_notice(&mut self) {
        self.active_notice = None;
    }

    pub fn last_jump_target(&self) -> Option<&GlobalThreadRef> {
        self.last_jump_target.as_ref()
    }

    pub fn gate_resolution(&self, gate_id: &str) -> Option<&GateResolution> {
        self.resolved_gates.get(gate_id)
    }

    pub fn pending_gate_ids(&self) -> Vec<&str> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for event in &self.events {
            if let TimelineEventBody::GateRequested { gate_id, .. } = &event.body
                && !self.resolved_gates.contains_key(gate_id)
                && seen.insert(gate_id.as_str())
            {
                out.push(gate_id.as_str());
            }
        }
        out
    }

    pub fn latest_pending_gate_id(&self) -> Option<&str> {
        self.pending_gate_ids().into_iter().next_back()
    }

    pub fn token_progress(&self) -> Option<(u64, u64)> {
        match &self.thread_kind {
            Some(ThreadKind::BotSession {
                tokens_used,
                handoff_at_tokens,
                ..
            }) => Some((*tokens_used, *handoff_at_tokens)),
            _ => None,
        }
    }

    pub fn self_mention_candidate(&self) -> MentionCandidate {
        let kind = self
            .thread_kind
            .as_ref()
            .map_or(ThreadKindTag::WorktreeAgent, ThreadKind::tag);
        let project_id = match &self.thread_kind {
            Some(ThreadKind::WorktreeAgent { project_id, .. }) => Some(project_id.clone()),
            _ => None,
        };
        MentionCandidate {
            handle: format!(
                "@{}",
                normalize_handle_body(&self.title, &self.thread_ref.thread_id)
            ),
            thread_ref: self.thread_ref.clone(),
            title: self.title.clone(),
            kind,
            project_id,
            diff_stats: None,
            active_pr_url: self.active_pr_url.clone(),
        }
    }

    pub fn apply_page(&mut self, page: &TimelinePage) {
        if page.thread_ref != self.thread_ref {
            return;
        }
        for event in &page.events {
            self.apply_event(event.clone());
        }
    }

    pub fn apply_event(&mut self, event: TimelineEvent) {
        if event.thread_ref != self.thread_ref {
            return;
        }
        if self.events.iter().any(|existing| existing.seq == event.seq) {
            return;
        }
        self.sync_state_from_body(&event.body);
        let insert_idx = self
            .events
            .binary_search_by_key(&event.seq, |existing| existing.seq)
            .unwrap_or_else(|idx| idx);
        self.events.insert(insert_idx, event);
    }

    fn sync_state_from_body(&mut self, body: &TimelineEventBody) {
        match body {
            TimelineEventBody::ThreadCreated {
                title,
                kind,
                provenance,
            } => {
                self.title = title.clone();
                self.set_thread_kind(kind.clone());
                self.provenance = provenance.clone();
            }
            TimelineEventBody::GateResolved {
                gate_id,
                approved,
                answer,
            } => {
                self.resolved_gates.insert(
                    gate_id.clone(),
                    GateResolution {
                        approved: *approved,
                        answer: answer.clone(),
                    },
                );
            }
            TimelineEventBody::TokenUsageRecorded { tokens_used } => {
                if let Some(ThreadKind::BotSession {
                    tokens_used: stored,
                    ..
                }) = &mut self.thread_kind
                {
                    *stored = *tokens_used;
                }
            }
            TimelineEventBody::PinnedChanged { pinned } => {
                self.pinned = *pinned;
            }
            TimelineEventBody::SnoozedChanged { snoozed } => {
                self.snoozed = *snoozed;
            }
            TimelineEventBody::Settled => {
                self.settled = true;
            }
            TimelineEventBody::DriverSwitched { driver } => {
                self.current_driver = driver.clone();
                if let Some(ThreadKind::WorktreeAgent { driver: stored, .. })
                | Some(ThreadKind::BotSession { driver: stored, .. }) = &mut self.thread_kind
                {
                    *stored = driver.clone();
                }
            }
            TimelineEventBody::PromptAppended { .. }
            | TimelineEventBody::AssistantDelta { .. }
            | TimelineEventBody::ActiveRunChanged { .. }
            | TimelineEventBody::GateRequested { .. }
            | TimelineEventBody::WorkerMailReceived { .. }
            | TimelineEventBody::BucketChanged { .. }
            | TimelineEventBody::ThreadRotated { .. } => {}
        }
    }

    pub async fn submit_action(&mut self, action: UserThreadAction) -> Result<(), UiNotice> {
        match action {
            UserThreadAction::SendPrompt { text, mentions } => {
                self.submit_composer(text, mentions).await
            }
            UserThreadAction::ApproveGate { gate_id, answer } => {
                self.resolve_gate(gate_id, true, answer).await
            }
            UserThreadAction::DenyGate { gate_id, answer } => {
                self.resolve_gate(gate_id, false, answer).await
            }
            UserThreadAction::SwitchDriver(next) => self.switch_driver(next).await,
            UserThreadAction::SetPinned(next) => self.set_pinned_remote(next).await,
            UserThreadAction::SetSnoozed(next) => self.set_snoozed_remote(next).await,
            UserThreadAction::Settle => self.settle_remote().await,
            UserThreadAction::Commit { message } => {
                let trimmed = message.trim();
                if trimmed.is_empty() {
                    let notice = UiNotice::warning("Commit message must not be empty.");
                    self.active_notice = Some(notice.clone());
                    return Err(notice);
                }
                self.dispatch_prompt(format!("/commit {trimmed}")).await
            }
            UserThreadAction::Push => self.dispatch_prompt("/push".to_owned()).await,
            UserThreadAction::OpenPr { title } => {
                let trimmed = title.trim();
                if trimmed.is_empty() {
                    let notice = UiNotice::warning("PR title must not be empty.");
                    self.active_notice = Some(notice.clone());
                    return Err(notice);
                }
                self.dispatch_prompt(format!("/open-pr {trimmed}")).await
            }
            UserThreadAction::JumpToThread(target) => {
                self.last_jump_target = Some(target);
                Ok(())
            }
        }
    }

    async fn submit_composer(
        &mut self,
        text: String,
        mentions: Vec<MentionCandidate>,
    ) -> Result<(), UiNotice> {
        match parse_composer_input(&text) {
            ComposerCommand::Approve { gate_id, answer } => {
                let target = self.pick_gate_id(gate_id)?;
                self.resolve_gate(target, true, answer).await
            }
            ComposerCommand::Deny { gate_id, reason } => {
                let target = self.pick_gate_id(gate_id)?;
                self.resolve_gate(target, false, reason).await
            }
            ComposerCommand::Stop => self.dispatch_prompt("/stop".to_owned()).await,
            ComposerCommand::Status => {
                self.active_notice = Some(self.build_status_notice());
                Ok(())
            }
            ComposerCommand::Prompt(body) => {
                let payload = compose_prompt_with_mentions(&body, &mentions);
                if payload.trim().is_empty() {
                    let notice = UiNotice::warning("Prompt must not be empty.");
                    self.active_notice = Some(notice.clone());
                    return Err(notice);
                }
                self.dispatch_prompt(payload).await
            }
        }
    }

    fn pick_gate_id(&mut self, explicit: Option<String>) -> Result<String, UiNotice> {
        if let Some(id) = explicit {
            return Ok(id);
        }
        self.latest_pending_gate_id()
            .map(str::to_owned)
            .ok_or_else(|| {
                let notice = UiNotice::warning("No pending approval gate to resolve.");
                self.active_notice = Some(notice.clone());
                notice
            })
    }

    fn build_status_notice(&self) -> UiNotice {
        let kind_label = self
            .thread_kind
            .as_ref()
            .map_or("THREAD", |kind| kind_badge(kind.tag()));
        let pending = self.pending_gate_ids().len();
        let token_suffix = self
            .token_progress()
            .map(|(used, cap)| format!(" · {}", format_token_progress(used, cap)))
            .unwrap_or_default();
        let host_state = match &self.transport {
            TimelineTransport::Offline(_) => "offline",
            TimelineTransport::Daemon(_) => "connected",
        };
        let gate_word = if pending == 1 { "gate" } else { "gates" };
        UiNotice::info(format!(
            "{} [{kind_label}] · {} · {host_state} · {pending} pending {gate_word}{token_suffix}",
            self.thread_ref,
            driver_label(&self.current_driver)
        ))
    }

    async fn dispatch_prompt(&mut self, text: String) -> Result<(), UiNotice> {
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::AppendPrompt {
            thread_ref: self.thread_ref.clone(),
            text,
            trigger_source: TriggerSource::Operator,
        };
        self.send_checked(&env, cmd).await
    }

    async fn resolve_gate(
        &mut self,
        gate_id: String,
        approved: bool,
        answer: Option<String>,
    ) -> Result<(), UiNotice> {
        let prev = self.resolved_gates.insert(
            gate_id.clone(),
            GateResolution {
                approved,
                answer: answer.clone(),
            },
        );
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::ResolveGate {
            thread_ref: self.thread_ref.clone(),
            gate_id: gate_id.clone(),
            approved,
            answer,
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            match prev {
                Some(old) => {
                    self.resolved_gates.insert(gate_id, old);
                }
                None => {
                    self.resolved_gates.remove(&gate_id);
                }
            }
            return Err(notice);
        }
        Ok(())
    }

    async fn switch_driver(&mut self, next: DriverKind) -> Result<(), UiNotice> {
        let prev = std::mem::replace(&mut self.current_driver, next.clone());
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::SwitchThreadDriver {
            thread_ref: self.thread_ref.clone(),
            driver: next,
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.current_driver = prev;
            return Err(notice);
        }
        Ok(())
    }

    async fn set_pinned_remote(&mut self, next: bool) -> Result<(), UiNotice> {
        let prev = std::mem::replace(&mut self.pinned, next);
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::SetPinned {
            thread_ref: self.thread_ref.clone(),
            pinned: next,
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.pinned = prev;
            return Err(notice);
        }
        Ok(())
    }

    async fn set_snoozed_remote(&mut self, next: bool) -> Result<(), UiNotice> {
        let prev = std::mem::replace(&mut self.snoozed, next);
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::SnoozeThread {
            thread_ref: self.thread_ref.clone(),
            snoozed: next,
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.snoozed = prev;
            return Err(notice);
        }
        Ok(())
    }

    async fn settle_remote(&mut self) -> Result<(), UiNotice> {
        let prev = std::mem::replace(&mut self.settled, true);
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::SettleThread {
            thread_ref: self.thread_ref.clone(),
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.settled = prev;
            return Err(notice);
        }
        Ok(())
    }

    async fn send_checked(&mut self, env: &EnvironmentId, cmd: RpcCommand) -> Result<(), UiNotice> {
        match self.transport.send(env, cmd).await {
            Ok(_) => {
                self.active_notice = None;
                Ok(())
            }
            Err(err) => {
                let notice = UiNotice::from_rpc_error(err);
                self.active_notice = Some(notice.clone());
                Err(notice)
            }
        }
    }
}

fn compose_prompt_with_mentions(body: &str, mentions: &[MentionCandidate]) -> String {
    if mentions.is_empty() {
        return body.to_owned();
    }
    let envelopes = ThreadReferencePayload::group_by_environment(mentions);
    let encoded: Vec<String> = envelopes
        .iter()
        .filter_map(|payload| payload.to_json_string().ok())
        .collect();
    let block = format!("<thread-context>\n{}\n</thread-context>", encoded.join("\n"));
    if body.trim().is_empty() {
        block
    } else {
        format!("{body}\n\n{block}")
    }
}

fn driver_from_thread_kind(kind: &ThreadKind) -> Option<&DriverKind> {
    match kind {
        ThreadKind::WorktreeAgent { driver, .. } | ThreadKind::BotSession { driver, .. } => {
            Some(driver)
        }
        ThreadKind::BotGroupRoom { .. } => None,
    }
}

fn driver_label(driver: &DriverKind) -> &'static str {
    match driver {
        DriverKind::ClaudeStreamJson { .. } => "Claude",
        DriverKind::Acp { .. } => "ACP",
        DriverKind::CodexAppServer { .. } => "Codex",
    }
}

fn default_driver_choices() -> [DriverKind; 3] {
    [
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
        DriverKind::Acp {
            binary: "opencode".to_owned(),
            args: vec!["acp".to_owned()],
        },
        DriverKind::CodexAppServer {
            binary: "codex".to_owned(),
        },
    ]
}

fn trigger_label(source: TriggerSource) -> &'static str {
    match source {
        TriggerSource::Operator => "OPERATOR",
        TriggerSource::EditorSessionBridge => "EDITOR",
        TriggerSource::GatewayChannel => "GATEWAY",
        TriggerSource::GroupRoom => "ROOM",
        TriggerSource::Handoff => "HANDOFF",
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimelineChromeTokens {
    pub canvas: Rgba,
    pub surface_1: Rgba,
    pub surface_2: Rgba,
    pub surface_3: Rgba,
    pub ink: Rgba,
    pub muted_ink: Rgba,
    pub primary: Rgba,
    pub hairline: Rgba,
    pub focus_border: Rgba,
    pub info: Rgba,
    pub success: Rgba,
    pub warning: Rgba,
    pub danger: Rgba,
    pub corner_radius: Pixels,
    pub hairline_width: Pixels,
    pub header_font_px: Pixels,
    pub body_font_px: Pixels,
    pub callout_font_px: Pixels,
    pub meta_font_px: Pixels,
    pub badge_font_px: Pixels,
    pub chrome_font: Font,
    pub chrome_bold_font: Font,
    pub tabular_font: Font,
    pub tabular_bold_font: Font,
    pub prose_font: Font,
    pub callout_font: Font,
}

impl TimelineChromeTokens {
    pub fn from_theme(theme: OpenCodePlexTheme) -> Self {
        let chrome = theme.chrome_font();
        Self {
            canvas: theme.canvas_color(),
            surface_1: theme.surface_1_color(),
            surface_2: theme.surface_2_color(),
            surface_3: theme.surface_3_color(),
            ink: theme.ink_color(),
            muted_ink: theme.muted_ink_color(),
            primary: theme.primary_color(),
            hairline: theme.hairline_color(),
            focus_border: theme.focus_border_color(),
            info: theme.info_color(),
            success: theme.success_color(),
            warning: theme.warning_color(),
            danger: theme.danger_color(),
            corner_radius: theme.corner_radius(),
            hairline_width: OpenCodePlexTheme::hairline_width(),
            header_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_HEADER_FONT_PX),
            body_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_BODY_FONT_PX),
            callout_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_CALLOUT_FONT_PX),
            meta_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_META_FONT_PX),
            badge_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_BADGE_FONT_PX),
            chrome_font: chrome.to_gpui_font(FontWeight::NORMAL),
            chrome_bold_font: chrome.to_gpui_font(FontWeight::SEMIBOLD),
            tabular_font: chrome.to_gpui_tabular_font(FontWeight::NORMAL),
            tabular_bold_font: chrome.to_gpui_tabular_font(FontWeight::SEMIBOLD),
            prose_font: theme.prose_font().to_gpui_font(FontWeight::NORMAL),
            callout_font: theme.callout_font().to_gpui_font(FontWeight::NORMAL),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimelineViewEvent {
    ActionRequested(UserThreadAction),
    JumpToThread(GlobalThreadRef),
    CopyReferenceRequested(String),
    MentionSelected(MentionCandidate),
    NoticeDismissed,
}

pub struct TimelineView {
    theme: OpenCodePlexTheme,
    controller: TimelineController,
    catalog: Vec<ThreadSummary>,
    composer_text: String,
    attached_mentions: Vec<MentionCandidate>,
    commit_draft: String,
    pr_title_draft: String,
}

impl EventEmitter<TimelineViewEvent> for TimelineView {}

impl TimelineView {
    pub fn new(theme: OpenCodePlexTheme, controller: TimelineController) -> Self {
        Self {
            theme,
            controller,
            catalog: Vec::new(),
            composer_text: String::new(),
            attached_mentions: Vec::new(),
            commit_draft: String::new(),
            pr_title_draft: String::new(),
        }
    }

    pub fn with_catalog(mut self, catalog: Vec<ThreadSummary>) -> Self {
        self.catalog = catalog;
        self
    }

    pub fn theme(&self) -> OpenCodePlexTheme {
        self.theme
    }

    pub fn set_theme(&mut self, theme: OpenCodePlexTheme) {
        self.theme = theme;
    }

    pub fn controller(&self) -> &TimelineController {
        &self.controller
    }

    pub fn controller_mut(&mut self) -> &mut TimelineController {
        &mut self.controller
    }

    pub fn set_catalog(&mut self, catalog: Vec<ThreadSummary>) {
        self.catalog = catalog;
    }

    pub fn set_composer_text(&mut self, text: String) {
        self.composer_text = text;
    }

    pub fn composer_text(&self) -> &str {
        &self.composer_text
    }

    pub fn attach_mention(&mut self, candidate: MentionCandidate) {
        if !self
            .attached_mentions
            .iter()
            .any(|existing| existing.thread_ref == candidate.thread_ref)
        {
            self.attached_mentions.push(candidate);
        }
    }

    pub fn attached_mentions(&self) -> &[MentionCandidate] {
        &self.attached_mentions
    }

    pub fn set_commit_draft(&mut self, draft: String) {
        self.commit_draft = draft;
    }

    pub fn set_pr_title_draft(&mut self, draft: String) {
        self.pr_title_draft = draft;
    }

    pub fn chrome_tokens(&self) -> TimelineChromeTokens {
        TimelineChromeTokens::from_theme(self.theme)
    }

    fn render_header(
        &self,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let env_label = self.controller.thread_ref().environment_id.as_str().to_owned();
        let copy_value = copy_thread_reference(&self.controller.self_mention_candidate());

        let mut top_row = div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0));

        let mut title_cluster = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(8.0))
            .min_w_0()
            .child(
                div()
                    .truncate()
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.header_font_px)
                    .text_color(tokens.ink)
                    .child(self.controller.title().to_owned()),
            )
            .child(render_badge(env_label, tokens.muted_ink, tokens));

        if let Some(kind) = self.controller.thread_kind() {
            title_cluster = title_cluster.child(self.render_kind_chip(kind, tokens));
        }

        if let Some(prov) = self.controller.provenance() {
            let parent = prov.parent_thread.clone();
            let chip_label = format!("← {parent}");
            title_cluster = title_cluster.child(render_jump_chip(
                SharedString::from("timeline-provenance-parent"),
                SharedString::from(chip_label),
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::JumpToThread(parent.clone()));
                }),
            ));
        }

        top_row = top_row.child(title_cluster).child(render_action_button(
            SharedString::from("timeline-copy-ref"),
            SharedString::from("Copy Ref"),
            false,
            tokens,
            cx.listener(move |_this, _event, _window, cx| {
                cx.emit(TimelineViewEvent::CopyReferenceRequested(
                    copy_value.clone(),
                ));
            }),
        ));

        let mut controls_row = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap(px(8.0));

        let current_disc = std::mem::discriminant(self.controller.current_driver());
        let mut driver_pills = div().flex().flex_row().items_center().gap(px(4.0));
        for driver in default_driver_choices() {
            let label = driver_label(&driver);
            let active = std::mem::discriminant(&driver) == current_disc;
            let id = SharedString::from(format!("timeline-driver-{label}"));
            driver_pills = driver_pills.child(render_action_button(
                id,
                SharedString::from(label),
                active,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SwitchDriver(driver.clone()),
                    ));
                }),
            ));
        }

        let pinned = self.controller.is_pinned();
        let snoozed = self.controller.is_snoozed();
        let commit_msg = if self.commit_draft.trim().is_empty() {
            format!("chore: checkpoint {}", self.controller.title())
        } else {
            self.commit_draft.trim().to_owned()
        };
        let pr_title = if self.pr_title_draft.trim().is_empty() {
            self.controller.title().to_owned()
        } else {
            self.pr_title_draft.trim().to_owned()
        };

        let action_bar = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(px(4.0))
            .child(render_action_button(
                SharedString::from("timeline-pin-btn"),
                SharedString::from(if pinned { "Unpin" } else { "Pin" }),
                pinned,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SetPinned(!pinned),
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-snooze-btn"),
                SharedString::from(if snoozed { "Unsnooze" } else { "Snooze" }),
                snoozed,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SetSnoozed(!snoozed),
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-settle-btn"),
                SharedString::from("Settle"),
                self.controller.is_settled(),
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(UserThreadAction::Settle));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-commit"),
                SharedString::from("Commit"),
                false,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::Commit {
                            message: commit_msg.clone(),
                        },
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-push"),
                SharedString::from("Push"),
                false,
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(UserThreadAction::Push));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-pr"),
                SharedString::from("Open PR"),
                false,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::OpenPr {
                            title: pr_title.clone(),
                        },
                    ));
                }),
            ));

        controls_row = controls_row.child(driver_pills).child(action_bar);

        div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .px(px(14.0))
            .py(px(10.0))
            .bg(tokens.surface_1)
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(top_row)
            .child(controls_row)
    }

    fn render_kind_chip(&self, kind: &ThreadKind, tokens: &TimelineChromeTokens) -> impl IntoElement {
        let mut row = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.0))
            .child(render_badge(
                kind_badge(kind.tag()).to_owned(),
                tokens.ink,
                tokens,
            ));

        match kind {
            ThreadKind::WorktreeAgent {
                branch,
                worktree_path,
                ..
            } => {
                row = row.child(
                    div()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.meta_font_px)
                        .text_color(tokens.muted_ink)
                        .child(format!("{branch} · {}", worktree_path.display())),
                );
            }
            ThreadKind::BotSession {
                profile,
                tokens_used,
                handoff_at_tokens,
                ..
            } => {
                row = row
                    .child(
                        div()
                            .font(tokens.chrome_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.muted_ink)
                            .child(profile.clone()),
                    )
                    .child(
                        div()
                            .font(tokens.tabular_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.info)
                            .child(format_token_progress(*tokens_used, *handoff_at_tokens)),
                    );
            }
            ThreadKind::BotGroupRoom {
                participants,
                lead_bot,
                ..
            } => {
                row = row.child(
                    div()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.meta_font_px)
                        .text_color(tokens.muted_ink)
                        .child(format!(
                            "lead @{lead_bot} · {}",
                            participants.join(", ")
                        )),
                );
            }
        }
        row
    }

    fn render_notice_strip(
        &self,
        notice: &UiNotice,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let accent = match notice.severity {
            NoticeSeverity::Error => tokens.danger,
            NoticeSeverity::Warning => tokens.warning,
            NoticeSeverity::Info => tokens.info,
        };
        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(14.0))
            .py(px(8.0))
            .bg(tokens.surface_2)
            .border_b(tokens.hairline_width)
            .border_color(accent)
            .child(
                div()
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.meta_font_px)
                    .text_color(accent)
                    .child(notice.message.clone()),
            )
            .child(render_action_button(
                SharedString::from("timeline-notice-dismiss"),
                SharedString::from("Dismiss"),
                false,
                tokens,
                cx.listener(|this, _event, _window, cx| {
                    this.controller.clear_notice();
                    cx.emit(TimelineViewEvent::NoticeDismissed);
                    cx.notify();
                }),
            ))
    }

    fn render_event_card(
        &self,
        event: &TimelineEvent,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let seq_label = format!("#{}", event.seq);
        match &event.body {
            TimelineEventBody::ThreadCreated {
                title,
                kind,
                provenance,
            } => {
                let mut row = div()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .items_center()
                    .gap(px(8.0))
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(
                        div()
                            .font(tokens.chrome_bold_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.ink)
                            .child(format!("Created {title}")),
                    )
                    .child(self.render_kind_chip(kind, tokens));
                if let Some(prov) = provenance {
                    let parent = prov.parent_thread.clone();
                    row = row.child(render_jump_chip(
                        SharedString::from(format!("timeline-created-parent-{}", event.seq)),
                        SharedString::from(format!("parent {parent}")),
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::JumpToThread(parent.clone()));
                        }),
                    ));
                }
                row.into_any_element()
            }
            TimelineEventBody::PromptAppended {
                text,
                trigger_source,
            } => div()
                .flex()
                .flex_col()
                .gap(px(6.0))
                .p(px(10.0))
                .rounded(tokens.corner_radius)
                .bg(tokens.surface_2)
                .border_1()
                .border_color(tokens.hairline)
                .child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(6.0))
                        .child(render_badge(seq_label, tokens.muted_ink, tokens))
                        .child(render_badge(
                            trigger_label(*trigger_source).to_owned(),
                            tokens.info,
                            tokens,
                        )),
                )
                .child(
                    div()
                        .font(tokens.prose_font.clone())
                        .text_size(tokens.body_font_px)
                        .text_color(tokens.ink)
                        .child(text.clone()),
                )
                .into_any_element(),
            TimelineEventBody::AssistantDelta { text } => {
                let mut card = div()
                    .flex()
                    .flex_col()
                    .gap(px(6.0))
                    .p(px(10.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.canvas)
                    .border_1()
                    .border_color(tokens.hairline)
                    .child(render_badge(seq_label, tokens.muted_ink, tokens));
                for segment in split_prose_and_callouts(text) {
                    match segment {
                        TextSegment::Prose(body) => {
                            card = card.child(
                                div()
                                    .font(tokens.prose_font.clone())
                                    .text_size(tokens.body_font_px)
                                    .text_color(tokens.ink)
                                    .child(body),
                            );
                        }
                        TextSegment::Callout(body) => {
                            card = card.child(
                                div()
                                    .px(px(10.0))
                                    .py(px(6.0))
                                    .rounded(tokens.corner_radius)
                                    .bg(tokens.surface_2)
                                    .border_l(tokens.hairline_width)
                                    .border_color(tokens.focus_border)
                                    .font(tokens.callout_font.clone())
                                    .text_size(tokens.callout_font_px)
                                    .text_color(tokens.ink)
                                    .child(body),
                            );
                        }
                    }
                }
                card.into_any_element()
            }
            TimelineEventBody::GateRequested { gate_id, question } => {
                let resolution = self.controller.gate_resolution(gate_id);
                let mut card = div()
                    .flex()
                    .flex_col()
                    .gap(px(8.0))
                    .p(px(10.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.surface_2)
                    .border_1()
                    .border_color(if resolution.is_some() {
                        tokens.hairline
                    } else {
                        tokens.warning
                    })
                    .child(
                        div()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap(px(6.0))
                            .child(render_badge(seq_label, tokens.muted_ink, tokens))
                            .child(render_badge(
                                format!("GATE {gate_id}"),
                                tokens.warning,
                                tokens,
                            )),
                    )
                    .child(
                        div()
                            .font(tokens.prose_font.clone())
                            .text_size(tokens.body_font_px)
                            .text_color(tokens.ink)
                            .child(question.clone()),
                    );

                if let Some(res) = resolution {
                    let (label, color) = if res.approved {
                        ("APPROVED", tokens.success)
                    } else {
                        ("DENIED", tokens.danger)
                    };
                    let mut status = div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(6.0))
                        .child(render_badge(label.to_owned(), color, tokens));
                    if let Some(ans) = &res.answer {
                        status = status.child(
                            div()
                                .font(tokens.chrome_font.clone())
                                .text_size(tokens.meta_font_px)
                                .text_color(tokens.muted_ink)
                                .child(ans.clone()),
                        );
                    }
                    card = card.child(status);
                } else {
                    let approve_id = gate_id.clone();
                    let deny_id = gate_id.clone();
                    card = card.child(
                        div()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap(px(6.0))
                            .child(render_action_button(
                                SharedString::from(format!("timeline-gate-approve-{gate_id}")),
                                SharedString::from("Approve"),
                                true,
                                tokens,
                                cx.listener(move |_this, _event, _window, cx| {
                                    cx.emit(TimelineViewEvent::ActionRequested(
                                        UserThreadAction::ApproveGate {
                                            gate_id: approve_id.clone(),
                                            answer: None,
                                        },
                                    ));
                                }),
                            ))
                            .child(render_action_button(
                                SharedString::from(format!("timeline-gate-deny-{gate_id}")),
                                SharedString::from("Deny"),
                                false,
                                tokens,
                                cx.listener(move |_this, _event, _window, cx| {
                                    cx.emit(TimelineViewEvent::ActionRequested(
                                        UserThreadAction::DenyGate {
                                            gate_id: deny_id.clone(),
                                            answer: None,
                                        },
                                    ));
                                }),
                            )),
                    );
                }
                card.into_any_element()
            }
            TimelineEventBody::GateResolved {
                gate_id,
                approved,
                answer,
            } => {
                let (status, color) = if *approved {
                    ("APPROVED", tokens.success)
                } else {
                    ("DENIED", tokens.danger)
                };
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(6.0))
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(render_badge(format!("{status} {gate_id}"), color, tokens))
                    .child(
                        div()
                            .font(tokens.chrome_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.muted_ink)
                            .child(answer.clone().unwrap_or_default()),
                    )
                    .into_any_element()
            }
            TimelineEventBody::WorkerMailReceived { mail } => {
                self.render_worker_mail_card(event.seq, mail, tokens, cx)
                    .into_any_element()
            }
            TimelineEventBody::ThreadRotated { successor } => {
                let target = successor.clone();
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(8.0))
                    .p(px(8.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.surface_2)
                    .border_1()
                    .border_color(tokens.info)
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(render_badge("ROTATED".to_owned(), tokens.info, tokens))
                    .child(render_jump_chip(
                        SharedString::from(format!("timeline-rotated-{}", event.seq)),
                        SharedString::from(format!("→ {successor}")),
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
                        }),
                    ))
                    .into_any_element()
            }
            TimelineEventBody::TokenUsageRecorded { tokens_used } => div()
                .flex()
                .flex_row()
                .items_center()
                .gap(px(6.0))
                .font(tokens.tabular_font.clone())
                .text_size(tokens.meta_font_px)
                .text_color(tokens.muted_ink)
                .child(render_badge(seq_label, tokens.muted_ink, tokens))
                .child(format!("{} tok", format_u64_grouped(*tokens_used)))
                .into_any_element(),
            TimelineEventBody::ActiveRunChanged { run_id } => {
                let label = run_id
                    .as_ref()
                    .map_or_else(|| "Run idle".to_owned(), |id| format!("Run {id} active"));
                render_audit_row(seq_label, label, tokens).into_any_element()
            }
            TimelineEventBody::BucketChanged { bucket } => {
                render_audit_row(seq_label, format!("Bucket → {bucket:?}"), tokens)
                    .into_any_element()
            }
            TimelineEventBody::PinnedChanged { pinned } => render_audit_row(
                seq_label,
                if *pinned { "Pinned" } else { "Unpinned" }.to_owned(),
                tokens,
            )
            .into_any_element(),
            TimelineEventBody::SnoozedChanged { snoozed } => render_audit_row(
                seq_label,
                if *snoozed { "Snoozed" } else { "Unsnoozed" }.to_owned(),
                tokens,
            )
            .into_any_element(),
            TimelineEventBody::Settled => {
                render_audit_row(seq_label, "Settled".to_owned(), tokens).into_any_element()
            }
            TimelineEventBody::DriverSwitched { driver } => render_audit_row(
                seq_label,
                format!("Driver → {}", driver_label(driver)),
                tokens,
            )
            .into_any_element(),
        }
    }

    fn render_worker_mail_card(
        &self,
        seq: SeqCursor,
        mail: &WorkerMail,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let seq_label = format!("#{seq}");
        let mut card = div()
            .flex()
            .flex_col()
            .gap(px(6.0))
            .p(px(10.0))
            .rounded(tokens.corner_radius)
            .bg(tokens.surface_2)
            .border_1()
            .border_color(tokens.hairline);

        match mail {
            WorkerMail::WorkerDone {
                child,
                diff_added,
                diff_removed,
                summary,
            } => {
                let target = child.clone();
                card = card
                    .child(
                        div()
                            .flex()
                            .flex_row()
                            .flex_wrap()
                            .items_center()
                            .gap(px(6.0))
                            .child(render_badge(seq_label, tokens.muted_ink, tokens))
                            .child(render_badge(
                                "WORKER DONE".to_owned(),
                                tokens.success,
                                tokens,
                            ))
                            .child(
                                div()
                                    .font(tokens.tabular_bold_font.clone())
                                    .text_size(tokens.badge_font_px)
                                    .text_color(tokens.success)
                                    .child(format!("+{diff_added}")),
                            )
                            .child(
                                div()
                                    .font(tokens.tabular_bold_font.clone())
                                    .text_size(tokens.badge_font_px)
                                    .text_color(tokens.danger)
                                    .child(format!("-{diff_removed}")),
                            )
                            .child(render_jump_chip(
                                SharedString::from(format!("timeline-worker-jump-{seq}")),
                                SharedString::from(format!("↗ {child}")),
                                tokens,
                                cx.listener(move |_this, _event, _window, cx| {
                                    cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
                                }),
                            )),
                    )
                    .child(
                        div()
                            .font(tokens.prose_font.clone())
                            .text_size(tokens.body_font_px)
                            .text_color(tokens.ink)
                            .child(summary.clone()),
                    );
            }
            WorkerMail::WorkerFailed { child, reason } => {
                let target = child.clone();
                card = card
                    .child(
                        div()
                            .flex()
                            .flex_row()
                            .flex_wrap()
                            .items_center()
                            .gap(px(6.0))
                            .child(render_badge(seq_label, tokens.muted_ink, tokens))
                            .child(render_badge(
                                "WORKER FAILED".to_owned(),
                                tokens.danger,
                                tokens,
                            ))
                            .child(render_jump_chip(
                                SharedString::from(format!("timeline-worker-jump-{seq}")),
                                SharedString::from(format!("↗ {child}")),
                                tokens,
                                cx.listener(move |_this, _event, _window, cx| {
                                    cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
                                }),
                            )),
                    )
                    .child(
                        div()
                            .font(tokens.prose_font.clone())
                            .text_size(tokens.body_font_px)
                            .text_color(tokens.danger)
                            .child(reason.clone()),
                    );
            }
            WorkerMail::DecisionGateRequested {
                child,
                gate_id,
                question,
            } => {
                let target = child.clone();
                card = card
                    .child(
                        div()
                            .flex()
                            .flex_row()
                            .flex_wrap()
                            .items_center()
                            .gap(px(6.0))
                            .child(render_badge(seq_label, tokens.muted_ink, tokens))
                            .child(render_badge(
                                format!("CHILD GATE {gate_id}"),
                                tokens.warning,
                                tokens,
                            ))
                            .child(render_jump_chip(
                                SharedString::from(format!("timeline-worker-jump-{seq}")),
                                SharedString::from(format!("↗ {child}")),
                                tokens,
                                cx.listener(move |_this, _event, _window, cx| {
                                    cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
                                }),
                            )),
                    )
                    .child(
                        div()
                            .font(tokens.prose_font.clone())
                            .text_size(tokens.body_font_px)
                            .text_color(tokens.ink)
                            .child(question.clone()),
                    );
            }
        }
        card
    }

    fn render_composer(
        &self,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let mut footer = div()
            .flex()
            .flex_col()
            .gap(px(6.0))
            .px(px(14.0))
            .py(px(10.0))
            .bg(tokens.surface_1)
            .border_t(tokens.hairline_width)
            .border_color(tokens.hairline);

        if let Some(query) = extract_active_at_query(&self.composer_text) {
            let candidates = resolve_at_query(query, &self.catalog);
            if !candidates.is_empty() {
                let mut popup = div()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .gap(px(4.0))
                    .p(px(6.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.surface_2)
                    .border_1()
                    .border_color(tokens.focus_border);
                for candidate in candidates.into_iter().take(6) {
                    let id = SharedString::from(format!(
                        "timeline-mention-{}",
                        candidate.thread_ref
                    ));
                    let label = format!(
                        "{} ({})",
                        candidate.handle, candidate.thread_ref.environment_id
                    );
                    let picked = candidate.clone();
                    popup = popup.child(render_action_button(
                        id,
                        SharedString::from(label),
                        false,
                        tokens,
                        cx.listener(move |this, _event, _window, cx| {
                            this.attach_mention(picked.clone());
                            cx.emit(TimelineViewEvent::MentionSelected(picked.clone()));
                            cx.notify();
                        }),
                    ));
                }
                footer = footer.child(popup);
            }
        }

        if !self.attached_mentions.is_empty() {
            let mut chip_row = div().flex().flex_row().flex_wrap().gap(px(4.0));
            for chip in &self.attached_mentions {
                let label = match chip.diff_stats {
                    Some((add, rem)) => format!(
                        "{} · {} (+{add} -{rem})",
                        chip.handle, chip.thread_ref.environment_id
                    ),
                    None => format!("{} · {}", chip.handle, chip.thread_ref.environment_id),
                };
                chip_row = chip_row.child(render_badge(label, tokens.info, tokens));
            }
            footer = footer.child(chip_row);
        }

        let prompt_text = self.composer_text.clone();
        let prompt_mentions = self.attached_mentions.clone();
        let input_bar = div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(10.0))
            .py(px(8.0))
            .rounded(tokens.corner_radius)
            .bg(tokens.canvas)
            .border_1()
            .border_color(tokens.hairline)
            .child(
                div()
                    .truncate()
                    .font(tokens.chrome_font.clone())
                    .text_size(tokens.body_font_px)
                    .text_color(if self.composer_text.is_empty() {
                        tokens.muted_ink
                    } else {
                        tokens.ink
                    })
                    .child(if self.composer_text.is_empty() {
                        "Type prompt, @thread/@bot, or /approve /deny /stop /status".to_owned()
                    } else {
                        self.composer_text.clone()
                    }),
            )
            .child(render_action_button(
                SharedString::from("timeline-composer-send"),
                SharedString::from("Send"),
                true,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SendPrompt {
                            text: prompt_text.clone(),
                            mentions: prompt_mentions.clone(),
                        },
                    ));
                }),
            ));

        footer
            .child(input_bar)
            .child(
                div()
                    .font(tokens.chrome_font.clone())
                    .text_size(tokens.badge_font_px)
                    .text_color(tokens.muted_ink)
                    .child(COMPOSER_SHORTCUT_HINT),
            )
    }
}

impl Render for TimelineView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let tokens = self.chrome_tokens();
        let mut root = div()
            .flex()
            .flex_col()
            .flex_1()
            .min_w_0()
            .h_full()
            .bg(tokens.canvas)
            .text_color(tokens.ink)
            .child(self.render_header(&tokens, cx));

        if let Some(notice) = self.controller.active_notice() {
            root = root.child(self.render_notice_strip(notice, &tokens, cx));
        }

        let mut scroll_body = div()
            .id("timeline-scroll-body")
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .gap(px(8.0))
            .p(px(14.0));

        for event in self.controller.events() {
            scroll_body = scroll_body.child(self.render_event_card(event, &tokens, cx));
        }

        root.child(scroll_body).child(self.render_composer(&tokens, cx))
    }
}

fn render_badge(label: String, fg: Rgba, tokens: &TimelineChromeTokens) -> impl IntoElement {
    div()
        .flex_shrink_0()
        .px(px(6.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.hairline)
        .font(tokens.tabular_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(fg)
        .child(label)
}

fn render_audit_row(
    seq_label: String,
    text: String,
    tokens: &TimelineChromeTokens,
) -> impl IntoElement {
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(6.0))
        .font(tokens.tabular_font.clone())
        .text_size(tokens.meta_font_px)
        .text_color(tokens.muted_ink)
        .child(render_badge(seq_label, tokens.muted_ink, tokens))
        .child(text)
}

fn render_action_button(
    id: SharedString,
    label: SharedString,
    active: bool,
    tokens: &TimelineChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    let bg = if active {
        tokens.primary
    } else {
        tokens.surface_2
    };
    let fg = if active {
        tokens.canvas
    } else {
        tokens.ink
    };
    let border = if active {
        tokens.primary
    } else {
        tokens.hairline
    };
    div()
        .id(id)
        .cursor_pointer()
        .flex_shrink_0()
        .px(px(8.0))
        .py(px(3.0))
        .rounded(tokens.corner_radius)
        .bg(bg)
        .border_1()
        .border_color(border)
        .font(tokens.chrome_bold_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(fg)
        .on_click(on_click)
        .child(label)
}

fn render_jump_chip(
    id: SharedString,
    label: SharedString,
    tokens: &TimelineChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    div()
        .id(id)
        .cursor_pointer()
        .flex_shrink_0()
        .px(px(6.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.focus_border)
        .font(tokens.chrome_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(tokens.info)
        .on_click(on_click)
        .child(label)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use nacson_daemon::{DaemonConfig, DaemonHandle};
    use nacson_proto::{
        DEFAULT_HANDOFF_AT_TOKENS, DispatchId, DriverKind, EnvironmentId, Etag, GlobalThreadRef,
        ProjectId, Provenance, RpcCommand, RpcError, RpcResponse, SeqCursor, ShelfBucket,
        ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEvent, TimelineEventBody,
        TimelinePage, TriggerSource, WorkerMail,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    use crate::client::LocalDaemonClient;
    use crate::theme::{
        CHARCOAL_INK, DARK_CANVAS, FontMode, HAIRLINE_PX, MIN_FONT_PX, OpenCodePlexTheme,
        PAPER_CANVAS, RADIUS_PX, ThemePolarity,
    };

    use super::*;

    #[allow(clippy::too_many_arguments)]
    fn make_summary(
        env: &str,
        id: &str,
        title: &str,
        kind: ThreadKindTag,
        project: Option<&str>,
        bucket: ShelfBucket,
        diff_stats: Option<(u32, u32)>,
        last_seq: u64,
    ) -> ThreadSummary {
        ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::from(env), ThreadId::from(id)),
            title.to_owned(),
            kind,
            project.map(ProjectId::from),
            bucket,
            false,
            false,
            None,
            diff_stats,
            Etag::from_hash_hex(&format!("etag-{last_seq}")),
            SeqCursor(last_seq),
        )
    }

    fn sample_multi_host_summaries() -> Vec<ThreadSummary> {
        vec![
            make_summary(
                "local",
                "bot-poteto",
                "poteto",
                ThreadKindTag::BotSession,
                Some("nac-son"),
                ShelfBucket::Pinned,
                None,
                50,
            ),
            make_summary(
                "zotDebian",
                "th-ssh-lock",
                "feat/ssh-launch-lock",
                ThreadKindTag::WorktreeAgent,
                Some("infra"),
                ShelfBucket::ActiveNeedsAttention,
                Some((42, 7)),
                40,
            ),
            make_summary(
                "alpha-box",
                "room-ops",
                "Ops SSH Room",
                ThreadKindTag::BotGroupRoom,
                Some("infra"),
                ShelfBucket::Working,
                None,
                30,
            ),
            make_summary(
                "zotDebian",
                "th-docs",
                "SSH notes cleanup",
                ThreadKindTag::WorktreeAgent,
                Some("docs"),
                ShelfBucket::Settled,
                Some((10, 2)),
                20,
            ),
            make_summary(
                "local",
                "th-theme",
                "feat/plex-tokens",
                ThreadKindTag::WorktreeAgent,
                Some("nac-son"),
                ShelfBucket::Settled,
                Some((88, 3)),
                10,
            ),
        ]
    }

    async fn spawn_offline_daemon_socket(
        offline_env: EnvironmentId,
    ) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("offline.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let env_for_conn = offline_env.clone();
                tokio::spawn(async move {
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; len];
                    if stream.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let Ok(cmd) = postcard::from_bytes::<RpcCommand>(&body) else {
                        return;
                    };
                    let resp = match cmd {
                        RpcCommand::SubscribeDeltas { .. } => {
                            RpcResponse::Deltas { events: Vec::new() }
                        }
                        _ => RpcResponse::Error(RpcError::EnvironmentOffline {
                            environment_id: env_for_conn,
                        }),
                    };
                    let out = postcard::to_allocvec(&resp).unwrap();
                    let out_len = u32::try_from(out.len()).unwrap().to_be_bytes();
                    let _ = stream.write_all(&out_len).await;
                    let _ = stream.write_all(&out).await;
                    let _ = stream.flush().await;
                    if matches!(cmd, RpcCommand::SubscribeDeltas { .. }) {
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    }
                });
            }
        });
        (dir, sock_path)
    }

    #[tokio::test]
    async fn offline_ssh_write_surfaces_immediate_notice_and_reverts_optimistic_driver_change() {
        let mut ctrl = TimelineController::new_with_offline_host(
            "zotDebian",
            DriverKind::CodexAppServer {
                binary: "codex".into(),
            },
        );
        let err = ctrl
            .submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
                binary: "opencode".into(),
                args: vec!["acp".into()],
            }))
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert_eq!(
            err.offline_environment,
            Some(EnvironmentId::from("zotDebian"))
        );
        assert_eq!(ctrl.active_notice(), Some(&err));
        assert!(matches!(
            ctrl.current_driver(),
            DriverKind::CodexAppServer { .. }
        ));
    }

    #[test]
    fn at_query_resolves_both_bots_and_worktree_threads_across_servers() {
        let summaries = sample_multi_host_summaries();
        let hits = resolve_at_query("ssh", &summaries);
        assert_eq!(hits[0].handle, "@feat/ssh-launch-lock");
        assert_eq!(
            hits[0].thread_ref.environment_id,
            EnvironmentId::from("zotDebian")
        );
        assert!(hits.iter().any(|h| h.kind == ThreadKindTag::BotGroupRoom));

        let with_at = resolve_at_query("@pot", &summaries);
        assert_eq!(with_at.len(), 1);
        assert_eq!(with_at[0].handle, "@poteto");
        assert_eq!(with_at[0].kind, ThreadKindTag::BotSession);
        assert_eq!(with_at[0].thread_ref.environment_id, EnvironmentId::local());

        let all = resolve_at_query("", &summaries);
        assert_eq!(all.len(), summaries.len());
    }

    #[test]
    fn extract_active_at_query_matches_token_boundaries_only() {
        assert_eq!(extract_active_at_query("@ssh"), Some("ssh"));
        assert_eq!(extract_active_at_query("check @feat/ssh"), Some("feat/ssh"));
        assert_eq!(extract_active_at_query("ping @"), Some(""));
        assert_eq!(extract_active_at_query("user@example.com"), None);
        assert_eq!(extract_active_at_query("hello world"), None);
        assert_eq!(extract_active_at_query("done @poteto "), None);
    }

    #[test]
    fn context_chip_serializes_version_1_source_environment_and_records_envelope() {
        let hits = resolve_at_query("ssh", &sample_multi_host_summaries());
        let chip = hits[0]
            .clone()
            .with_active_pr_url(Some("https://github.com/org/repo/pull/42".into()));
        let payload = ThreadReferencePayload::from_candidate(&chip);
        let value = payload.to_json_value();

        assert_eq!(value["version"], 1);
        assert_eq!(value["source"]["environment_id"], "zotDebian");
        assert_eq!(value["records"].as_array().map(Vec::len), Some(1));
        let rec = &value["records"][0];
        assert_eq!(rec["handle"], "@feat/ssh-launch-lock");
        assert_eq!(rec["thread_id"], "th-ssh-lock");
        assert_eq!(rec["title"], "feat/ssh-launch-lock");
        assert_eq!(rec["diff_stats"], serde_json::json!([42, 7]));
        assert_eq!(rec["pr_url"], "https://github.com/org/repo/pull/42");

        let roundtrip: ThreadReferencePayload = serde_json::from_value(value).unwrap();
        assert_eq!(roundtrip, payload);

        let grouped = ThreadReferencePayload::group_by_environment(&[
            hits[0].clone(),
            resolve_at_query("poteto", &sample_multi_host_summaries())[0].clone(),
        ]);
        assert_eq!(grouped.len(), 2);
        assert_eq!(
            grouped[0].source.environment_id,
            EnvironmentId::from("local")
        );
        assert_eq!(
            grouped[1].source.environment_id,
            EnvironmentId::from("zotDebian")
        );
    }

    #[test]
    fn copy_reference_prefers_active_pr_url_and_falls_back_to_handle_and_env_ref() {
        let hits = resolve_at_query("ssh", &sample_multi_host_summaries());
        let without_pr = hits[0].clone();
        assert_eq!(
            copy_thread_reference(&without_pr),
            "@feat/ssh-launch-lock (zotDebian:th-ssh-lock)"
        );

        let with_blank_pr = hits[0].clone().with_active_pr_url(Some("   ".into()));
        assert_eq!(
            copy_thread_reference(&with_blank_pr),
            "@feat/ssh-launch-lock (zotDebian:th-ssh-lock)"
        );

        let with_pr = hits[0]
            .clone()
            .with_active_pr_url(Some("  https://github.com/org/repo/pull/77  ".into()));
        assert_eq!(
            copy_thread_reference(&with_pr),
            "https://github.com/org/repo/pull/77"
        );
    }

    #[test]
    fn parse_composer_input_supports_approve_deny_stop_status_and_prompts() {
        assert_eq!(
            parse_composer_input("/approve"),
            ComposerCommand::Approve {
                gate_id: None,
                answer: None,
            }
        );
        assert_eq!(
            parse_composer_input("/approve gate-9 ship it"),
            ComposerCommand::Approve {
                gate_id: Some("gate-9".into()),
                answer: Some("ship it".into()),
            }
        );
        assert_eq!(
            parse_composer_input("/deny gate-3 needs test"),
            ComposerCommand::Deny {
                gate_id: Some("gate-3".into()),
                reason: Some("needs test".into()),
            }
        );
        assert_eq!(parse_composer_input("  /stop  "), ComposerCommand::Stop);
        assert_eq!(parse_composer_input("/status"), ComposerCommand::Status);
        assert_eq!(
            parse_composer_input("follow up with @poteto"),
            ComposerCommand::Prompt("follow up with @poteto".into())
        );
    }

    #[tokio::test]
    async fn offline_rollback_covers_pins_snooze_settle_gates_prompts_and_vcs_actions() {
        let mut ctrl = TimelineController::new_with_offline_host(
            "zotDebian",
            DriverKind::ClaudeStreamJson {
                binary: "claude".into(),
            },
        );
        let thread_ref = ctrl.thread_ref().clone();
        ctrl.apply_event(TimelineEvent {
            seq: SeqCursor(1),
            thread_ref: thread_ref.clone(),
            timestamp_ms: 100,
            body: TimelineEventBody::GateRequested {
                gate_id: "gate-1".into(),
                question: "Deploy staging?".into(),
            },
        });

        let err = ctrl
            .submit_action(UserThreadAction::SetPinned(true))
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert!(!ctrl.is_pinned());

        let err = ctrl
            .submit_action(UserThreadAction::SetSnoozed(true))
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert!(!ctrl.is_snoozed());

        let err = ctrl.submit_action(UserThreadAction::Settle).await.unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert!(!ctrl.is_settled());

        let err = ctrl
            .submit_action(UserThreadAction::ApproveGate {
                gate_id: "gate-1".into(),
                answer: Some("yes".into()),
            })
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert_eq!(ctrl.latest_pending_gate_id(), Some("gate-1"));

        let err = ctrl
            .submit_action(UserThreadAction::SendPrompt {
                text: "/deny".into(),
                mentions: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert_eq!(ctrl.latest_pending_gate_id(), Some("gate-1"));

        let err = ctrl
            .submit_action(UserThreadAction::SendPrompt {
                text: "/stop".into(),
                mentions: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));

        for vcs_action in [
            UserThreadAction::Commit {
                message: "feat: lock".into(),
            },
            UserThreadAction::Push,
            UserThreadAction::OpenPr {
                title: "Add SSH lock".into(),
            },
        ] {
            let err = ctrl.submit_action(vcs_action).await.unwrap_err();
            assert!(err.message.contains("zotDebian"));
        }

        ctrl.submit_action(UserThreadAction::SendPrompt {
            text: "/status".into(),
            mentions: Vec::new(),
        })
        .await
        .unwrap();
        let status = ctrl.active_notice().unwrap();
        assert_eq!(status.severity, NoticeSeverity::Info);
        assert!(status.message.contains("zotDebian"));
        assert!(status.message.contains("1 pending gate"));
    }

    #[tokio::test]
    async fn live_daemon_client_roundtrips_actions_and_rolls_back_on_environment_offline() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = DaemonConfig {
            state_dir: dir.path().join("state"),
            socket_path: dir.path().join("nacsond.sock"),
            loopback_port: 0,
            environment_id: EnvironmentId::local(),
        };
        let daemon = DaemonHandle::start(cfg.clone()).await.unwrap();
        daemon
            .create_test_thread("th-live", "feat/live")
            .await
            .unwrap();

        let client = LocalDaemonClient::connect(cfg.socket_path.clone())
            .await
            .unwrap();
        let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-live"));
        let page = client.fetch_thread_page(&thread_ref).await.unwrap();

        let mut ctrl = TimelineController::new(
            Arc::clone(&client),
            thread_ref.clone(),
            DriverKind::ClaudeStreamJson {
                binary: "claude".into(),
            },
        );
        ctrl.apply_page(&page);

        let mention = resolve_at_query("ssh", &sample_multi_host_summaries())
            .into_iter()
            .next()
            .unwrap();
        ctrl.submit_action(UserThreadAction::SendPrompt {
            text: "inspect this".into(),
            mentions: vec![mention],
        })
        .await
        .unwrap();
        ctrl.submit_action(UserThreadAction::SetPinned(true))
            .await
            .unwrap();
        assert!(ctrl.is_pinned());
        ctrl.submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
            binary: "opencode".into(),
            args: vec!["acp".into()],
        }))
        .await
        .unwrap();
        assert!(matches!(ctrl.current_driver(), DriverKind::Acp { .. }));

        let updated = client.fetch_thread_page(&thread_ref).await.unwrap();
        assert!(updated.events.iter().any(|e| match &e.body {
            TimelineEventBody::PromptAppended { text, .. } => {
                text.contains("inspect this")
                    && text.contains("\"version\":1")
                    && text.contains("\"environment_id\":\"zotDebian\"")
            }
            _ => false,
        }));
        assert!(updated.events.iter().any(|e| matches!(
            &e.body,
            TimelineEventBody::DriverSwitched {
                driver: DriverKind::Acp { .. }
            }
        )));

        client.shutdown();
        daemon.shutdown().await;

        let (_off_dir, off_sock) =
            spawn_offline_daemon_socket(EnvironmentId::from("zotDebian")).await;
        let offline_client = LocalDaemonClient::connect(off_sock).await.unwrap();
        let mut offline_ctrl = TimelineController::new(
            Arc::clone(&offline_client),
            GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-off")),
            DriverKind::CodexAppServer {
                binary: "codex".into(),
            },
        );
        let err = offline_ctrl
            .submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
                binary: "opencode".into(),
                args: vec!["acp".into()],
            }))
            .await
            .unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert!(matches!(
            offline_ctrl.current_driver(),
            DriverKind::CodexAppServer { .. }
        ));
        offline_client.shutdown();
    }

    #[tokio::test]
    async fn provenance_worker_mail_and_rotation_jump_targets_work() {
        let parent = GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("bot-1"));
        let child = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-child"));
        let successor = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("bot-2"));

        let mut ctrl = TimelineController::new_with_offline_host(
            "local",
            DriverKind::ClaudeStreamJson {
                binary: "claude".into(),
            },
        );
        ctrl.apply_page(&TimelinePage {
            thread_ref: ctrl.thread_ref().clone(),
            events: vec![
                TimelineEvent {
                    seq: SeqCursor(1),
                    thread_ref: ctrl.thread_ref().clone(),
                    timestamp_ms: 1,
                    body: TimelineEventBody::ThreadCreated {
                        title: "bot-session".into(),
                        kind: ThreadKind::BotSession {
                            profile: "poteto".into(),
                            driver: DriverKind::ClaudeStreamJson {
                                binary: "claude".into(),
                            },
                            tokens_used: 42_000,
                            handoff_at_tokens: DEFAULT_HANDOFF_AT_TOKENS,
                        },
                        provenance: Some(Provenance {
                            parent_thread: parent.clone(),
                            trigger_source: TriggerSource::GatewayChannel,
                            root_dispatch_id: DispatchId::from("dp-1"),
                        }),
                    },
                },
                TimelineEvent {
                    seq: SeqCursor(2),
                    thread_ref: ctrl.thread_ref().clone(),
                    timestamp_ms: 2,
                    body: TimelineEventBody::WorkerMailReceived {
                        mail: WorkerMail::WorkerDone {
                            child: child.clone(),
                            diff_added: 12,
                            diff_removed: 3,
                            summary: "done".into(),
                        },
                    },
                },
                TimelineEvent {
                    seq: SeqCursor(3),
                    thread_ref: ctrl.thread_ref().clone(),
                    timestamp_ms: 3,
                    body: TimelineEventBody::ThreadRotated {
                        successor: successor.clone(),
                    },
                },
            ],
            next_before_seq: None,
            history_etag: Etag::from_hash_hex("abc"),
        });

        assert_eq!(ctrl.provenance().map(|p| &p.parent_thread), Some(&parent));
        assert_eq!(
            ctrl.token_progress(),
            Some((42_000, DEFAULT_HANDOFF_AT_TOKENS))
        );
        assert_eq!(
            format_token_progress(42_000, DEFAULT_HANDOFF_AT_TOKENS),
            "42,000 / 120,000 tok"
        );

        ctrl.submit_action(UserThreadAction::JumpToThread(parent.clone()))
            .await
            .unwrap();
        assert_eq!(ctrl.last_jump_target(), Some(&parent));
        ctrl.submit_action(UserThreadAction::JumpToThread(child.clone()))
            .await
            .unwrap();
        assert_eq!(ctrl.last_jump_target(), Some(&child));
        ctrl.submit_action(UserThreadAction::JumpToThread(successor.clone()))
            .await
            .unwrap();
        assert_eq!(ctrl.last_jump_target(), Some(&successor));
    }

    #[test]
    fn prose_callout_split_and_typography_tokens_match_plex_series_and_mono_mode() {
        let segments = split_prose_and_callouts(
            "Opening summary.\n> Rule one from SOUL.md\n> Rule two\nClosing note.",
        );
        assert_eq!(
            segments,
            vec![
                TextSegment::Prose("Opening summary.".into()),
                TextSegment::Callout("Rule one from SOUL.md\nRule two".into()),
                TextSegment::Prose("Closing note.".into()),
            ]
        );

        let series = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        let tokens = TimelineChromeTokens::from_theme(series);
        assert_eq!(tokens.canvas, gpui::rgb(PAPER_CANVAS));
        assert_eq!(tokens.ink, gpui::rgb(CHARCOAL_INK));
        assert_eq!(tokens.corner_radius, gpui::px(RADIUS_PX));
        assert_eq!(tokens.hairline_width, gpui::px(HAIRLINE_PX));
        assert_eq!(tokens.chrome_font.family.as_ref(), "IBM Plex Mono");
        assert_eq!(tokens.prose_font.family.as_ref(), "IBM Plex Sans");
        assert_eq!(tokens.callout_font.family.as_ref(), "IBM Plex Serif");
        assert!(
            tokens
                .tabular_font
                .features
                .tag_value_list()
                .iter()
                .any(|(tag, val)| tag == "tnum" && *val == 1)
        );
        assert!(f32::from(tokens.header_font_px) >= MIN_FONT_PX);
        assert!(f32::from(tokens.body_font_px) >= MIN_FONT_PX);
        assert!(f32::from(tokens.callout_font_px) >= MIN_FONT_PX);
        assert!(f32::from(tokens.meta_font_px) >= MIN_FONT_PX);
        assert!(f32::from(tokens.badge_font_px) >= MIN_FONT_PX);

        let mono = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
        let mono_tokens = TimelineChromeTokens::from_theme(mono);
        assert_eq!(mono_tokens.canvas, gpui::rgb(DARK_CANVAS));
        assert_eq!(mono_tokens.prose_font.family.as_ref(), "IBM Plex Mono");
        assert_eq!(mono_tokens.callout_font.family.as_ref(), "IBM Plex Mono");
    }
}
