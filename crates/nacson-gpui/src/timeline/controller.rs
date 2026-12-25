use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, Provenance, RpcCommand, RpcError, RpcResponse,
    RunId, ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, TimelineEvent, TimelineEventBody,
    TimelinePage, TriggerSource,
};

use crate::client::LocalDaemonClient;
use crate::sidebar::kind_badge;

use super::mentions::{
    ComposerCommand, MentionCandidate, compose_prompt_with_mentions, format_token_progress,
    normalize_handle_body, parse_composer_input,
};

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
    StopRun,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DriverFamily {
    Claude,
    Acp,
    Codex,
}

impl DriverFamily {
    pub const ALL: [Self; 3] = [Self::Claude, Self::Acp, Self::Codex];

    pub fn of(driver: &DriverKind) -> Self {
        match driver {
            DriverKind::ClaudeStreamJson { .. } => Self::Claude,
            DriverKind::Acp { .. } => Self::Acp,
            DriverKind::CodexAppServer { .. } => Self::Codex,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Claude => "Claude",
            Self::Acp => "ACP",
            Self::Codex => "Codex",
        }
    }

    fn default_driver(self) -> DriverKind {
        match self {
            Self::Claude => DriverKind::ClaudeStreamJson {
                binary: "claude".to_owned(),
            },
            Self::Acp => DriverKind::Acp {
                binary: "opencode".to_owned(),
                args: vec!["acp".to_owned()],
            },
            Self::Codex => DriverKind::CodexAppServer {
                binary: "codex".to_owned(),
            },
        }
    }
}

pub(crate) fn driver_label(driver: &DriverKind) -> &'static str {
    DriverFamily::of(driver).label()
}

fn driver_from_thread_kind(kind: &ThreadKind) -> Option<&DriverKind> {
    match kind {
        ThreadKind::WorktreeAgent { driver, .. } | ThreadKind::BotSession { driver, .. } => {
            Some(driver)
        }
        ThreadKind::BotGroupRoom { .. } => None,
    }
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

struct TimelineBaseState {
    title: String,
    thread_kind: Option<ThreadKind>,
    provenance: Option<Provenance>,
    driver: DriverKind,
    active_run: Option<RunId>,
    pinned: bool,
    snoozed: bool,
    settled: bool,
    active_pr_url: Option<String>,
}

struct SeqOrderedEvents(Vec<TimelineEvent>);

impl SeqOrderedEvents {
    const fn new() -> Self {
        Self(Vec::new())
    }

    fn insert_dedup(&mut self, event: TimelineEvent) -> bool {
        let Err(insert_idx) = self
            .0
            .binary_search_by_key(&event.seq, |existing| existing.seq)
        else {
            return false;
        };
        self.0.insert(insert_idx, event);
        true
    }

    fn as_slice(&self) -> &[TimelineEvent] {
        &self.0
    }

    fn iter_ascending(&self) -> std::slice::Iter<'_, TimelineEvent> {
        self.0.iter()
    }
}

pub struct TimelineController {
    transport: TimelineTransport,
    thread_ref: GlobalThreadRef,
    base: TimelineBaseState,
    title: String,
    thread_kind: Option<ThreadKind>,
    provenance: Option<Provenance>,
    current_driver: DriverKind,
    driver_profiles: BTreeMap<DriverFamily, DriverKind>,
    active_run: Option<RunId>,
    events: SeqOrderedEvents,
    resolved_gates: BTreeMap<String, GateResolution>,
    tokens_used_override: Option<u64>,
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
        Self::build(TimelineTransport::Daemon(client), thread_ref, driver)
    }

    pub fn new_with_offline_host(host: impl Into<EnvironmentId>, driver: DriverKind) -> Self {
        let env: EnvironmentId = host.into();
        let thread_ref = GlobalThreadRef::new(env.clone(), ThreadId::from("offline-thread"));
        Self::build(TimelineTransport::Offline(env), thread_ref, driver)
    }

    fn build(
        transport: TimelineTransport,
        thread_ref: GlobalThreadRef,
        driver: DriverKind,
    ) -> Self {
        let title = thread_ref.thread_id.as_str().to_owned();
        let mut driver_profiles = BTreeMap::new();
        driver_profiles.insert(DriverFamily::of(&driver), driver.clone());
        let base = TimelineBaseState {
            title: title.clone(),
            thread_kind: None,
            provenance: None,
            driver: driver.clone(),
            active_run: None,
            pinned: false,
            snoozed: false,
            settled: false,
            active_pr_url: None,
        };
        Self {
            transport,
            thread_ref,
            base,
            title,
            thread_kind: None,
            provenance: None,
            current_driver: driver,
            driver_profiles,
            active_run: None,
            events: SeqOrderedEvents::new(),
            resolved_gates: BTreeMap::new(),
            tokens_used_override: None,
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
        self.base.title = title;
        self.recompute_derived_state();
    }

    pub fn thread_kind(&self) -> Option<&ThreadKind> {
        self.thread_kind.as_ref()
    }

    pub fn set_thread_kind(&mut self, kind: ThreadKind) {
        if let Some(driver) = driver_from_thread_kind(&kind) {
            self.base.driver = driver.clone();
            self.remember_driver_profile(driver);
        }
        self.base.thread_kind = Some(kind);
        self.recompute_derived_state();
    }

    pub fn provenance(&self) -> Option<&Provenance> {
        self.provenance.as_ref()
    }

    pub fn current_driver(&self) -> &DriverKind {
        &self.current_driver
    }

    pub fn driver_for_family(&self, family: DriverFamily) -> DriverKind {
        if DriverFamily::of(&self.current_driver) == family {
            return self.current_driver.clone();
        }
        self.driver_profiles
            .get(&family)
            .cloned()
            .unwrap_or_else(|| family.default_driver())
    }

    pub fn active_run(&self) -> Option<&RunId> {
        self.active_run.as_ref()
    }

    pub fn events(&self) -> &[TimelineEvent] {
        self.events.as_slice()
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
        self.base.active_pr_url = url;
        self.recompute_derived_state();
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
        for event in self.events.iter_ascending() {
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
            }) => Some((self.tokens_used_override.unwrap_or(*tokens_used), *handoff_at_tokens)),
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
        let mut changed = false;
        for event in &page.events {
            if event.thread_ref != self.thread_ref {
                continue;
            }
            if self.events.insert_dedup(event.clone()) {
                changed = true;
            }
        }
        if changed {
            self.recompute_derived_state();
        }
    }

    pub fn apply_event(&mut self, event: TimelineEvent) {
        if event.thread_ref != self.thread_ref {
            return;
        }
        if self.events.insert_dedup(event) {
            self.recompute_derived_state();
        }
    }

    fn remember_driver_profile(&mut self, driver: &DriverKind) {
        self.driver_profiles
            .insert(DriverFamily::of(driver), driver.clone());
    }

    fn recompute_derived_state(&mut self) {
        let mut title = self.base.title.clone();
        let mut thread_kind = self.base.thread_kind.clone();
        let mut provenance = self.base.provenance.clone();
        let mut current_driver = self.base.driver.clone();
        let mut active_run = self.base.active_run.clone();
        let mut resolved_gates = BTreeMap::new();
        let mut tokens_used_override = None;
        let mut pinned = self.base.pinned;
        let mut snoozed = self.base.snoozed;
        let mut settled = self.base.settled;
        let mut active_pr_url = self.base.active_pr_url.clone();

        self.driver_profiles
            .insert(DriverFamily::of(&current_driver), current_driver.clone());

        for event in self.events.iter_ascending() {
            match &event.body {
                TimelineEventBody::ThreadCreated {
                    title: created_title,
                    kind,
                    provenance: created_prov,
                } => {
                    title = created_title.clone();
                    thread_kind = Some(kind.clone());
                    provenance = created_prov.clone();
                    if let Some(driver) = driver_from_thread_kind(kind) {
                        current_driver = driver.clone();
                        self.driver_profiles
                            .insert(DriverFamily::of(driver), driver.clone());
                    }
                }
                TimelineEventBody::ActiveRunChanged { run_id } => {
                    active_run = run_id.clone();
                }
                TimelineEventBody::GateResolved {
                    gate_id,
                    approved,
                    answer,
                } => {
                    resolved_gates.insert(
                        gate_id.clone(),
                        GateResolution {
                            approved: *approved,
                            answer: answer.clone(),
                        },
                    );
                }
                TimelineEventBody::TokenUsageRecorded { tokens_used } => {
                    tokens_used_override = Some(*tokens_used);
                    if let Some(ThreadKind::BotSession {
                        tokens_used: stored,
                        ..
                    }) = &mut thread_kind
                    {
                        *stored = *tokens_used;
                    }
                }
                TimelineEventBody::PinnedChanged { pinned: next } => {
                    pinned = *next;
                }
                TimelineEventBody::SnoozedChanged { snoozed: next } => {
                    snoozed = *next;
                }
                TimelineEventBody::Settled => {
                    settled = true;
                }
                TimelineEventBody::BucketChanged { bucket } => {
                    settled = *bucket == ShelfBucket::Settled;
                }
                TimelineEventBody::DriverSwitched { driver } => {
                    current_driver = driver.clone();
                    self.driver_profiles
                        .insert(DriverFamily::of(driver), driver.clone());
                    if let Some(ThreadKind::WorktreeAgent { driver: stored, .. })
                    | Some(ThreadKind::BotSession { driver: stored, .. }) = &mut thread_kind
                    {
                        *stored = driver.clone();
                    }
                }
                TimelineEventBody::PullRequestLinked { pr_url } => {
                    active_pr_url = Some(pr_url.clone());
                }
                TimelineEventBody::PromptAppended { .. }
                | TimelineEventBody::AssistantDelta { .. }
                | TimelineEventBody::GateRequested { .. }
                | TimelineEventBody::WorkerMailReceived { .. }
                | TimelineEventBody::ThreadRotated { .. } => {}
            }
        }

        self.title = title;
        self.thread_kind = thread_kind;
        self.provenance = provenance;
        self.current_driver = current_driver;
        self.active_run = active_run;
        self.resolved_gates = resolved_gates;
        self.tokens_used_override = tokens_used_override;
        self.pinned = pinned;
        self.snoozed = snoozed;
        self.settled = settled;
        self.active_pr_url = active_pr_url;
    }

    pub async fn submit_action(&mut self, action: UserThreadAction) -> Result<(), UiNotice> {
        match action {
            UserThreadAction::SendPrompt { text, mentions } => {
                self.submit_composer(text, mentions).await
            }
            UserThreadAction::StopRun => self.stop_run().await,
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
            UserThreadAction::Commit { message } => self.commit_worktree(message).await,
            UserThreadAction::Push => self.push_worktree("origin".to_owned()).await,
            UserThreadAction::OpenPr { title } => self.open_worktree_pr(title).await,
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
            ComposerCommand::Stop => self.stop_run().await,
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
        self.send_checked(&env, cmd).await.map(|_| ())
    }

    async fn stop_run(&mut self) -> Result<(), UiNotice> {
        let prev_run = self.active_run.take();
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::StopThreadRun {
            thread_ref: self.thread_ref.clone(),
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.active_run = prev_run;
            return Err(notice);
        }
        Ok(())
    }

    async fn commit_worktree(&mut self, message: String) -> Result<(), UiNotice> {
        let trimmed = message.trim();
        if trimmed.is_empty() {
            let notice = UiNotice::warning("Commit message must not be empty.");
            self.active_notice = Some(notice.clone());
            return Err(notice);
        }
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::CommitWorktree {
            thread_ref: self.thread_ref.clone(),
            message: trimmed.to_owned(),
        };
        match self.send_checked(&env, cmd).await? {
            RpcResponse::CommitCreated { commit_oid } => {
                let short = &commit_oid[..commit_oid.len().min(7)];
                self.active_notice = Some(UiNotice::info(format!("Committed {short}.")));
                Ok(())
            }
            other => Err(self.record_unexpected_response(other)),
        }
    }

    async fn push_worktree(&mut self, remote: String) -> Result<(), UiNotice> {
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::PushWorktree {
            thread_ref: self.thread_ref.clone(),
            remote,
        };
        match self.send_checked(&env, cmd).await? {
            RpcResponse::BranchPushed { remote, branch } => {
                self.active_notice =
                    Some(UiNotice::info(format!("Pushed {branch} to {remote}.")));
                Ok(())
            }
            other => Err(self.record_unexpected_response(other)),
        }
    }

    async fn open_worktree_pr(&mut self, title: String) -> Result<(), UiNotice> {
        let trimmed = title.trim();
        if trimmed.is_empty() {
            let notice = UiNotice::warning("PR title must not be empty.");
            self.active_notice = Some(notice.clone());
            return Err(notice);
        }
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::OpenWorktreePr {
            thread_ref: self.thread_ref.clone(),
            title: trimmed.to_owned(),
            body: String::new(),
            base: None,
        };
        match self.send_checked(&env, cmd).await? {
            RpcResponse::PullRequestOpened { pr_url } => {
                self.base.active_pr_url = Some(pr_url.clone());
                self.active_pr_url = Some(pr_url.clone());
                self.active_notice = Some(UiNotice::info(format!("Opened PR {pr_url}.")));
                Ok(())
            }
            other => Err(self.record_unexpected_response(other)),
        }
    }

    fn record_unexpected_response(&mut self, other: RpcResponse) -> UiNotice {
        let notice = UiNotice::error(format!("Unexpected response: {other:?}"));
        self.active_notice = Some(notice.clone());
        notice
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
        let family = DriverFamily::of(&next);
        let prev_driver = std::mem::replace(&mut self.current_driver, next.clone());
        let prev_profile = self.driver_profiles.insert(family, next.clone());
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::SwitchThreadDriver {
            thread_ref: self.thread_ref.clone(),
            driver: next,
        };
        if let Err(notice) = self.send_checked(&env, cmd).await {
            self.current_driver = prev_driver;
            match prev_profile {
                Some(old) => {
                    self.driver_profiles.insert(family, old);
                }
                None => {
                    self.driver_profiles.remove(&family);
                }
            }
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

    async fn send_checked(
        &mut self,
        env: &EnvironmentId,
        cmd: RpcCommand,
    ) -> Result<RpcResponse, UiNotice> {
        match self.transport.send(env, cmd).await {
            Ok(resp) => {
                self.active_notice = None;
                Ok(resp)
            }
            Err(err) => {
                let notice = UiNotice::from_rpc_error(err);
                self.active_notice = Some(notice.clone());
                Err(notice)
            }
        }
    }
}
