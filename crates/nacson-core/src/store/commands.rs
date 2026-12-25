use std::collections::HashMap;

use nacson_proto::{
    DispatchId, DriverKind, EnvironmentId, GlobalThreadRef, Provenance, RunId, SeqCursor,
    ShelfBucket, ThreadId, ThreadKind, TimelineEvent, TimelineEventBody, TriggerSource, WorkerMail,
};
use rusqlite::Transaction;

use super::{CatalogState, CoreError, ThreadRecord, resolve_mentions_in_index, sql};

pub(super) struct ApplyCtx<'a> {
    pub(super) tx: &'a Transaction<'a>,
    pub(super) env_id: &'a EnvironmentId,
    pub(super) threads: &'a HashMap<ThreadId, ThreadRecord>,
    pub(super) pending_events: Vec<TimelineEvent>,
    pub(super) updated_threads: Vec<ThreadRecord>,
    pub(super) touched_pages: Vec<ThreadId>,
}

impl<'a> ApplyCtx<'a> {
    pub(super) fn new(
        tx: &'a Transaction<'a>,
        env_id: &'a EnvironmentId,
        threads: &'a HashMap<ThreadId, ThreadRecord>,
    ) -> Self {
        Self {
            tx,
            env_id,
            threads,
            pending_events: Vec::new(),
            updated_threads: Vec::new(),
            touched_pages: Vec::new(),
        }
    }

    fn append(
        &mut self,
        thread_id: &ThreadId,
        body: TimelineEventBody,
    ) -> Result<SeqCursor, CoreError> {
        sql::append_event(
            self.tx,
            self.env_id,
            thread_id,
            body,
            &mut self.pending_events,
        )
    }

    fn finalize_thread_update(
        &mut self,
        mut rec: ThreadRecord,
        prev_bucket: ShelfBucket,
        mut last_seq: SeqCursor,
    ) -> Result<SeqCursor, CoreError> {
        let new_bucket = rec.bucket();
        if new_bucket != prev_bucket {
            last_seq = self.append(
                &rec.thread_id,
                TimelineEventBody::BucketChanged { bucket: new_bucket },
            )?;
        }
        rec.last_seq = last_seq;
        sql::update_thread(self.tx, &rec)?;
        self.touched_pages.push(rec.thread_id.clone());
        self.updated_threads.push(rec);
        Ok(last_seq)
    }

    fn emit_and_finalize(
        &mut self,
        rec: ThreadRecord,
        prev_bucket: ShelfBucket,
        body: TimelineEventBody,
    ) -> Result<SeqCursor, CoreError> {
        let seq = self.append(&rec.thread_id, body)?;
        self.finalize_thread_update(rec, prev_bucket, seq)
    }

    fn record_mail_target(
        &mut self,
        mut target_rec: ThreadRecord,
        mail: WorkerMail,
    ) -> Result<SeqCursor, CoreError> {
        let target_id = target_rec.thread_id.clone();
        target_rec.mail_count += 1;
        let mail_seq = self.append(&target_id, TimelineEventBody::WorkerMailReceived { mail })?;
        target_rec.last_seq = mail_seq;
        sql::update_thread(self.tx, &target_rec)?;
        self.touched_pages.push(target_id);
        self.updated_threads.push(target_rec);
        Ok(mail_seq)
    }
}

pub(super) fn apply_create_thread(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    title: String,
    kind: ThreadKind,
    provenance: Option<Provenance>,
    pinned: bool,
) -> Result<SeqCursor, CoreError> {
    if ctx.threads.contains_key(&thread_id) {
        return Err(CoreError::ThreadAlreadyExists(thread_id));
    }
    let mut rec = ThreadRecord::new(
        thread_id,
        title.clone(),
        kind.clone(),
        provenance.clone(),
        pinned,
    );
    sql::insert_thread(ctx.tx, &rec)?;
    let seq = ctx.append(
        &rec.thread_id,
        TimelineEventBody::ThreadCreated {
            title,
            kind,
            provenance,
        },
    )?;
    rec.last_seq = seq;
    sql::update_thread(ctx.tx, &rec)?;
    ctx.touched_pages.push(rec.thread_id.clone());
    ctx.updated_threads.push(rec);
    Ok(seq)
}

pub(super) fn apply_append_prompt(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    text: String,
    trigger_source: TriggerSource,
    mention_snapshot: Option<&CatalogState>,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    let resolved = mention_snapshot
        .map(|state| resolve_mentions_in_index(&text, &state.mention_index))
        .unwrap_or_default();

    let prompt_seq = ctx.append(
        &thread_id,
        TimelineEventBody::PromptAppended {
            text,
            trigger_source,
        },
    )?;
    if !resolved.is_empty() {
        sql::insert_prompt_mentions(ctx.tx, prompt_seq, &resolved)?;
    }

    rec.unread_result = false;
    rec.failed = false;
    ctx.finalize_thread_update(rec, prev_bucket, prompt_seq)
}

pub(super) fn apply_set_active_run(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    run_id: Option<RunId>,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    rec.active_run_id = run_id.clone();
    if run_id.is_some() {
        rec.settled = false;
        rec.snoozed = false;
        rec.unread_result = false;
        rec.failed = false;
    }
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::ActiveRunChanged { run_id },
    )
}

pub(super) fn apply_request_gate(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    gate_id: String,
    question: String,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    rec.open_gates.insert(gate_id.clone(), question.clone());
    rec.settled = false;
    sql::upsert_gate(ctx.tx, &thread_id, &gate_id, &question)?;
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::GateRequested { gate_id, question },
    )
}

pub(super) fn apply_resolve_gate(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    gate_id: String,
    approved: bool,
    answer: Option<String>,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    if rec.open_gates.remove(&gate_id).is_none() {
        return Err(CoreError::GateNotFound { thread_id, gate_id });
    }
    let prev_bucket = rec.bucket_with_gate_count(rec.open_gates.len() + 1);
    sql::delete_gate(ctx.tx, &thread_id, &gate_id)?;
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::GateResolved {
            gate_id,
            approved,
            answer,
        },
    )
}

pub(super) fn apply_deliver_worker_mail(
    ctx: &mut ApplyCtx<'_>,
    mail: WorkerMail,
) -> Result<SeqCursor, CoreError> {
    let child_ref = mail_child(&mail);
    if &child_ref.environment_id != ctx.env_id {
        return Err(CoreError::ThreadNotFound(child_ref.thread_id.clone()));
    }
    let child_id = child_ref.thread_id.clone();
    let mut child_rec = get_thread_cloned(ctx.threads, &child_id)?;
    let prev_bucket = child_rec.bucket();
    let had_active_run = child_rec.active_run_id.is_some();
    let mut last_seq = None;

    match &mail {
        WorkerMail::WorkerDone {
            diff_added,
            diff_removed,
            ..
        } => {
            child_rec.active_run_id = None;
            child_rec.unread_result = true;
            child_rec.failed = false;
            child_rec.settled = false;
            child_rec.diff_added = Some(*diff_added);
            child_rec.diff_removed = Some(*diff_removed);
        }
        WorkerMail::WorkerFailed { .. } => {
            child_rec.active_run_id = None;
            child_rec.failed = true;
            child_rec.unread_result = true;
            child_rec.settled = false;
        }
        WorkerMail::DecisionGateRequested {
            gate_id, question, ..
        } => {
            child_rec
                .open_gates
                .insert(gate_id.clone(), question.clone());
            child_rec.settled = false;
            sql::upsert_gate(ctx.tx, &child_id, gate_id, question)?;
            last_seq = Some(ctx.append(
                &child_id,
                TimelineEventBody::GateRequested {
                    gate_id: gate_id.clone(),
                    question: question.clone(),
                },
            )?);
        }
    }

    if had_active_run && child_rec.active_run_id.is_none() {
        last_seq =
            Some(ctx.append(&child_id, TimelineEventBody::ActiveRunChanged { run_id: None })?);
    }
    let new_bucket = child_rec.bucket();
    if new_bucket != prev_bucket {
        last_seq = Some(ctx.append(
            &child_id,
            TimelineEventBody::BucketChanged { bucket: new_bucket },
        )?);
    }

    let local_parent_id = child_rec
        .provenance
        .as_ref()
        .filter(|p| &p.parent_thread.environment_id == ctx.env_id)
        .map(|p| p.parent_thread.thread_id.clone())
        .filter(|pid| ctx.threads.contains_key(pid));

    let target_rec = match local_parent_id {
        Some(parent_id) if parent_id != child_id => {
            if let Some(seq) = last_seq {
                child_rec.last_seq = seq;
                ctx.touched_pages.push(child_id);
            }
            sql::update_thread(ctx.tx, &child_rec)?;
            ctx.updated_threads.push(child_rec);
            get_thread_cloned(ctx.threads, &parent_id)?
        }
        _ => child_rec,
    };

    ctx.record_mail_target(target_rec, mail)
}

pub(super) fn apply_record_token_usage(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    tokens_used: u64,
) -> Result<SeqCursor, CoreError> {
    let mut old_rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let (profile, driver, handoff_at_tokens) = match &mut old_rec.kind {
        ThreadKind::BotSession {
            profile,
            driver,
            tokens_used: stored_tokens,
            handoff_at_tokens,
        } => {
            *stored_tokens = tokens_used;
            (profile.clone(), driver.clone(), *handoff_at_tokens)
        }
        ThreadKind::WorktreeAgent { .. } | ThreadKind::BotGroupRoom { .. } => {
            return Err(CoreError::InvalidState(format!(
                "thread {thread_id} is not a BotSession"
            )));
        }
    };

    let usage_seq = ctx.append(
        &thread_id,
        TimelineEventBody::TokenUsageRecorded { tokens_used },
    )?;
    old_rec.last_seq = usage_seq;

    if tokens_used >= handoff_at_tokens && !old_rec.settled {
        return rotate_bot_session(ctx, old_rec, profile, driver, handoff_at_tokens, usage_seq);
    }
    sql::update_thread(ctx.tx, &old_rec)?;
    ctx.touched_pages.push(thread_id);
    ctx.updated_threads.push(old_rec);
    Ok(usage_seq)
}

fn rotate_bot_session(
    ctx: &mut ApplyCtx<'_>,
    mut old_rec: ThreadRecord,
    profile: String,
    driver: DriverKind,
    handoff_at_tokens: u64,
    usage_seq: SeqCursor,
) -> Result<SeqCursor, CoreError> {
    let thread_id = old_rec.thread_id.clone();
    let successor_id = next_successor_id(ctx.threads, &profile, usage_seq);
    let old_global = GlobalThreadRef::new(ctx.env_id.clone(), thread_id.clone());
    let succ_global = GlobalThreadRef::new(ctx.env_id.clone(), successor_id.clone());
    let was_pinned = old_rec.pinned;
    let prev_bucket = old_rec.bucket();

    let mut active_children: Vec<ThreadRecord> = ctx
        .threads
        .values()
        .filter(|rec| {
            rec.thread_id != thread_id
                && !rec.settled
                && rec
                    .provenance
                    .as_ref()
                    .is_some_and(|p| p.parent_thread == old_global)
        })
        .cloned()
        .collect();
    active_children.sort_by(|a, b| a.thread_id.cmp(&b.thread_id));

    let had_active_run = old_rec.active_run_id.take().is_some();
    let was_snoozed = std::mem::replace(&mut old_rec.snoozed, false);
    let cleared_gates: Vec<String> = std::mem::take(&mut old_rec.open_gates).into_keys().collect();
    old_rec.settled = true;
    old_rec.pinned = false;
    old_rec.unread_result = false;
    old_rec.failed = false;
    sql::delete_all_gates(ctx.tx, &thread_id)?;

    ctx.append(
        &thread_id,
        TimelineEventBody::ThreadRotated {
            successor: succ_global.clone(),
        },
    )?;
    if was_pinned {
        ctx.append(
            &thread_id,
            TimelineEventBody::PinnedChanged { pinned: false },
        )?;
    }
    if had_active_run {
        ctx.append(
            &thread_id,
            TimelineEventBody::ActiveRunChanged { run_id: None },
        )?;
    }
    if was_snoozed {
        ctx.append(
            &thread_id,
            TimelineEventBody::SnoozedChanged { snoozed: false },
        )?;
    }
    for gate_id in cleared_gates {
        ctx.append(
            &thread_id,
            TimelineEventBody::GateResolved {
                gate_id,
                approved: false,
                answer: None,
            },
        )?;
    }
    let new_bucket = old_rec.bucket();
    if new_bucket != prev_bucket {
        ctx.append(
            &thread_id,
            TimelineEventBody::BucketChanged { bucket: new_bucket },
        )?;
    }
    let old_last = ctx.append(&thread_id, TimelineEventBody::Settled)?;
    old_rec.last_seq = old_last;
    sql::update_thread(ctx.tx, &old_rec)?;

    let succ_kind = ThreadKind::BotSession {
        profile,
        driver,
        tokens_used: 0,
        handoff_at_tokens,
    };
    let succ_prov = Some(Provenance {
        parent_thread: old_global,
        trigger_source: TriggerSource::Handoff,
        root_dispatch_id: DispatchId::from(format!("handoff-{}", usage_seq.0)),
    });
    let mut succ_rec = ThreadRecord::new(
        successor_id.clone(),
        old_rec.title.clone(),
        succ_kind.clone(),
        succ_prov.clone(),
        was_pinned,
    );
    sql::insert_thread(ctx.tx, &succ_rec)?;
    ctx.append(
        &successor_id,
        TimelineEventBody::ThreadCreated {
            title: succ_rec.title.clone(),
            kind: succ_kind,
            provenance: succ_prov,
        },
    )?;
    let child_list: Vec<&str> = active_children
        .iter()
        .map(|c| c.thread_id.as_str())
        .collect();
    let handoff_seq = ctx.append(
        &successor_id,
        TimelineEventBody::PromptAppended {
            text: format!(
                "handoff from {thread_id}; active children: [{}]",
                child_list.join(", ")
            ),
            trigger_source: TriggerSource::Handoff,
        },
    )?;
    succ_rec.last_seq = handoff_seq;
    sql::update_thread(ctx.tx, &succ_rec)?;

    for mut child in active_children {
        if let Some(prov) = &mut child.provenance {
            prov.parent_thread = succ_global.clone();
        }
        sql::update_thread(ctx.tx, &child)?;
        ctx.touched_pages.push(child.thread_id.clone());
        ctx.updated_threads.push(child);
    }

    ctx.touched_pages.push(thread_id);
    ctx.touched_pages.push(successor_id);
    ctx.updated_threads.push(old_rec);
    ctx.updated_threads.push(succ_rec);
    Ok(handoff_seq)
}

pub(super) fn apply_set_pinned(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    pinned: bool,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    rec.pinned = pinned;
    if pinned {
        rec.settled = false;
    }
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::PinnedChanged { pinned },
    )
}

pub(super) fn apply_snooze_thread(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    snoozed: bool,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    rec.snoozed = snoozed;
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::SnoozedChanged { snoozed },
    )
}

pub(super) fn apply_settle_thread(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    let was_pinned = rec.pinned;
    let had_active_run = rec.active_run_id.is_some();
    let was_snoozed = rec.snoozed;

    rec.settled = true;
    rec.pinned = false;
    rec.active_run_id = None;
    rec.snoozed = false;
    rec.unread_result = false;
    rec.failed = false;
    rec.open_gates.clear();
    sql::delete_all_gates(ctx.tx, &thread_id)?;

    if was_pinned {
        ctx.append(
            &thread_id,
            TimelineEventBody::PinnedChanged { pinned: false },
        )?;
    }
    if had_active_run {
        ctx.append(
            &thread_id,
            TimelineEventBody::ActiveRunChanged { run_id: None },
        )?;
    }
    if was_snoozed {
        ctx.append(
            &thread_id,
            TimelineEventBody::SnoozedChanged { snoozed: false },
        )?;
    }
    let new_bucket = rec.bucket();
    if new_bucket != prev_bucket {
        ctx.append(
            &thread_id,
            TimelineEventBody::BucketChanged { bucket: new_bucket },
        )?;
    }
    let settled_seq = ctx.append(&thread_id, TimelineEventBody::Settled)?;
    rec.last_seq = settled_seq;
    sql::update_thread(ctx.tx, &rec)?;
    ctx.touched_pages.push(thread_id);
    ctx.updated_threads.push(rec);
    Ok(settled_seq)
}

pub(super) fn apply_switch_thread_driver(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    driver: DriverKind,
) -> Result<SeqCursor, CoreError> {
    let mut rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    match &mut rec.kind {
        ThreadKind::WorktreeAgent {
            driver: stored_driver,
            ..
        }
        | ThreadKind::BotSession {
            driver: stored_driver,
            ..
        } => {
            *stored_driver = driver.clone();
        }
        ThreadKind::BotGroupRoom { .. } => {
            return Err(CoreError::InvalidState(format!(
                "thread {thread_id} is a BotGroupRoom and has no driver"
            )));
        }
    }
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::DriverSwitched { driver },
    )
}

pub(super) fn apply_link_pull_request(
    ctx: &mut ApplyCtx<'_>,
    thread_id: ThreadId,
    pr_url: String,
) -> Result<SeqCursor, CoreError> {
    let trimmed = pr_url.trim();
    if trimmed.is_empty() {
        return Err(CoreError::InvalidState(
            "pull request URL must not be empty".into(),
        ));
    }
    let rec = get_thread_cloned(ctx.threads, &thread_id)?;
    let prev_bucket = rec.bucket();
    ctx.emit_and_finalize(
        rec,
        prev_bucket,
        TimelineEventBody::PullRequestLinked {
            pr_url: trimmed.to_owned(),
        },
    )
}

fn get_thread_cloned(
    threads: &HashMap<ThreadId, ThreadRecord>,
    thread_id: &ThreadId,
) -> Result<ThreadRecord, CoreError> {
    threads
        .get(thread_id)
        .cloned()
        .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()))
}

fn mail_child(mail: &WorkerMail) -> &GlobalThreadRef {
    match mail {
        WorkerMail::WorkerDone { child, .. }
        | WorkerMail::WorkerFailed { child, .. }
        | WorkerMail::DecisionGateRequested { child, .. } => child,
    }
}

fn next_successor_id(
    threads: &HashMap<ThreadId, ThreadRecord>,
    profile: &str,
    seq: SeqCursor,
) -> ThreadId {
    let base = format!("bot-{profile}-h{}", seq.0);
    let candidate = ThreadId::from(base.as_str());
    if !threads.contains_key(&candidate) {
        return candidate;
    }
    let mut attempt = 1u64;
    loop {
        let next = ThreadId::from(format!("{base}-{attempt}"));
        if !threads.contains_key(&next) {
            return next;
        }
        attempt += 1;
    }
}
