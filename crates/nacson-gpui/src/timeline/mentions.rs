use std::collections::{BTreeMap, HashMap};

use nacson_proto::{
    EnvironmentId, GlobalThreadRef, ProjectId, SeqCursor, ThreadId, ThreadKindTag, ThreadSummary,
};
use serde::{Deserialize, Serialize};

pub const THREAD_REFERENCE_VERSION: u32 = 1;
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

pub(crate) fn normalize_handle_body(title: &str, fallback: &ThreadId) -> String {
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

fn candidate_from_summary(
    summary: &ThreadSummary,
    pr_urls: &HashMap<GlobalThreadRef, String>,
) -> MentionCandidate {
    let handle = format!(
        "@{}",
        normalize_handle_body(&summary.title, &summary.thread_ref.thread_id)
    );
    let active_pr_url = normalized_pr_url(pr_urls.get(&summary.thread_ref).map(String::as_str));
    MentionCandidate {
        handle,
        thread_ref: summary.thread_ref.clone(),
        title: summary.title.clone(),
        kind: summary.kind,
        project_id: summary.project_id.clone(),
        diff_stats: summary.diff_stats,
        active_pr_url,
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
    let empty = HashMap::new();
    resolve_at_query_with_prs(query, summaries, &empty)
}

pub fn resolve_at_query_with_prs(
    query: &str,
    summaries: &[ThreadSummary],
    pr_urls: &HashMap<GlobalThreadRef, String>,
) -> Vec<MentionCandidate> {
    let normalized = query.trim().trim_start_matches('@').to_ascii_lowercase();
    let mut ranked: Vec<(u8, SeqCursor, MentionCandidate)> = summaries
        .iter()
        .filter_map(|summary| {
            let candidate = candidate_from_summary(summary, pr_urls);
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

fn is_at_mention_boundary(text: &str, at_byte_idx: usize) -> bool {
    at_byte_idx == 0
        || text[..at_byte_idx]
            .chars()
            .next_back()
            .is_some_and(char::is_whitespace)
}

fn active_at_query_start(composer_text: &str) -> Option<usize> {
    let at_idx = composer_text.rfind('@')?;
    if !is_at_mention_boundary(composer_text, at_idx) {
        return None;
    }
    let after = &composer_text[at_idx + 1..];
    if after.chars().any(char::is_whitespace) {
        return None;
    }
    Some(at_idx)
}

pub fn extract_active_at_query(composer_text: &str) -> Option<&str> {
    let at_idx = active_at_query_start(composer_text)?;
    Some(&composer_text[at_idx + 1..])
}

pub fn apply_mention_selection(composer_text: &str, handle: &str) -> String {
    let normalized_handle = if handle.starts_with('@') {
        handle.to_owned()
    } else {
        format!("@{handle}")
    };
    match active_at_query_start(composer_text) {
        Some(at_idx) => format!("{}{} ", &composer_text[..at_idx], normalized_handle),
        None => {
            if composer_text.is_empty() || composer_text.ends_with(char::is_whitespace) {
                format!("{composer_text}{normalized_handle} ")
            } else {
                format!("{composer_text} {normalized_handle} ")
            }
        }
    }
}

pub(crate) fn compose_prompt_with_mentions(body: &str, mentions: &[MentionCandidate]) -> String {
    if mentions.is_empty() {
        return body.to_owned();
    }
    let envelopes = ThreadReferencePayload::group_by_environment(mentions);
    let encoded: Vec<String> = envelopes
        .iter()
        .filter_map(|payload| payload.to_json_string().ok())
        .collect();
    let block = format!(
        "<thread-context>\n{}\n</thread-context>",
        encoded.join("\n")
    );
    if body.trim().is_empty() {
        block
    } else {
        format!("{body}\n\n{block}")
    }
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

pub(crate) fn format_u64_grouped(value: u64) -> String {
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
