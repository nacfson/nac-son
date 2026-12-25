use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use nacson_proto::{DiffFileEntry, EnvironmentId, GlobalThreadRef, RpcCommand, RpcError, RpcResponse};

use crate::client::LocalDaemonClient;
use crate::timeline::NoticeSeverity;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiffLayoutMode {
    #[default]
    Unified,
    SideBySide,
}

impl DiffLayoutMode {
    pub const fn toggle(self) -> Self {
        match self {
            Self::Unified => Self::SideBySide,
            Self::SideBySide => Self::Unified,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Unified => "Unified",
            Self::SideBySide => "Side-by-side",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffRowKind {
    Context,
    Modified,
    Added,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlignedDiffRow {
    pub kind: DiffRowKind,
    pub left_line: Option<u32>,
    pub right_line: Option<u32>,
    pub left_text: Option<String>,
    pub right_text: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedDiffHunk {
    pub header: String,
    pub old_start: u32,
    pub old_count: u32,
    pub new_start: u32,
    pub new_count: u32,
    pub raw_patch: String,
    pub unified_rows: Arc<[AlignedDiffRow]>,
    pub side_by_side_rows: Arc<[AlignedDiffRow]>,
}

impl ParsedDiffHunk {
    pub fn rows_for_mode(&self, mode: DiffLayoutMode) -> &[AlignedDiffRow] {
        match mode {
            DiffLayoutMode::Unified => &self.unified_rows,
            DiffLayoutMode::SideBySide => &self.side_by_side_rows,
        }
    }
}

fn finalize_hunk(mut hunk: ParsedDiffHunk) -> ParsedDiffHunk {
    hunk.unified_rows = Arc::from(align_hunk_lines(&hunk.raw_patch, DiffLayoutMode::Unified));
    hunk.side_by_side_rows = Arc::from(align_hunk_lines(
        &hunk.raw_patch,
        DiffLayoutMode::SideBySide,
    ));
    hunk
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffFileViewState {
    pub entry: DiffFileEntry,
    pub hunks: Arc<Vec<ParsedDiffHunk>>,
    pub reused_from_previous: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectorNotice {
    pub severity: NoticeSeverity,
    pub message: String,
    pub offline_environment: Option<EnvironmentId>,
}

impl InspectorNotice {
    pub fn offline(environment_id: EnvironmentId) -> Self {
        let message = format!(
            "Host '{environment_id}' is offline — request failed fast with no retry queued."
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

    pub fn from_rpc_error(err: RpcError) -> Self {
        match err {
            RpcError::EnvironmentOffline { environment_id } => Self::offline(environment_id),
            other => Self::error(other.to_string()),
        }
    }
}

pub fn normalize_diff_path(path: &str) -> String {
    let mut normalized = path.replace('\\', "/");
    while let Some(stripped) = normalized
        .strip_prefix("./")
        .or_else(|| normalized.strip_prefix('/'))
    {
        normalized = stripped.to_owned();
    }
    normalized
}

pub fn order_diff_files(files: &[DiffFileEntry]) -> Vec<DiffFileEntry> {
    let mut ordered = files.to_vec();
    ordered.sort_by(|a, b| {
        normalize_diff_path(&a.path)
            .cmp(&normalize_diff_path(&b.path))
            .then_with(|| a.path.cmp(&b.path))
    });
    ordered
}

pub fn format_byte_size(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    if bytes >= 1024 * 1024 {
        format!("{:.1} MiB", bytes as f64 / MIB)
    } else if bytes >= 1024 {
        format!("{:.1} KiB", bytes as f64 / KIB)
    } else {
        format!("{bytes} B")
    }
}

pub fn parse_hunk_header(line: &str) -> Option<(u32, u32, u32, u32)> {
    let rest = line.strip_prefix("@@ ")?;
    let end = rest.find(" @@")?;
    let range_spec = &rest[..end];
    let mut parts = range_spec.split_whitespace();
    let old_part = parts.next()?.strip_prefix('-')?;
    let new_part = parts.next()?.strip_prefix('+')?;
    if parts.next().is_some() {
        return None;
    }
    let (old_start, old_count) = parse_range_pair(old_part)?;
    let (new_start, new_count) = parse_range_pair(new_part)?;
    Some((old_start, old_count, new_start, new_count))
}

fn parse_range_pair(spec: &str) -> Option<(u32, u32)> {
    match spec.split_once(',') {
        Some((start, count)) => Some((start.parse().ok()?, count.parse().ok()?)),
        None => Some((spec.parse().ok()?, 1)),
    }
}

fn is_file_metadata_line(line: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "diff --git ",
        "index ",
        "--- ",
        "+++ ",
        "new file mode ",
        "deleted file mode ",
        "old mode ",
        "new mode ",
        "similarity index ",
        "dissimilarity index ",
        "rename from ",
        "rename to ",
        "copy from ",
        "copy to ",
        "Binary files ",
    ];
    PREFIXES.iter().any(|prefix| line.starts_with(prefix))
}

pub fn parse_diff_hunks(patch: &str) -> Vec<ParsedDiffHunk> {
    let mut hunks = Vec::new();
    let mut active: Option<(ParsedDiffHunk, u32, u32)> = None;

    for raw_line in patch.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let outside_counts = active
            .as_ref()
            .is_none_or(|(_, old_rem, new_rem)| *old_rem == 0 && *new_rem == 0);

        if outside_counts && is_file_metadata_line(line) {
            if let Some((hunk, _, _)) = active.take() {
                hunks.push(finalize_hunk(hunk));
            }
            continue;
        }

        if let Some((old_start, old_count, new_start, new_count)) = parse_hunk_header(line) {
            if let Some((hunk, _, _)) = active.take() {
                hunks.push(finalize_hunk(hunk));
            }
            active = Some((
                ParsedDiffHunk {
                    header: line.to_owned(),
                    old_start,
                    old_count,
                    new_start,
                    new_count,
                    raw_patch: line.to_owned(),
                    unified_rows: Arc::from([]),
                    side_by_side_rows: Arc::from([]),
                },
                old_count,
                new_count,
            ));
            continue;
        }

        if let Some((hunk, old_rem, new_rem)) = active.as_mut() {
            if line == "\\ No newline at end of file" {
                hunk.raw_patch.push('\n');
                hunk.raw_patch.push_str(line);
                continue;
            }
            if *old_rem == 0 && *new_rem == 0 {
                continue;
            }
            if let Some(first) = line.as_bytes().first() {
                match first {
                    b'-' if *old_rem > 0 => *old_rem -= 1,
                    b'+' if *new_rem > 0 => *new_rem -= 1,
                    b' ' if *old_rem > 0 && *new_rem > 0 => {
                        *old_rem -= 1;
                        *new_rem -= 1;
                    }
                    _ => continue,
                }
                hunk.raw_patch.push('\n');
                hunk.raw_patch.push_str(line);
            } else if *old_rem > 0 && *new_rem > 0 {
                *old_rem -= 1;
                *new_rem -= 1;
                hunk.raw_patch.push('\n');
            }
        }
    }

    if let Some((hunk, _, _)) = active {
        hunks.push(finalize_hunk(hunk));
    }

    hunks
}

pub fn align_hunk_lines(patch: &str, mode: DiffLayoutMode) -> Vec<AlignedDiffRow> {
    let mut rows = Vec::new();
    let mut pending_removed: Vec<(u32, String)> = Vec::new();
    let mut pending_added: Vec<(u32, String)> = Vec::new();

    let mut in_hunk = false;
    let mut old_line: u32 = 1;
    let mut new_line: u32 = 1;
    let mut old_rem: u32 = 0;
    let mut new_rem: u32 = 0;

    for raw_line in patch.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if line == "\\ No newline at end of file" {
            continue;
        }
        if (!in_hunk || (old_rem == 0 && new_rem == 0)) && is_file_metadata_line(line) {
            flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
            in_hunk = false;
            continue;
        }
        if let Some((old_start, old_count, new_start, new_count)) = parse_hunk_header(line) {
            flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
            old_line = old_start;
            new_line = new_start;
            old_rem = old_count;
            new_rem = new_count;
            in_hunk = true;
            continue;
        }
        if !in_hunk || (old_rem == 0 && new_rem == 0) {
            flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
            continue;
        }
        if let Some(removed) = line.strip_prefix('-')
            && old_rem > 0
        {
            match mode {
                DiffLayoutMode::Unified => rows.push(AlignedDiffRow {
                    kind: DiffRowKind::Removed,
                    left_line: Some(old_line),
                    right_line: None,
                    left_text: Some(removed.to_owned()),
                    right_text: None,
                }),
                DiffLayoutMode::SideBySide => {
                    if !pending_added.is_empty() {
                        flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
                    }
                    pending_removed.push((old_line, removed.to_owned()));
                }
            }
            old_line = old_line.saturating_add(1);
            old_rem -= 1;
        } else if let Some(added) = line.strip_prefix('+')
            && new_rem > 0
        {
            match mode {
                DiffLayoutMode::Unified => rows.push(AlignedDiffRow {
                    kind: DiffRowKind::Added,
                    left_line: None,
                    right_line: Some(new_line),
                    left_text: None,
                    right_text: Some(added.to_owned()),
                }),
                DiffLayoutMode::SideBySide => {
                    pending_added.push((new_line, added.to_owned()));
                }
            }
            new_line = new_line.saturating_add(1);
            new_rem -= 1;
        } else if let Some(context) = line.strip_prefix(' ')
            && old_rem > 0
            && new_rem > 0
        {
            flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
            rows.push(AlignedDiffRow {
                kind: DiffRowKind::Context,
                left_line: Some(old_line),
                right_line: Some(new_line),
                left_text: Some(context.to_owned()),
                right_text: Some(context.to_owned()),
            });
            old_line = old_line.saturating_add(1);
            new_line = new_line.saturating_add(1);
            old_rem -= 1;
            new_rem -= 1;
        } else if line.is_empty() && old_rem > 0 && new_rem > 0 {
            flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
            rows.push(AlignedDiffRow {
                kind: DiffRowKind::Context,
                left_line: Some(old_line),
                right_line: Some(new_line),
                left_text: Some(String::new()),
                right_text: Some(String::new()),
            });
            old_line = old_line.saturating_add(1);
            new_line = new_line.saturating_add(1);
            old_rem -= 1;
            new_rem -= 1;
        }
    }

    flush_pending(&mut rows, &mut pending_removed, &mut pending_added);
    rows
}

fn flush_pending(
    rows: &mut Vec<AlignedDiffRow>,
    pending_removed: &mut Vec<(u32, String)>,
    pending_added: &mut Vec<(u32, String)>,
) {
    let mut rem_iter = pending_removed.drain(..);
    let mut add_iter = pending_added.drain(..);
    loop {
        match (rem_iter.next(), add_iter.next()) {
            (Some((left_line, left_text)), Some((right_line, right_text))) => {
                rows.push(AlignedDiffRow {
                    kind: DiffRowKind::Modified,
                    left_line: Some(left_line),
                    right_line: Some(right_line),
                    left_text: Some(left_text),
                    right_text: Some(right_text),
                });
            }
            (Some((left_line, left_text)), None) => {
                rows.push(AlignedDiffRow {
                    kind: DiffRowKind::Removed,
                    left_line: Some(left_line),
                    right_line: None,
                    left_text: Some(left_text),
                    right_text: None,
                });
            }
            (None, Some((right_line, right_text))) => {
                rows.push(AlignedDiffRow {
                    kind: DiffRowKind::Added,
                    left_line: None,
                    right_line: Some(right_line),
                    left_text: None,
                    right_text: Some(right_text),
                });
            }
            (None, None) => break,
        }
    }
}

pub struct InspectorController {
    client: Arc<LocalDaemonClient>,
    thread_ref: GlobalThreadRef,
    layout_mode: DiffLayoutMode,
    files: Vec<DiffFileViewState>,
    selected_file: Option<String>,
    staged_hunks: BTreeSet<(String, String)>,
    notice: Option<InspectorNotice>,
}

impl InspectorController {
    pub fn new(client: Arc<LocalDaemonClient>, thread_ref: GlobalThreadRef) -> Self {
        Self {
            client,
            thread_ref,
            layout_mode: DiffLayoutMode::SideBySide,
            files: Vec::new(),
            selected_file: None,
            staged_hunks: BTreeSet::new(),
            notice: None,
        }
    }

    pub fn thread_ref(&self) -> &GlobalThreadRef {
        &self.thread_ref
    }

    pub fn layout_mode(&self) -> DiffLayoutMode {
        self.layout_mode
    }

    pub fn set_layout_mode(&mut self, mode: DiffLayoutMode) {
        self.layout_mode = mode;
    }

    pub fn toggle_layout_mode(&mut self) -> DiffLayoutMode {
        self.layout_mode = self.layout_mode.toggle();
        self.layout_mode
    }

    pub fn files(&self) -> &[DiffFileViewState] {
        &self.files
    }

    pub fn selected_file(&self) -> Option<&str> {
        self.selected_file.as_deref()
    }

    pub fn selected_file_state(&self) -> Option<&DiffFileViewState> {
        let selected = self.selected_file.as_deref()?;
        self.files.iter().find(|file| file.entry.path == selected)
    }

    pub fn select_file(&mut self, path: Option<String>) {
        self.selected_file = path;
    }

    pub fn notice(&self) -> Option<&InspectorNotice> {
        self.notice.as_ref()
    }

    pub fn clear_notice(&mut self) {
        self.notice = None;
    }

    pub fn set_notice(&mut self, notice: Option<InspectorNotice>) {
        self.notice = notice;
    }

    pub fn is_hunk_staged(&self, path: &str, hunk_header: &str) -> bool {
        self.staged_hunks
            .contains(&(normalize_diff_path(path), hunk_header.to_owned()))
    }

    pub fn set_hunk_staged(&mut self, path: &str, hunk_header: &str, staged: bool) {
        let key = (normalize_diff_path(path), hunk_header.to_owned());
        if staged {
            self.staged_hunks.insert(key);
        } else {
            self.staged_hunks.remove(&key);
        }
    }

    pub fn hunk_patch(&self, path: &str, hunk_header: &str) -> Option<String> {
        let norm_path = normalize_diff_path(path);
        let file = self
            .files
            .iter()
            .find(|f| normalize_diff_path(&f.entry.path) == norm_path)?;
        file.hunks
            .iter()
            .find(|h| h.header == hunk_header)
            .map(|h| h.raw_patch.clone())
    }

    pub fn toggle_hunk_staged(&mut self, path: &str, hunk_header: &str) -> bool {
        let key = (normalize_diff_path(path), hunk_header.to_owned());
        if self.staged_hunks.contains(&key) {
            self.staged_hunks.remove(&key);
            false
        } else {
            self.staged_hunks.insert(key);
            true
        }
    }

    pub async fn stage_hunk(
        &mut self,
        rel_path: &str,
        hunk_header: &str,
        staged: bool,
    ) -> Result<(), RpcError> {
        let Some(hunk_patch) = self.hunk_patch(rel_path, hunk_header) else {
            let err = RpcError::NotFound(format!("hunk not loaded: {rel_path} ({hunk_header})"));
            self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
            return Err(err);
        };
        let prev_staged = self.is_hunk_staged(rel_path, hunk_header);
        self.set_hunk_staged(rel_path, hunk_header, staged);
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::StageDiffHunk {
            thread_ref: self.thread_ref.clone(),
            rel_path: rel_path.to_owned(),
            hunk_patch,
            staged,
        };
        match self.client.send_command(&env, cmd).await {
            Ok(RpcResponse::Ack { .. }) => {
                self.notice = None;
                Ok(())
            }
            Ok(other) => {
                self.set_hunk_staged(rel_path, hunk_header, prev_staged);
                let err = RpcError::Internal(format!("expected Ack, got {other:?}"));
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
            Err(err) => {
                self.set_hunk_staged(rel_path, hunk_header, prev_staged);
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
        }
    }

    pub fn staged_hunk_count(&self) -> usize {
        self.staged_hunks.len()
    }

    pub fn apply_diff_snapshot(&mut self, incoming: Vec<DiffFileEntry>) {
        let previous: HashMap<String, DiffFileViewState> = self
            .files
            .drain(..)
            .map(|state| (state.entry.path.clone(), state))
            .collect();

        let ordered = order_diff_files(&incoming);
        let mut retained_staged = BTreeSet::new();
        let mut next_files = Vec::with_capacity(ordered.len());

        for entry in ordered {
            let norm_path = normalize_diff_path(&entry.path);
            let matching_prev = previous.get(&entry.path);
            let preserve_expanded = matching_prev.is_some_and(|prev| {
                entry.capped
                    && !prev.entry.capped
                    && prev.entry.patch.is_some()
                    && prev.entry.path == entry.path
                    && prev.entry.added == entry.added
                    && prev.entry.removed == entry.removed
                    && prev.entry.byte_len == entry.byte_len
                    && prev.entry.binary == entry.binary
            });
            let reused = matching_prev
                .filter(|prev| prev.entry == entry || preserve_expanded)
                .map(|prev| (prev.entry.clone(), Arc::clone(&prev.hunks)));

            let (effective_entry, hunks, reused_from_previous) = match reused {
                Some((prev_entry, hunks)) => {
                    for hunk in hunks.iter() {
                        let key = (norm_path.clone(), hunk.header.clone());
                        if self.staged_hunks.contains(&key) {
                            retained_staged.insert(key);
                        }
                    }
                    let chosen = if preserve_expanded { prev_entry } else { entry };
                    (chosen, hunks, true)
                }
                None => {
                    let parsed = entry
                        .patch
                        .as_deref()
                        .map_or_else(Vec::new, parse_diff_hunks);
                    (entry, Arc::new(parsed), false)
                }
            };

            next_files.push(DiffFileViewState {
                entry: effective_entry,
                hunks,
                reused_from_previous,
            });
        }

        self.files = next_files;
        self.staged_hunks = retained_staged;

        let selection_valid = self
            .selected_file
            .as_deref()
            .is_some_and(|sel| self.files.iter().any(|f| f.entry.path == sel));
        if !selection_valid {
            self.selected_file = self.files.first().map(|f| f.entry.path.clone());
        }
    }

    pub async fn refresh_diff_snapshot(&mut self) -> Result<usize, RpcError> {
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::GetDiffSnapshot {
            thread_ref: self.thread_ref.clone(),
        };
        match self.client.send_command(&env, cmd).await {
            Ok(RpcResponse::DiffSnapshot { files }) => {
                self.notice = None;
                self.apply_diff_snapshot(files);
                Ok(self.files.len())
            }
            Ok(other) => {
                let err = RpcError::Internal(format!("expected DiffSnapshot, got {other:?}"));
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
            Err(err) => {
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
        }
    }

    pub fn apply_expanded_file_patch(
        &mut self,
        rel_path: &str,
        patch: String,
    ) -> Result<(), RpcError> {
        let Some(file) = self.files.iter_mut().find(|f| f.entry.path == rel_path) else {
            let err = RpcError::NotFound(format!("diff entry not loaded: {rel_path}"));
            self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
            return Err(err);
        };
        file.entry.capped = false;
        file.entry.patch = Some(patch.clone());
        file.hunks = Arc::new(parse_diff_hunks(&patch));
        file.reused_from_previous = false;
        let norm_path = normalize_diff_path(rel_path);
        self.staged_hunks.retain(|(p, _)| p != &norm_path);
        self.notice = None;
        Ok(())
    }

    pub async fn expand_file_patch(&mut self, rel_path: &str) -> Result<String, RpcError> {
        let env = self.thread_ref.environment_id.clone();
        let cmd = RpcCommand::ExpandFilePatch {
            thread_ref: self.thread_ref.clone(),
            rel_path: rel_path.to_owned(),
        };
        match self.client.send_command(&env, cmd).await {
            Ok(RpcResponse::FilePatch {
                rel_path: returned_path,
                patch,
            }) => {
                if returned_path != rel_path {
                    let err = RpcError::InvalidRequest(format!(
                        "expanded patch path mismatch: expected '{rel_path}', got '{returned_path}'"
                    ));
                    self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                    return Err(err);
                }
                self.apply_expanded_file_patch(rel_path, patch.clone())?;
                Ok(patch)
            }
            Ok(other) => {
                let err = RpcError::Internal(format!("expected FilePatch, got {other:?}"));
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
            Err(err) => {
                self.notice = Some(InspectorNotice::from_rpc_error(err.clone()));
                Err(err)
            }
        }
    }
}
