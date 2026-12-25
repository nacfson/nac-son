use nacson_proto::{GlobalThreadRef, ThreadSummary};

use crate::inspector::InspectorTab;
use crate::sidebar::kind_badge;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaletteAction {
    ToggleThemePolarity,
    ToggleFontMode,
    ToggleWorkspaceLayout,
    PopoutActiveThread,
    RefreshCatalog,
    JumpToThread(GlobalThreadRef),
    SwitchInspectorTab(InspectorTab),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandPaletteItem {
    pub id: String,
    pub label: String,
    pub category: String,
    pub shortcut_hint: Option<String>,
    pub keywords: Vec<String>,
    pub action: PaletteAction,
}

pub fn default_palette_items(catalog: &[ThreadSummary]) -> Vec<CommandPaletteItem> {
    let mut items = vec![
        CommandPaletteItem {
            id: "cmd-toggle-theme".to_owned(),
            label: "Toggle Theme Polarity (Paper / Charcoal)".to_owned(),
            category: "Appearance".to_owned(),
            shortcut_hint: None,
            keywords: vec![
                "theme".to_owned(),
                "paper".to_owned(),
                "light".to_owned(),
                "dark".to_owned(),
                "charcoal".to_owned(),
            ],
            action: PaletteAction::ToggleThemePolarity,
        },
        CommandPaletteItem {
            id: "cmd-toggle-font".to_owned(),
            label: "Toggle Font Mode (IBM Plex Series / Pure Mono)".to_owned(),
            category: "Appearance".to_owned(),
            shortcut_hint: None,
            keywords: vec![
                "font".to_owned(),
                "plex".to_owned(),
                "mono".to_owned(),
                "sans".to_owned(),
                "serif".to_owned(),
            ],
            action: PaletteAction::ToggleFontMode,
        },
        CommandPaletteItem {
            id: "cmd-toggle-layout".to_owned(),
            label: "Toggle Workspace Layout (3-Pane / 2-Pane)".to_owned(),
            category: "Layout".to_owned(),
            shortcut_hint: None,
            keywords: vec![
                "layout".to_owned(),
                "split".to_owned(),
                "focus".to_owned(),
                "inspector".to_owned(),
                "pane".to_owned(),
            ],
            action: PaletteAction::ToggleWorkspaceLayout,
        },
        CommandPaletteItem {
            id: "cmd-popout-thread".to_owned(),
            label: "Pop out Active Thread Window".to_owned(),
            category: "Window".to_owned(),
            shortcut_hint: None,
            keywords: vec![
                "popout".to_owned(),
                "detach".to_owned(),
                "window".to_owned(),
                "thread".to_owned(),
            ],
            action: PaletteAction::PopoutActiveThread,
        },
        CommandPaletteItem {
            id: "cmd-refresh-catalog".to_owned(),
            label: "Refresh Thread Catalog".to_owned(),
            category: "Workspace".to_owned(),
            shortcut_hint: None,
            keywords: vec![
                "refresh".to_owned(),
                "reload".to_owned(),
                "sync".to_owned(),
                "catalog".to_owned(),
            ],
            action: PaletteAction::RefreshCatalog,
        },
    ];

    for tab in InspectorTab::ALL {
        let name = tab.label();
        items.push(CommandPaletteItem {
            id: format!("cmd-inspector-{}", name.to_lowercase()),
            label: format!("Switch Inspector Tab: {name}"),
            category: "Inspector".to_owned(),
            shortcut_hint: None,
            keywords: vec!["inspector".to_owned(), "tab".to_owned(), name.to_lowercase()],
            action: PaletteAction::SwitchInspectorTab(tab),
        });
    }

    for summary in catalog {
        let mut keywords = vec![
            summary.thread_ref.environment_id.as_str().to_owned(),
            summary.thread_ref.thread_id.as_str().to_owned(),
            kind_badge(summary.kind).to_owned(),
        ];
        if let Some(project) = &summary.project_id {
            keywords.push(project.as_str().to_owned());
        }
        items.push(CommandPaletteItem {
            id: format!("thread-{}", summary.thread_ref),
            label: format!(
                "{} ({})",
                summary.title,
                summary.thread_ref.environment_id.as_str()
            ),
            category: "Thread".to_owned(),
            shortcut_hint: Some(kind_badge(summary.kind).to_owned()),
            keywords,
            action: PaletteAction::JumpToThread(summary.thread_ref.clone()),
        });
    }

    items
}

pub fn filter_palette(query: &str, items: &[CommandPaletteItem]) -> Vec<usize> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return (0..items.len()).collect();
    }

    let terms: Vec<String> = trimmed.split_whitespace().map(str::to_lowercase).collect();
    let mut scored: Vec<((u32, usize, usize, usize), usize)> = items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
            score_item(&terms, item).map(|(tier, pos, target_len)| ((tier, pos, target_len, idx), idx))
        })
        .collect();
    scored.sort_by_key(|(key, _)| *key);
    scored.into_iter().map(|(_, idx)| idx).collect()
}

fn score_item(terms: &[String], item: &CommandPaletteItem) -> Option<(u32, usize, usize)> {
    let label = item.label.to_lowercase();
    let category = item.category.to_lowercase();
    let keywords: Vec<String> = item.keywords.iter().map(|kw| kw.to_lowercase()).collect();

    let mut total_tier = 0u32;
    let mut first_pos = usize::MAX;
    let mut best_len = usize::MAX;

    for term in terms {
        let (tier, pos, len) = score_term(term, &label, &category, &keywords)?;
        total_tier = total_tier.saturating_add(u32::from(tier));
        first_pos = first_pos.min(pos);
        best_len = best_len.min(len);
    }

    Some((total_tier, first_pos, best_len))
}

fn score_term(
    term: &str,
    label: &str,
    category: &str,
    keywords: &[String],
) -> Option<(u8, usize, usize)> {
    if label == term {
        return Some((0, 0, label.len()));
    }
    if label.starts_with(term) {
        return Some((1, 0, label.len()));
    }
    if let Some(pos) = find_word_boundary_match(label, term) {
        return Some((2, pos, label.len()));
    }
    if let Some((rank, len)) = keywords.iter().filter_map(|kw| {
        if kw == term {
            Some((0usize, kw.len()))
        } else if kw.starts_with(term) {
            Some((1usize, kw.len()))
        } else {
            None
        }
    }).min() {
        return Some((3, rank, len));
    }
    if category == term || category.starts_with(term) {
        return Some((4, 0, category.len()));
    }
    if let Some(pos) = find_word_boundary_match(category, term) {
        return Some((4, pos, category.len()));
    }
    if let Some((pos, len)) = keywords
        .iter()
        .filter_map(|kw| find_word_boundary_match(kw, term).map(|pos| (pos, kw.len())))
        .min()
    {
        return Some((4, pos, len));
    }
    if let Some(pos) = label.find(term) {
        return Some((5, pos, label.len()));
    }
    if let Some((pos, len)) = keywords
        .iter()
        .filter_map(|kw| kw.find(term).map(|pos| (pos, kw.len())))
        .chain(category.find(term).map(|pos| (pos, category.len())))
        .min()
    {
        return Some((6, pos, len));
    }
    if let Some(span) = subsequence_span(label, term) {
        return Some((7, span, label.len()));
    }
    keywords
        .iter()
        .filter_map(|kw| subsequence_span(kw, term).map(|span| (7, span, kw.len())))
        .min()
}

fn find_word_boundary_match(haystack: &str, needle: &str) -> Option<usize> {
    let mut search_from = 0;
    while let Some(offset) = haystack[search_from..].find(needle) {
        let pos = search_from + offset;
        let at_boundary = pos == 0
            || haystack[..pos]
                .chars()
                .next_back()
                .is_some_and(|ch| !ch.is_alphanumeric());
        if at_boundary {
            return Some(pos);
        }
        search_from = pos + haystack[pos..].chars().next().map_or(1, char::len_utf8);
    }
    None
}

fn subsequence_span(haystack: &str, needle: &str) -> Option<usize> {
    let mut chars = needle.chars();
    let mut current = chars.next()?;
    let mut first = None;
    for (idx, ch) in haystack.char_indices() {
        if ch == current {
            let start = *first.get_or_insert(idx);
            match chars.next() {
                Some(next) => current = next,
                None => return Some(idx.saturating_sub(start)),
            }
        }
    }
    None
}
