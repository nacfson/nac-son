use std::collections::BTreeSet;

use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, ProjectId, SeqCursor, ShelfBucket, ThreadId,
    ThreadKindTag, ThreadSummary,
};

use crate::theme::{
    ACTIVE_ACCENT_BAR_PX, CHARCOAL_INK, DARK_SURFACE_1, DARK_SURFACE_3, FontMode, HAIRLINE_PX,
    MIN_FONT_PX, OpenCodePlexTheme, PAPER_CANVAS, PAPER_SURFACE_1, PAPER_SURFACE_3, RADIUS_PX,
    ThemePolarity,
};

use super::*;

struct SummaryFixture<'a> {
    env: &'a str,
    id: &'a str,
    title: &'a str,
    kind: ThreadKindTag,
    project: Option<&'a str>,
    bucket: ShelfBucket,
    unread: bool,
    needs_gate: bool,
    diff_stats: Option<(u32, u32)>,
    last_seq: u64,
}

impl<'a> SummaryFixture<'a> {
    fn new(
        env: &'a str,
        id: &'a str,
        title: &'a str,
        kind: ThreadKindTag,
        bucket: ShelfBucket,
        last_seq: u64,
    ) -> Self {
        Self {
            env,
            id,
            title,
            kind,
            project: None,
            bucket,
            unread: false,
            needs_gate: false,
            diff_stats: None,
            last_seq,
        }
    }

    fn project(mut self, project: &'a str) -> Self {
        self.project = Some(project);
        self
    }

    fn unread(mut self) -> Self {
        self.unread = true;
        self
    }

    fn needs_gate(mut self) -> Self {
        self.needs_gate = true;
        self
    }

    fn diff_stats(mut self, added: u32, removed: u32) -> Self {
        self.diff_stats = Some((added, removed));
        self
    }

    fn build(self) -> ThreadSummary {
        ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::from(self.env), ThreadId::from(self.id)),
            self.title.to_owned(),
            self.kind,
            self.project.map(ProjectId::from),
            self.bucket,
            self.unread,
            self.needs_gate,
            None,
            self.diff_stats,
            Etag::from_hash_hex(&format!("seq-{}", self.last_seq)),
            SeqCursor(self.last_seq),
        )
    }
}

fn sample_multi_host_summaries() -> Vec<ThreadSummary> {
    vec![
        SummaryFixture::new(
            "zotDebian",
            "th-zot-gate",
            "Deploy guard check",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::ActiveNeedsAttention,
            18,
        )
        .project("infra")
        .unread()
        .needs_gate()
        .diff_stats(42, 7)
        .build(),
        SummaryFixture::new(
            "local",
            "th-local-unread",
            "Sidebar hairlines",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::ActiveNeedsAttention,
            15,
        )
        .project("nac-son")
        .unread()
        .diff_stats(12, 4)
        .build(),
        SummaryFixture::new(
            "alpha-box",
            "th-alpha-pin",
            "Ops room",
            ThreadKindTag::BotGroupRoom,
            ShelfBucket::Pinned,
            9,
        )
        .build(),
        SummaryFixture::new(
            "local",
            "th-local-work",
            "Index cache",
            ThreadKindTag::BotSession,
            ShelfBucket::Working,
            21,
        )
        .project("nac-son")
        .diff_stats(5, 0)
        .build(),
        SummaryFixture::new(
            "zotDebian",
            "th-zot-snooze",
            "Nightly audit",
            ThreadKindTag::BotSession,
            ShelfBucket::Snoozed,
            11,
        )
        .project("infra")
        .build(),
        SummaryFixture::new(
            "local",
            "th-local-done-1",
            "Theme tokens",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::Settled,
            10,
        )
        .project("nac-son")
        .diff_stats(88, 3)
        .build(),
        SummaryFixture::new(
            "local",
            "th-local-done-2",
            "Standalone note",
            ThreadKindTag::BotSession,
            ShelfBucket::Settled,
            14,
        )
        .build(),
        SummaryFixture::new(
            "zotDebian",
            "th-zot-done",
            "SSH probe",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::Settled,
            7,
        )
        .project("infra")
        .diff_stats(3, 1)
        .build(),
    ]
}

#[test]
fn sidebar_collapses_working_by_default_and_counts_global_needs_you_across_hosts() {
    let state = SidebarState::default();
    assert!(!state.working_expanded);
    assert!(state.host_filter.is_none());
    assert!(state.selected.is_none());

    let sections =
        SidebarSections::partition(&sample_multi_host_summaries(), Some(&EnvironmentId::local()));
    assert_eq!(sections.needs_you_total, 2);
    assert_eq!(sections.needs_you.len(), 1);
    assert_eq!(
        sections.needs_you[0].thread_ref.thread_id.as_str(),
        "th-local-unread"
    );
    assert_eq!(sections.working.len(), 1);
    assert!(sections.visible_working_rows(&state).is_empty());
    assert!(sections.pinned.is_empty());
    assert!(sections.snoozed.is_empty());
    assert_eq!(sections.settled_by_project.len(), 2);
    assert_eq!(
        sections
            .settled_by_project
            .get(&Some(ProjectId::from("nac-son")))
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        sections.settled_by_project.get(&None).map(Vec::len),
        Some(1)
    );
    assert_eq!(
        sections.environments,
        vec![
            EnvironmentId::local(),
            EnvironmentId::from("alpha-box"),
            EnvironmentId::from("zotDebian"),
        ]
    );
}

#[test]
fn needs_you_orders_pending_gates_before_higher_seq_non_gate_items() {
    let summaries = vec![
        SummaryFixture::new(
            "local",
            "th-high-seq",
            "Finished diff",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::ActiveNeedsAttention,
            99,
        )
        .project("nac-son")
        .unread()
        .diff_stats(10, 2)
        .build(),
        SummaryFixture::new(
            "zotDebian",
            "th-gate-low",
            "Gate waiting",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::ActiveNeedsAttention,
            10,
        )
        .project("infra")
        .needs_gate()
        .build(),
        SummaryFixture::new(
            "local",
            "th-gate-high",
            "Urgent gate",
            ThreadKindTag::BotSession,
            ShelfBucket::ActiveNeedsAttention,
            40,
        )
        .project("nac-son")
        .unread()
        .needs_gate()
        .build(),
    ];

    let sections = SidebarSections::partition(&summaries, None);
    let ids: Vec<&str> = sections
        .needs_you
        .iter()
        .map(|row| row.thread_ref.thread_id.as_str())
        .collect();
    assert_eq!(ids, vec!["th-gate-high", "th-gate-low", "th-high-seq"]);
}

#[test]
fn quiet_working_shelf_toggles_visibility_and_promotes_thread_into_needs_you() {
    let mut summaries = sample_multi_host_summaries();
    let mut view =
        SidebarView::new(OpenCodePlexTheme::default()).with_summaries(summaries.clone());

    let initial_sections = view.sections();
    assert_eq!(initial_sections.working.len(), 1);
    assert_eq!(initial_sections.needs_you_total, 2);
    assert!(initial_sections.visible_working_rows(view.state()).is_empty());
    assert_eq!(working_toggle_label(1, false), "▸ WORKING (1)");

    view.toggle_working_expanded();
    assert!(view.state().working_expanded);
    assert_eq!(view.sections().visible_working_rows(view.state()).len(), 1);
    assert_eq!(working_toggle_label(1, true), "▾ WORKING (1)");

    view.toggle_working_expanded();
    assert!(!view.state().working_expanded);

    for row in &mut summaries {
        if row.thread_ref.thread_id.as_str() == "th-local-work" {
            row.bucket = ShelfBucket::ActiveNeedsAttention;
            row.needs_gate = true;
            row.unread = true;
            row.last_seq = SeqCursor(50);
        }
    }
    view.set_summaries(summaries);

    let promoted = view.sections();
    assert!(promoted.working.is_empty());
    assert_eq!(promoted.needs_you_total, 3);
    assert_eq!(
        promoted.needs_you[0].thread_ref.thread_id.as_str(),
        "th-local-work"
    );
    assert!(promoted.visible_working_rows(view.state()).is_empty());
}

#[test]
fn row_helpers_format_badges_diff_stats_selection_and_offline_hosts() {
    assert_eq!(kind_badge(ThreadKindTag::WorktreeAgent), "WT");
    assert_eq!(kind_badge(ThreadKindTag::BotSession), "BOT");
    assert_eq!(kind_badge(ThreadKindTag::BotGroupRoom), "ROOM");
    assert_eq!(format_diff_stats(Some((12, 4))), Some("+12 -4".to_owned()));
    assert_eq!(format_diff_stats(None), None);
    assert_eq!(project_group_label(None), "UNGROUPED");
    let project = ProjectId::from("nac-son");
    assert_eq!(project_group_label(Some(&project)), "nac-son");

    let gated = SummaryFixture::new(
        "zotDebian",
        "th-1",
        "Gate",
        ThreadKindTag::WorktreeAgent,
        ShelfBucket::ActiveNeedsAttention,
        1,
    )
    .unread()
    .needs_gate()
    .build();
    let unread = SummaryFixture::new(
        "local",
        "th-2",
        "Unread",
        ThreadKindTag::BotSession,
        ShelfBucket::ActiveNeedsAttention,
        2,
    )
    .unread()
    .build();
    let clean = SummaryFixture::new(
        "local",
        "th-3",
        "Clean",
        ThreadKindTag::BotGroupRoom,
        ShelfBucket::Settled,
        3,
    )
    .build();
    assert_eq!(row_status_indicator(&gated), Some("GATE"));
    assert_eq!(row_status_indicator(&unread), Some("UNREAD"));
    assert_eq!(row_status_indicator(&clean), None);

    let mut state = SidebarState::default();
    assert!(!is_selected(&state, &gated));
    assert_eq!(active_row_accent_width_px(false), 0.0);

    state.select_thread(Some(gated.thread_ref.clone()));
    assert!(is_selected(&state, &gated));
    assert!(!is_selected(&state, &unread));
    assert_eq!(active_row_accent_width_px(true), ACTIVE_ACCENT_BAR_PX);

    let mut offline = BTreeSet::new();
    offline.insert(EnvironmentId::from("zotDebian"));
    assert_eq!(
        host_status_badge(&EnvironmentId::from("zotDebian"), &offline),
        Some("READ-ONLY CACHE")
    );
    assert_eq!(host_status_badge(&EnvironmentId::local(), &offline), None);
}

#[test]
fn sidebar_tokens_match_paper_and_charcoal_polarities_with_12px_floor() {
    let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    let paper_tokens = SidebarChromeTokens::from_theme(paper);
    assert_eq!(paper_tokens.background, gpui::rgb(PAPER_SURFACE_1));
    assert_eq!(paper_tokens.active_row_background, gpui::rgb(PAPER_SURFACE_3));
    assert_eq!(paper_tokens.ink, gpui::rgb(CHARCOAL_INK));
    assert_eq!(paper_tokens.corner_radius, gpui::px(RADIUS_PX));
    assert_eq!(paper_tokens.hairline_width, gpui::px(HAIRLINE_PX));
    assert_eq!(paper_tokens.accent_bar_width, gpui::px(ACTIVE_ACCENT_BAR_PX));
    assert!(f32::from(paper_tokens.header_font_px) >= MIN_FONT_PX);
    assert!(f32::from(paper_tokens.badge_font_px) >= MIN_FONT_PX);
    assert!(f32::from(paper_tokens.row_title_font_px) >= MIN_FONT_PX);
    assert_eq!(paper_tokens.chrome_font.family.as_ref(), "IBM Plex Mono");
    assert!(
        paper_tokens
            .tabular_font
            .features
            .tag_value_list()
            .iter()
            .any(|(tag, val)| tag == "tnum" && *val == 1)
    );

    let charcoal = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
    let dark_tokens = SidebarChromeTokens::from_theme(charcoal);
    assert_eq!(dark_tokens.background, gpui::rgb(DARK_SURFACE_1));
    assert_eq!(dark_tokens.active_row_background, gpui::rgb(DARK_SURFACE_3));
    assert_eq!(dark_tokens.ink, gpui::rgb(PAPER_CANVAS));
    assert!(f32::from(dark_tokens.header_font_px) >= MIN_FONT_PX);
    assert!(f32::from(dark_tokens.badge_font_px) >= MIN_FONT_PX);
    assert!(f32::from(dark_tokens.row_title_font_px) >= MIN_FONT_PX);
}

#[test]
fn sidebar_state_transitions_and_environment_ordering_without_local() {
    let mut state = SidebarState::default();
    state.set_host_filter(Some(EnvironmentId::from("zotDebian")));
    assert_eq!(state.host_filter, Some(EnvironmentId::from("zotDebian")));
    state.set_host_filter(None);
    assert!(state.host_filter.is_none());

    let summaries = vec![
        SummaryFixture::new(
            "zeta",
            "th-z",
            "Zeta",
            ThreadKindTag::BotSession,
            ShelfBucket::Pinned,
            2,
        )
        .build(),
        SummaryFixture::new(
            "alpha",
            "th-a",
            "Alpha",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::Pinned,
            1,
        )
        .build(),
    ];
    let sections = SidebarSections::partition(&summaries, Some(&EnvironmentId::from("zeta")));
    assert_eq!(
        sections.environments,
        vec![EnvironmentId::from("alpha"), EnvironmentId::from("zeta")]
    );
    assert_eq!(sections.pinned.len(), 1);
    assert_eq!(
        sections.pinned[0].thread_ref.environment_id,
        EnvironmentId::from("zeta")
    );
}
