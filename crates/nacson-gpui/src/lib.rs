pub mod client;
pub mod inspector;
pub mod sidebar;
pub mod theme;
pub mod timeline;
pub mod workspace;

pub use client::{
    ClientError, ClientStreamEvent, LocalDaemonClient, MAX_CLIENT_FRAME_BYTES, WindowSubscription,
};
pub use inspector::{
    AlignedDiffRow, DiffFileViewState, DiffLayoutMode, DiffRowKind, HermesStatus,
    INSPECTOR_BADGE_FONT_PX, INSPECTOR_BODY_FONT_PX, INSPECTOR_CODE_FONT_PX,
    INSPECTOR_FILE_LIST_WIDTH_PX, INSPECTOR_HEADER_FONT_PX, InspectorChromeTokens,
    InspectorController, InspectorEvent, InspectorNotice, InspectorTab, InspectorView,
    MAX_RENDERED_DIFF_ROWS_STEP, PTY_MAX_MEMORY_BYTES, ParsedDiffHunk, TerminalGridAdapter,
    align_hunk_lines, format_byte_size, normalize_diff_path, order_diff_files, parse_diff_hunks,
    parse_hunk_header,
};
pub use sidebar::{
    OFFLINE_CACHE_BADGE, SIDEBAR_BADGE_FONT_PX, SIDEBAR_HEADER_FONT_PX,
    SIDEBAR_ROW_TITLE_FONT_PX, SIDEBAR_WIDTH_PX, SidebarChromeTokens, SidebarEvent,
    SidebarSections, SidebarState, SidebarView, active_row_accent_width_px, format_diff_stats,
    host_status_badge, is_selected, kind_badge, project_group_label, row_status_indicator,
    working_toggle_label,
};
pub use theme::{
    ACTIVE_ACCENT_BAR_PX, CHARCOAL_INK, DARK_CANVAS, DARK_SURFACE_1, DARK_SURFACE_2,
    DARK_SURFACE_3, FontMode, FontStack, HAIRLINE_PX, MIN_FONT_PX, OpenCodePlexTheme,
    PAPER_CANVAS, PAPER_SURFACE_1, PAPER_SURFACE_2, PAPER_SURFACE_3, RADIUS_PX,
    STRONG_FOCUS_BORDER, ThemePolarity,
};
pub use timeline::{
    ActiveInputField, COMPOSER_SHORTCUT_HINT, ComposerCommand, DriverFamily, GateResolution,
    MentionCandidate, NoticeSeverity, THREAD_REFERENCE_VERSION, TIMELINE_BADGE_FONT_PX,
    TIMELINE_BODY_FONT_PX, TIMELINE_CALLOUT_FONT_PX, TIMELINE_HEADER_FONT_PX,
    TIMELINE_META_FONT_PX, TextSegment, ThreadReferencePayload, ThreadReferenceRecord,
    ThreadReferenceSource, TimelineChromeTokens, TimelineController, TimelineDraftState,
    TimelineView, TimelineViewEvent, UiNotice, UserThreadAction, apply_mention_selection, copy_thread_reference,
    extract_active_at_query, format_token_progress, parse_composer_input, resolve_at_query,
    resolve_at_query_with_prs, split_prose_and_callouts,
};
pub use workspace::{
    CliAction, CliConfig, CommandPaletteItem, DEFAULT_SOCKET_REL_PATH, PALETTE_META_FONT_PX,
    PALETTE_TITLE_FONT_PX, PaletteAction, PopoutThreadView, PopoutWindowId, PopoutWindowRegistry,
    RequestGeneration, WORKSPACE_BAR_FONT_PX, WorkspaceKeyAction, WorkspaceLayout, WorkspaceState,
    WorkspaceView, classify_workspace_key, current_platform_backend_warning, default_palette_items,
    default_socket_path, default_socket_path_from_env, delta_affects_catalog_summary,
    filter_palette, format_cli_help, format_cli_version, linux_backend_warning, parse_cli_args,
    switch_thread_draft,
};
