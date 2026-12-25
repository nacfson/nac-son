mod actions;
mod chrome;
mod palette;
mod popout;
mod view;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;

use nacson_proto::{DriverKind, GlobalThreadRef};

use crate::theme::{FontMode, MIN_FONT_PX, OpenCodePlexTheme, ThemePolarity};
use crate::timeline::{TimelineDraftState, TimelineView};

pub use actions::{RequestGeneration, delta_affects_catalog_summary};
pub use palette::{CommandPaletteItem, PaletteAction, default_palette_items, filter_palette};
pub use popout::{PopoutThreadView, PopoutWindowId, PopoutWindowRegistry};
pub use view::WorkspaceView;

pub const DEFAULT_SOCKET_REL_PATH: &str = "nacson/nacsond.sock";
pub const WORKSPACE_BAR_FONT_PX: f32 = MIN_FONT_PX;
pub const PALETTE_TITLE_FONT_PX: f32 = 13.0;
pub const PALETTE_META_FONT_PX: f32 = MIN_FONT_PX;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WorkspaceLayout {
    #[default]
    ThreePaneSplit,
    TwoPaneFocused,
}

impl WorkspaceLayout {
    pub const fn toggle(self) -> Self {
        match self {
            Self::ThreePaneSplit => Self::TwoPaneFocused,
            Self::TwoPaneFocused => Self::ThreePaneSplit,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::ThreePaneSplit => "3-Pane",
            Self::TwoPaneFocused => "2-Pane",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceState {
    pub layout: WorkspaceLayout,
    pub polarity: ThemePolarity,
    pub font_mode: FontMode,
    pub palette_open: bool,
    pub palette_query: String,
    pub palette_selected: usize,
    pub selected_thread: Option<GlobalThreadRef>,
}

impl Default for WorkspaceState {
    fn default() -> Self {
        Self {
            layout: WorkspaceLayout::ThreePaneSplit,
            polarity: ThemePolarity::Paper,
            font_mode: FontMode::PlexSeries,
            palette_open: false,
            palette_query: String::new(),
            palette_selected: 0,
            selected_thread: None,
        }
    }
}

impl WorkspaceState {
    pub fn from_cli(config: &CliConfig) -> Self {
        Self {
            layout: config.layout,
            polarity: config.polarity,
            font_mode: config.font_mode,
            ..Self::default()
        }
    }

    pub fn theme(&self) -> OpenCodePlexTheme {
        OpenCodePlexTheme::new(self.polarity, self.font_mode)
    }

    pub fn toggle_polarity(&mut self) -> ThemePolarity {
        self.polarity = self.polarity.toggle();
        self.polarity
    }

    pub fn toggle_font_mode(&mut self) -> FontMode {
        self.font_mode = self.font_mode.toggle();
        self.font_mode
    }

    pub fn toggle_layout(&mut self) -> WorkspaceLayout {
        self.layout = self.layout.toggle();
        self.layout
    }

    pub fn select_thread(&mut self, thread_ref: Option<GlobalThreadRef>) {
        self.selected_thread = thread_ref;
    }

    pub fn open_palette(&mut self) {
        self.palette_open = true;
        self.palette_query.clear();
        self.palette_selected = 0;
    }

    pub fn close_palette(&mut self) {
        self.palette_open = false;
        self.palette_query.clear();
        self.palette_selected = 0;
    }

    pub fn toggle_palette(&mut self) {
        if self.palette_open {
            self.close_palette();
        } else {
            self.open_palette();
        }
    }

    pub fn set_palette_query(&mut self, query: String) {
        self.palette_query = query;
        self.palette_selected = 0;
    }

    pub fn push_palette_char(&mut self, ch: &str) {
        if ch.is_empty() || ch.chars().any(char::is_control) {
            return;
        }
        self.palette_query.push_str(ch);
        self.palette_selected = 0;
    }

    pub fn pop_palette_char(&mut self) {
        self.palette_query.pop();
        self.palette_selected = 0;
    }

    pub fn move_palette_selection(&mut self, delta: isize, match_count: usize) {
        if match_count == 0 {
            self.palette_selected = 0;
            return;
        }
        let len = match_count as isize;
        let current = self.palette_selected.min(match_count - 1) as isize;
        self.palette_selected = (current + delta).rem_euclid(len) as usize;
    }

    pub fn selected_palette_item<'a>(
        &self,
        filtered: &[usize],
        items: &'a [CommandPaletteItem],
    ) -> Option<&'a CommandPaletteItem> {
        let idx = filtered.get(self.palette_selected.min(filtered.len().saturating_sub(1)))?;
        items.get(*idx)
    }

    pub fn apply_palette_action(&mut self, action: &PaletteAction) {
        match action {
            PaletteAction::ToggleThemePolarity => {
                self.toggle_polarity();
            }
            PaletteAction::ToggleFontMode => {
                self.toggle_font_mode();
            }
            PaletteAction::ToggleWorkspaceLayout => {
                self.toggle_layout();
            }
            PaletteAction::JumpToThread(thread_ref) => {
                self.select_thread(Some(thread_ref.clone()));
            }
            PaletteAction::PopoutActiveThread
            | PaletteAction::RefreshCatalog
            | PaletteAction::SwitchInspectorTab(_) => {}
        }
        self.close_palette();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceKeyAction {
    TogglePalette,
    ClosePalette,
    PaletteMove(isize),
    PaletteBackspace,
    PaletteChar(String),
    PaletteExecute,
    Ignore,
}

pub fn classify_workspace_key(
    palette_open: bool,
    key: &str,
    key_char: Option<&str>,
    control: bool,
    platform: bool,
    alt: bool,
) -> WorkspaceKeyAction {
    if (control || platform) && !alt && key.eq_ignore_ascii_case("k") {
        return WorkspaceKeyAction::TogglePalette;
    }
    if !palette_open {
        return WorkspaceKeyAction::Ignore;
    }
    match key {
        "escape" => WorkspaceKeyAction::ClosePalette,
        "up" => WorkspaceKeyAction::PaletteMove(-1),
        "down" => WorkspaceKeyAction::PaletteMove(1),
        "enter" => WorkspaceKeyAction::PaletteExecute,
        "backspace" => WorkspaceKeyAction::PaletteBackspace,
        _ => {
            if control || platform || alt {
                return WorkspaceKeyAction::Ignore;
            }
            let Some(ch) = key_char.filter(|s| !s.is_empty()) else {
                return WorkspaceKeyAction::Ignore;
            };
            if ch.chars().any(char::is_control) {
                WorkspaceKeyAction::Ignore
            } else {
                WorkspaceKeyAction::PaletteChar(ch.to_owned())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliConfig {
    pub socket_path: PathBuf,
    pub layout: WorkspaceLayout,
    pub polarity: ThemePolarity,
    pub font_mode: FontMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    Run(CliConfig),
    Help,
    Version,
}

pub fn default_socket_path_from_env(xdg_state_home: Option<&str>, home: Option<&str>) -> PathBuf {
    if let Some(dir) = xdg_state_home.map(str::trim).filter(|s| !s.is_empty()) {
        return PathBuf::from(dir).join(DEFAULT_SOCKET_REL_PATH);
    }
    if let Some(dir) = home.map(str::trim).filter(|s| !s.is_empty()) {
        return PathBuf::from(dir)
            .join(".local/state")
            .join(DEFAULT_SOCKET_REL_PATH);
    }
    PathBuf::from(".local/state").join(DEFAULT_SOCKET_REL_PATH)
}

pub fn default_socket_path() -> PathBuf {
    let xdg = std::env::var("XDG_STATE_HOME").ok();
    let home = std::env::var("HOME").ok();
    default_socket_path_from_env(xdg.as_deref(), home.as_deref())
}

pub fn format_cli_version() -> String {
    format!("nacson {}", env!("CARGO_PKG_VERSION"))
}

pub fn format_cli_help() -> String {
    "\
nacson — GPUI Agentic Development Environment

USAGE:
    nacson [OPTIONS]

OPTIONS:
    --socket-path <PATH>   Path to nacsond Unix socket
                           (default: $XDG_STATE_HOME/nacson/nacsond.sock
                            or $HOME/.local/state/nacson/nacsond.sock)
    --two-pane             Start in focused two-pane layout (hide inspector)
    --dark, --charcoal     Start in Charcoal dark polarity
    --pure-mono            Use IBM Plex Mono for prose and callouts
    -h, --help             Print help information and exit
    -V, --version          Print version information and exit

LINUX DESKTOP BUILD:
    Build with `--features wayland,x11` to enable native Wayland/X11 backends."
        .to_owned()
}

pub fn linux_backend_warning(
    is_linux: bool,
    has_wayland: bool,
    has_x11: bool,
) -> Option<&'static str> {
    if is_linux && !has_wayland && !has_x11 {
        Some(
            "warning: nacson was built without 'wayland' or 'x11' features; \
             no native Linux window backend is enabled. \
             Rebuild with: cargo build --bin nacson --features wayland,x11",
        )
    } else {
        None
    }
}

pub fn current_platform_backend_warning() -> Option<&'static str> {
    linux_backend_warning(
        cfg!(target_os = "linux"),
        cfg!(feature = "wayland"),
        cfg!(feature = "x11"),
    )
}

pub fn switch_thread_draft(
    drafts: &mut HashMap<GlobalThreadRef, TimelineDraftState>,
    outgoing: Option<&GlobalThreadRef>,
    incoming: &GlobalThreadRef,
    timeline: &mut TimelineView,
) {
    if outgoing == Some(incoming) {
        return;
    }
    let outgoing_draft = timeline.take_draft_state();
    if let Some(prev) = outgoing {
        if outgoing_draft == TimelineDraftState::default() {
            drafts.remove(prev);
        } else {
            drafts.insert(prev.clone(), outgoing_draft);
        }
    }
    if let Some(restored) = drafts.remove(incoming) {
        timeline.restore_draft_state(restored);
    } else {
        timeline.clear_draft_state();
    }
}

pub fn parse_cli_args<I, S>(args: I) -> Result<CliAction, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut socket_path = default_socket_path();
    let mut layout = WorkspaceLayout::ThreePaneSplit;
    let mut polarity = ThemePolarity::Paper;
    let mut font_mode = FontMode::PlexSeries;

    let mut iter = args.into_iter();
    while let Some(raw) = iter.next() {
        let arg = raw.as_ref();
        match arg {
            "-h" | "--help" => return Ok(CliAction::Help),
            "-V" | "--version" => return Ok(CliAction::Version),
            "--two-pane" => layout = WorkspaceLayout::TwoPaneFocused,
            "--dark" | "--charcoal" => polarity = ThemePolarity::Charcoal,
            "--pure-mono" => font_mode = FontMode::PurePlexMono,
            "--socket-path" => {
                let value = iter
                    .next()
                    .ok_or_else(|| format!("missing value for --socket-path\n\n{}", format_cli_help()))?;
                let trimmed = value.as_ref().trim();
                if trimmed.is_empty() {
                    return Err(format!("empty value for --socket-path\n\n{}", format_cli_help()));
                }
                socket_path = PathBuf::from(trimmed);
            }
            _ => {
                if let Some(value) = arg.strip_prefix("--socket-path=") {
                    let trimmed = value.trim();
                    if trimmed.is_empty() {
                        return Err(format!("empty value for --socket-path\n\n{}", format_cli_help()));
                    }
                    socket_path = PathBuf::from(trimmed);
                } else {
                    return Err(format!("unknown argument: {arg}\n\n{}", format_cli_help()));
                }
            }
        }
    }

    Ok(CliAction::Run(CliConfig {
        socket_path,
        layout,
        polarity,
        font_mode,
    }))
}

pub(super) fn default_driver() -> DriverKind {
    DriverKind::ClaudeStreamJson {
        binary: "claude".to_owned(),
    }
}
