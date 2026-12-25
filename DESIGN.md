# nac-son desktop design system

This document defines the visual tokens, typography rules, and layout geometry for `crates/nacson-gpui`. The system pairs the `OpenCode Mono` token specification from `opencode.ai/DESIGN.md` with the host-installed `IBM Plex` typeface series. It runs natively on Rust and GPUI with zero Electron, Chromium, TypeScript, or drop-shadow rendering.

## Surface ladders

The desktop client exposes two polarities through `ThemePolarity`. `ThemePolarity::Paper` is the default light polarity. `ThemePolarity::Charcoal` is the companion dark terminal polarity.

| Token | Rust constant | Paper (`ThemePolarity::Paper`) | Charcoal (`ThemePolarity::Charcoal`) | Role |
| --- | --- | --- | --- | --- |
| Canvas | `PAPER_CANVAS`, `DARK_CANVAS` | `#fdfcfc` (`0xfdfcfc`) | `#161414` (`0x161414`) | Root window background |
| Surface 1 | `PAPER_SURFACE_1`, `DARK_SURFACE_1` | `#f8f7f7` (`0xf8f7f7`) | `#201d1d` (`0x201d1d`) | Sidebar and shell chrome |
| Surface 2 | `PAPER_SURFACE_2`, `DARK_SURFACE_2` | `#f1eeee` (`0xf1eeee`) | `#282424` (`0x282424`) | Cards and quiet controls |
| Surface 3 | `PAPER_SURFACE_3`, `DARK_SURFACE_3` | `#e7e3e3` (`0xe7e3e3`) | `#302c2c` (`0x302c2c`) | Active rows and lifted controls |
| Ink | `CHARCOAL_INK`, `PAPER_CANVAS` | `#201d1d` (`0x201d1d`) | `#fdfcfc` (`0xfdfcfc`) | Primary text |
| Muted ink | `STRONG_FOCUS_BORDER`, dark constant | `#646262` (`0x646262`) | `#a39e9e` (`0xa39e9e`) | Secondary labels and metadata |
| Primary | `CHARCOAL_INK`, `PAPER_CANVAS` | `#201d1d` (`0x201d1d`) | `#fdfcfc` (`0xfdfcfc`) | Primary action fills and active row bar |
| Focus border | `STRONG_FOCUS_BORDER` | `#646262` (`0x646262`) | `#646262` (`0x646262`) | Strong focus and active control borders |
| Hairline | internal RGBA constants | `rgba(15, 0, 0, 0.14)` (`0x0f000024`) | `rgba(253, 252, 252, 0.12)` (`0xfdfcfc1f`) | `1px` dividers between panes and cards |

## Semantic status accents

Semantic colors communicate state without decorative tinting.

| Token | Paper | Charcoal | Usage |
| --- | --- | --- | --- |
| Info | `#007aff` (`0x007aff`) | `#007aff` (`0x007aff`) | Informational badges and read indicators |
| Success | `#188634` (`0x188634`) | `#30d158` (`0x30d158`) | Passing checks, completed runs, and diff additions |
| Warning | `#b86e00` (`0xb86e00`) | `#ff9f0a` (`0xff9f0a`) | Pending gates, degraded state, and attention cues |
| Danger | `#d70015` (`0xd70015`) | `#ff453a` (`0xff453a`) | Failures, offline errors, and diff deletions |

## Geometry and layout rules

All panes, cards, badges, and controls follow fixed geometric constraints defined in `crates/nacson-gpui/src/theme.rs`.

- Use `1px` hairlines (`HAIRLINE_PX = 1.0`) to separate panes, headers, rows, and cards.

- Mark the active sidebar or table row with a `3px` left accent bar (`ACTIVE_ACCENT_BAR_PX = 3.0`).

- Apply a `4px` industrial corner radius (`RADIUS_PX = 4.0`) across shells, cards, buttons, and pills.

- Omit all drop shadows and atmospheric gradients. Contrast comes only from surface ladder steps and hairline borders.

- Open the main window in a seamless edge-to-edge three-pane split containing the multi-server sidebar, the active thread timeline with `@` composer, and the tabbed `gitoxide` diff, `alacritty_terminal` PTY, and Hermes status inspector.

- Support toggling the workspace into a two-pane focused layout alongside a `Ctrl+K` command palette and per-thread pop-out `gpui::Window` instances.

## IBM Plex typography hierarchy

`OpenCodePlexTheme` selects typeface fallback chains based on `FontMode`.

| Role | Method | `FontMode::PlexSeries` chain | `FontMode::PurePlexMono` chain |
| --- | --- | --- | --- |
| Chrome, sidebar, badges, buttons, tabular counters, diffs, PTY cells | `chrome_font` | `IBM Plex Mono`, `IBM Plex Sans KR`, `monospace` | `IBM Plex Mono`, `IBM Plex Sans KR`, `monospace` |
| Markdown narrative prose in timeline cards | `prose_font` | `IBM Plex Sans`, `IBM Plex Sans KR`, `sans-serif` | `IBM Plex Mono`, `IBM Plex Sans KR`, `monospace` |
| Specification and `SOUL.md` blockquote callouts | `callout_font` | `IBM Plex Serif`, `IBM Plex Sans KR`, `serif` | `IBM Plex Mono`, `IBM Plex Sans KR`, `monospace` |

The typography rules enforce three runtime invariants.

- Keep tabular numerals (`tabular-nums`) on chrome counters, timestamps, and diff statistics so digits align vertically.

- Call `FontStack::resolve_available` when selecting from host-installed families. It tries `primary`, then `cjk_fallback`, then `generic_fallback`, so minimal Linux hosts never panic when optional `IBM Plex` weights or families are missing.

- Enforce a `12.0px` minimum font floor (`MIN_FONT_PX = 12.0`) everywhere. `OpenCodePlexTheme::clamp_font_px` maps `NaN`, infinite, negative, and sub-`12.0` inputs to `12.0`, and `OpenCodePlexTheme::clamped_font_pixels` wraps that result as `gpui::Pixels`.

## Crate boundary

`crates/nacson-gpui` owns only theme tokens, rendering, and UI interaction state. It must never depend on `nacson-ssh`, `reqwest`, or `rusqlite`.
