use std::sync::Arc;

pub const PAPER_CANVAS: u32 = 0xfdfcfc;
pub const PAPER_SURFACE_1: u32 = 0xf8f7f7;
pub const PAPER_SURFACE_2: u32 = 0xf1eeee;
pub const PAPER_SURFACE_3: u32 = 0xe7e3e3;
pub const CHARCOAL_INK: u32 = 0x201d1d;
pub const STRONG_FOCUS_BORDER: u32 = 0x646262;

pub const DARK_CANVAS: u32 = 0x161414;
pub const DARK_SURFACE_1: u32 = 0x201d1d;
pub const DARK_SURFACE_2: u32 = 0x282424;
pub const DARK_SURFACE_3: u32 = 0x302c2c;

pub const RADIUS_PX: f32 = 4.0;
pub const MIN_FONT_PX: f32 = 12.0;
pub const HAIRLINE_PX: f32 = 1.0;
pub const ACTIVE_ACCENT_BAR_PX: f32 = 3.0;

const fn rgba_percent_alpha(rgb: u32, alpha_percent: u32) -> u32 {
    let alpha = (alpha_percent * 255 + 50) / 100;
    (rgb << 8) | alpha
}

const PAPER_HAIRLINE_RGBA: u32 = rgba_percent_alpha(0x0f0000, 14);
const DARK_HAIRLINE_RGBA: u32 = rgba_percent_alpha(0xfdfcfc, 12);
const DARK_MUTED_INK: u32 = 0xa39e9e;

const ACCENT_INFO: u32 = 0x007aff;
const PAPER_SUCCESS: u32 = 0x188634;
const DARK_SUCCESS: u32 = 0x30d158;
const PAPER_WARNING: u32 = 0xb86e00;
const DARK_WARNING: u32 = 0xff9f0a;
const PAPER_DANGER: u32 = 0xd70015;
const DARK_DANGER: u32 = 0xff453a;

const PLEX_MONO: FontStack = FontStack {
    primary: "IBM Plex Mono",
    cjk_fallback: "IBM Plex Sans KR",
    generic_fallback: "monospace",
};

const PLEX_SANS: FontStack = FontStack {
    primary: "IBM Plex Sans",
    cjk_fallback: "IBM Plex Sans KR",
    generic_fallback: "sans-serif",
};

const PLEX_SERIF: FontStack = FontStack {
    primary: "IBM Plex Serif",
    cjk_fallback: "IBM Plex Sans KR",
    generic_fallback: "serif",
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThemePolarity {
    #[default]
    Paper,
    Charcoal,
}

impl ThemePolarity {
    pub const fn toggle(self) -> Self {
        match self {
            Self::Paper => Self::Charcoal,
            Self::Charcoal => Self::Paper,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FontMode {
    #[default]
    PlexSeries,
    PurePlexMono,
}

impl FontMode {
    pub const fn toggle(self) -> Self {
        match self {
            Self::PlexSeries => Self::PurePlexMono,
            Self::PurePlexMono => Self::PlexSeries,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FontStack {
    pub primary: &'static str,
    pub cjk_fallback: &'static str,
    pub generic_fallback: &'static str,
}

impl FontStack {
    pub const fn fallback_chain(&self) -> [&'static str; 3] {
        [self.primary, self.cjk_fallback, self.generic_fallback]
    }

    pub fn resolve_available(&self, installed_families: &[&str]) -> &'static str {
        for candidate in [self.primary, self.cjk_fallback] {
            if installed_families
                .iter()
                .any(|family| family.eq_ignore_ascii_case(candidate))
            {
                return candidate;
            }
        }
        self.generic_fallback
    }

    pub fn to_gpui_font(&self, weight: gpui::FontWeight) -> gpui::Font {
        gpui::Font {
            family: self.primary.into(),
            features: gpui::FontFeatures::default(),
            fallbacks: Some(gpui::FontFallbacks::from_fonts(vec![
                self.cjk_fallback.to_owned(),
                self.generic_fallback.to_owned(),
            ])),
            weight,
            style: gpui::FontStyle::Normal,
        }
    }

    pub fn to_gpui_tabular_font(&self, weight: gpui::FontWeight) -> gpui::Font {
        let mut font = self.to_gpui_font(weight);
        font.features = gpui::FontFeatures(Arc::new(vec![("tnum".to_owned(), 1)]));
        font
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OpenCodePlexTheme {
    pub canvas_rgb: u32,
    pub surface_1_rgb: u32,
    pub surface_2_rgb: u32,
    pub surface_3_rgb: u32,
    pub ink_rgb: u32,
    pub muted_ink_rgb: u32,
    pub primary_rgb: u32,
    pub focus_border_rgb: u32,
    pub hairline_rgba: u32,
    pub info_rgb: u32,
    pub success_rgb: u32,
    pub warning_rgb: u32,
    pub danger_rgb: u32,
    pub radius_px: f32,
    pub polarity: ThemePolarity,
    pub font_mode: FontMode,
}

impl Default for OpenCodePlexTheme {
    fn default() -> Self {
        Self::new(ThemePolarity::Paper, FontMode::PlexSeries)
    }
}

impl OpenCodePlexTheme {
    pub const fn new(polarity: ThemePolarity, font_mode: FontMode) -> Self {
        match polarity {
            ThemePolarity::Paper => Self {
                canvas_rgb: PAPER_CANVAS,
                surface_1_rgb: PAPER_SURFACE_1,
                surface_2_rgb: PAPER_SURFACE_2,
                surface_3_rgb: PAPER_SURFACE_3,
                ink_rgb: CHARCOAL_INK,
                muted_ink_rgb: STRONG_FOCUS_BORDER,
                primary_rgb: CHARCOAL_INK,
                focus_border_rgb: STRONG_FOCUS_BORDER,
                hairline_rgba: PAPER_HAIRLINE_RGBA,
                info_rgb: ACCENT_INFO,
                success_rgb: PAPER_SUCCESS,
                warning_rgb: PAPER_WARNING,
                danger_rgb: PAPER_DANGER,
                radius_px: RADIUS_PX,
                polarity,
                font_mode,
            },
            ThemePolarity::Charcoal => Self {
                canvas_rgb: DARK_CANVAS,
                surface_1_rgb: DARK_SURFACE_1,
                surface_2_rgb: DARK_SURFACE_2,
                surface_3_rgb: DARK_SURFACE_3,
                ink_rgb: PAPER_CANVAS,
                muted_ink_rgb: DARK_MUTED_INK,
                primary_rgb: PAPER_CANVAS,
                focus_border_rgb: STRONG_FOCUS_BORDER,
                hairline_rgba: DARK_HAIRLINE_RGBA,
                info_rgb: ACCENT_INFO,
                success_rgb: DARK_SUCCESS,
                warning_rgb: DARK_WARNING,
                danger_rgb: DARK_DANGER,
                radius_px: RADIUS_PX,
                polarity,
                font_mode,
            },
        }
    }

    pub const fn chrome_font(&self) -> FontStack {
        PLEX_MONO
    }

    pub const fn prose_font(&self) -> FontStack {
        match self.font_mode {
            FontMode::PlexSeries => PLEX_SANS,
            FontMode::PurePlexMono => PLEX_MONO,
        }
    }

    pub const fn callout_font(&self) -> FontStack {
        match self.font_mode {
            FontMode::PlexSeries => PLEX_SERIF,
            FontMode::PurePlexMono => PLEX_MONO,
        }
    }

    pub fn clamp_font_px(px: f32) -> f32 {
        if !px.is_finite() || px < MIN_FONT_PX {
            MIN_FONT_PX
        } else {
            px
        }
    }

    pub fn canvas_color(&self) -> gpui::Rgba {
        gpui::rgb(self.canvas_rgb)
    }

    pub fn surface_1_color(&self) -> gpui::Rgba {
        gpui::rgb(self.surface_1_rgb)
    }

    pub fn surface_2_color(&self) -> gpui::Rgba {
        gpui::rgb(self.surface_2_rgb)
    }

    pub fn surface_3_color(&self) -> gpui::Rgba {
        gpui::rgb(self.surface_3_rgb)
    }

    pub fn ink_color(&self) -> gpui::Rgba {
        gpui::rgb(self.ink_rgb)
    }

    pub fn muted_ink_color(&self) -> gpui::Rgba {
        gpui::rgb(self.muted_ink_rgb)
    }

    pub fn primary_color(&self) -> gpui::Rgba {
        gpui::rgb(self.primary_rgb)
    }

    pub fn hairline_color(&self) -> gpui::Rgba {
        gpui::rgba(self.hairline_rgba)
    }

    pub fn focus_border_color(&self) -> gpui::Rgba {
        gpui::rgb(self.focus_border_rgb)
    }

    pub fn info_color(&self) -> gpui::Rgba {
        gpui::rgb(self.info_rgb)
    }

    pub fn success_color(&self) -> gpui::Rgba {
        gpui::rgb(self.success_rgb)
    }

    pub fn warning_color(&self) -> gpui::Rgba {
        gpui::rgb(self.warning_rgb)
    }

    pub fn danger_color(&self) -> gpui::Rgba {
        gpui::rgb(self.danger_rgb)
    }

    pub fn corner_radius(&self) -> gpui::Pixels {
        gpui::px(self.radius_px)
    }

    pub fn hairline_width() -> gpui::Pixels {
        gpui::px(HAIRLINE_PX)
    }

    pub fn active_accent_bar_width() -> gpui::Pixels {
        gpui::px(ACTIVE_ACCENT_BAR_PX)
    }

    pub fn clamped_font_pixels(px: f32) -> gpui::Pixels {
        gpui::px(Self::clamp_font_px(px))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opencode_plex_theme_enforces_token_hexes_font_modes_and_12px_floor() {
        let series = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        assert_eq!(series.canvas_rgb, 0xfdfcfc);
        assert_eq!(series.primary_rgb, 0x201d1d);
        assert_eq!(series.radius_px, 4.0);
        assert_eq!(series.chrome_font().primary, "IBM Plex Mono");
        assert_eq!(series.chrome_font().cjk_fallback, "IBM Plex Sans KR");
        assert_eq!(series.prose_font().primary, "IBM Plex Sans");
        assert_eq!(series.callout_font().primary, "IBM Plex Serif");

        let mono_only = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
        assert_eq!(mono_only.canvas_rgb, 0x161414);
        assert_eq!(mono_only.prose_font().primary, "IBM Plex Mono");
        assert_eq!(OpenCodePlexTheme::clamp_font_px(9.5), 12.0);
    }

    #[test]
    fn surface_ladders_hairlines_and_semantic_accents_match_both_polarities() {
        let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        assert_eq!(paper.canvas_rgb, PAPER_CANVAS);
        assert_eq!(paper.surface_1_rgb, PAPER_SURFACE_1);
        assert_eq!(paper.surface_2_rgb, PAPER_SURFACE_2);
        assert_eq!(paper.surface_3_rgb, PAPER_SURFACE_3);
        assert_eq!(paper.ink_rgb, CHARCOAL_INK);
        assert_eq!(paper.muted_ink_rgb, STRONG_FOCUS_BORDER);
        assert_eq!(paper.focus_border_rgb, STRONG_FOCUS_BORDER);
        assert_eq!(paper.hairline_rgba, 0x0f00_0024);
        assert_eq!(paper.info_rgb, 0x007aff);
        assert_eq!(paper.success_rgb, 0x188634);
        assert_eq!(paper.warning_rgb, 0xb86e00);
        assert_eq!(paper.danger_rgb, 0xd70015);
        assert_eq!(HAIRLINE_PX, 1.0);
        assert_eq!(ACTIVE_ACCENT_BAR_PX, 3.0);
        assert_eq!(RADIUS_PX, 4.0);
        assert_eq!(MIN_FONT_PX, 12.0);

        let dark = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PlexSeries);
        assert_eq!(dark.canvas_rgb, DARK_CANVAS);
        assert_eq!(dark.surface_1_rgb, DARK_SURFACE_1);
        assert_eq!(dark.surface_2_rgb, DARK_SURFACE_2);
        assert_eq!(dark.surface_3_rgb, DARK_SURFACE_3);
        assert_eq!(dark.ink_rgb, PAPER_CANVAS);
        assert_eq!(dark.muted_ink_rgb, 0xa39e9e);
        assert_eq!(dark.primary_rgb, PAPER_CANVAS);
        assert_eq!(dark.focus_border_rgb, STRONG_FOCUS_BORDER);
        assert_eq!(dark.hairline_rgba, 0xfdfc_fc1f);
        assert_eq!(dark.info_rgb, 0x007aff);
        assert_eq!(dark.success_rgb, 0x30d158);
        assert_eq!(dark.warning_rgb, 0xff9f0a);
        assert_eq!(dark.danger_rgb, 0xff453a);
    }

    #[test]
    fn toggles_switch_polarity_and_font_mode_without_losing_state() {
        assert_eq!(ThemePolarity::Paper.toggle(), ThemePolarity::Charcoal);
        assert_eq!(ThemePolarity::Charcoal.toggle(), ThemePolarity::Paper);
        assert_eq!(FontMode::PlexSeries.toggle(), FontMode::PurePlexMono);
        assert_eq!(FontMode::PurePlexMono.toggle(), FontMode::PlexSeries);
    }

    #[test]
    fn font_stack_fallback_handles_missing_primary_and_cjk_families() {
        let series = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        let chrome = series.chrome_font();
        assert_eq!(
            chrome.fallback_chain(),
            ["IBM Plex Mono", "IBM Plex Sans KR", "monospace"]
        );
        assert_eq!(
            chrome.resolve_available(&["IBM Plex Mono", "IBM Plex Sans KR"]),
            "IBM Plex Mono"
        );
        assert_eq!(
            chrome.resolve_available(&["IBM Plex Sans KR"]),
            "IBM Plex Sans KR"
        );
        assert_eq!(chrome.resolve_available(&["DejaVu Sans"]), "monospace");
        assert_eq!(chrome.resolve_available(&[]), "monospace");

        let mono = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
        assert_eq!(
            mono.callout_font().fallback_chain(),
            ["IBM Plex Mono", "IBM Plex Sans KR", "monospace"]
        );
        assert_eq!(
            series.prose_font().fallback_chain(),
            ["IBM Plex Sans", "IBM Plex Sans KR", "sans-serif"]
        );
        assert_eq!(
            series.callout_font().fallback_chain(),
            ["IBM Plex Serif", "IBM Plex Sans KR", "serif"]
        );
    }

    #[test]
    fn clamp_font_px_guards_non_finite_negative_and_below_floor_values() {
        assert_eq!(OpenCodePlexTheme::clamp_font_px(f32::NAN), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(f32::NEG_INFINITY), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(f32::INFINITY), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(-4.0), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(0.0), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(11.99), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(12.0), 12.0);
        assert_eq!(OpenCodePlexTheme::clamp_font_px(14.5), 14.5);
    }

    #[test]
    fn gpui_helpers_convert_hex_tokens_and_dimensions_accurately() {
        let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        assert_eq!(paper.canvas_color(), gpui::rgb(PAPER_CANVAS));
        assert_eq!(paper.surface_1_color(), gpui::rgb(PAPER_SURFACE_1));
        assert_eq!(paper.surface_2_color(), gpui::rgb(PAPER_SURFACE_2));
        assert_eq!(paper.surface_3_color(), gpui::rgb(PAPER_SURFACE_3));
        assert_eq!(paper.ink_color(), gpui::rgb(CHARCOAL_INK));
        assert_eq!(paper.muted_ink_color(), gpui::rgb(STRONG_FOCUS_BORDER));
        assert_eq!(paper.primary_color(), gpui::rgb(CHARCOAL_INK));
        assert_eq!(paper.hairline_color(), gpui::rgba(0x0f00_0024));
        assert_eq!(paper.focus_border_color(), gpui::rgb(STRONG_FOCUS_BORDER));
        assert_eq!(paper.info_color(), gpui::rgb(0x007aff));
        assert_eq!(paper.success_color(), gpui::rgb(0x188634));
        assert_eq!(paper.warning_color(), gpui::rgb(0xb86e00));
        assert_eq!(paper.danger_color(), gpui::rgb(0xd70015));
        assert_eq!(paper.corner_radius(), gpui::px(4.0));
        assert_eq!(OpenCodePlexTheme::hairline_width(), gpui::px(1.0));
        assert_eq!(OpenCodePlexTheme::active_accent_bar_width(), gpui::px(3.0));
        assert_eq!(OpenCodePlexTheme::clamped_font_pixels(9.0), gpui::px(12.0));
        assert_eq!(OpenCodePlexTheme::clamped_font_pixels(15.0), gpui::px(15.0));

        let regular = paper.chrome_font().to_gpui_font(gpui::FontWeight::NORMAL);
        assert_eq!(regular.family.as_ref(), "IBM Plex Mono");
        assert_eq!(
            regular.fallbacks.as_ref().map(|f| f.fallback_list()),
            Some(
                [
                    "IBM Plex Sans KR".to_owned(),
                    "monospace".to_owned(),
                ]
                .as_slice()
            )
        );
        assert!(regular.features.tag_value_list().is_empty());

        let tabular = paper
            .chrome_font()
            .to_gpui_tabular_font(gpui::FontWeight::SEMIBOLD);
        assert_eq!(tabular.weight, gpui::FontWeight::SEMIBOLD);
        assert_eq!(
            tabular.features.tag_value_list(),
            [("tnum".to_owned(), 1)].as_slice()
        );
    }
}
