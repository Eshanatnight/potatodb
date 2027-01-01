//! Color palettes matching the `PotatoDB` minimal GUI mockups.

use std::fmt;
use std::str::FromStr;

use egui::{Color32, CornerRadius, Margin, Stroke, Visuals};
use serde::{Deserialize, Serialize};

/// Which color palette the GUI uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThemeChoice {
    /// Warm espresso dark palette (default).
    #[default]
    Potato,
    /// Cool dark slate palette with soft lavender accents.
    CatppuccinMocha,
    /// Warm paper light palette with restrained ochre accents.
    EditorialLight,
}

impl ThemeChoice {
    /// Cycles through the available theme palettes.
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Potato => Self::CatppuccinMocha,
            Self::CatppuccinMocha => Self::EditorialLight,
            Self::EditorialLight => Self::Potato,
        }
    }

    /// Short icon glyph representing the active theme in the title bar.
    #[must_use]
    pub const fn glyph(self) -> &'static str {
        match self {
            Self::Potato => "◐",
            Self::CatppuccinMocha => "☾",
            Self::EditorialLight => "☀",
        }
    }
}

impl fmt::Display for ThemeChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CatppuccinMocha => f.write_str("Catppuccin Mocha"),
            Self::Potato => f.write_str("Potato"),
            Self::EditorialLight => f.write_str("Editorial Light"),
        }
    }
}

impl FromStr for ThemeChoice {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "catppuccin" | "catppuccin-mocha" | "mocha" => Ok(Self::CatppuccinMocha),
            "potato" | "spud" => Ok(Self::Potato),
            "light" | "editorial" | "editorial-light" | "paper" => Ok(Self::EditorialLight),
            other => Err(format!(
                "unknown theme '{other}'; expected 'potato', 'catppuccin-mocha', or 'editorial-light'"
            )),
        }
    }
}

/// Concrete RGB colors and visual tokens for a theme.
#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub is_light: bool,
    pub base: Color32,
    pub mantle: Color32,
    pub crust: Color32,
    pub border: Color32,
    pub surface0: Color32,
    pub surface1: Color32,
    pub overlay0: Color32,
    pub subtext0: Color32,
    pub subtext1: Color32,
    pub text: Color32,
    pub accent1: Color32,
    pub accent2: Color32,
    pub run_bg: Color32,
    pub run_fg: Color32,
    pub error: Color32,
    pub number: Color32,
    pub success: Color32,
    pub success_pill_bg: Color32,
    pub keyword: Color32,
    pub string_lit: Color32,
    pub name: &'static str,
}

impl Palette {
    #[must_use]
    pub const fn potato() -> Self {
        Self {
            is_light: false,
            base: Color32::from_rgb(43, 33, 24),
            mantle: Color32::from_rgb(35, 26, 18),
            crust: Color32::from_rgb(28, 20, 13),
            border: Color32::from_rgb(62, 48, 35),
            surface0: Color32::from_rgb(53, 40, 28),
            surface1: Color32::from_rgb(71, 54, 38),
            overlay0: Color32::from_rgb(139, 119, 101),
            subtext0: Color32::from_rgb(186, 168, 140),
            subtext1: Color32::from_rgb(210, 195, 170),
            text: Color32::from_rgb(240, 230, 210),
            accent1: Color32::from_rgb(218, 185, 107),
            accent2: Color32::from_rgb(218, 185, 107),
            run_bg: Color32::from_rgb(218, 185, 107),
            run_fg: Color32::from_rgb(28, 20, 13),
            error: Color32::from_rgb(214, 96, 73),
            number: Color32::from_rgb(230, 172, 80),
            success: Color32::from_rgb(124, 165, 75),
            success_pill_bg: Color32::from_rgb(49, 57, 34),
            keyword: Color32::from_rgb(218, 185, 107),
            string_lit: Color32::from_rgb(124, 165, 75),
            name: "Potato",
        }
    }

    #[must_use]
    pub const fn catppuccin_mocha() -> Self {
        Self {
            is_light: false,
            base: Color32::from_rgb(30, 30, 46),
            mantle: Color32::from_rgb(24, 24, 37),
            crust: Color32::from_rgb(17, 17, 27),
            border: Color32::from_rgb(49, 50, 68),
            surface0: Color32::from_rgb(40, 41, 56),
            surface1: Color32::from_rgb(69, 71, 90),
            overlay0: Color32::from_rgb(108, 112, 134),
            subtext0: Color32::from_rgb(166, 173, 200),
            subtext1: Color32::from_rgb(186, 194, 222),
            text: Color32::from_rgb(205, 214, 244),
            accent1: Color32::from_rgb(180, 190, 254),
            accent2: Color32::from_rgb(203, 166, 247),
            run_bg: Color32::from_rgb(203, 166, 247),
            run_fg: Color32::from_rgb(17, 17, 27),
            error: Color32::from_rgb(243, 139, 168),
            number: Color32::from_rgb(250, 179, 135),
            success: Color32::from_rgb(166, 227, 161),
            success_pill_bg: Color32::from_rgb(40, 56, 48),
            keyword: Color32::from_rgb(137, 180, 250),
            string_lit: Color32::from_rgb(166, 227, 161),
            name: "Catppuccin Mocha",
        }
    }

    #[must_use]
    pub const fn editorial_light() -> Self {
        Self {
            is_light: true,
            base: Color32::from_rgb(255, 255, 255),
            mantle: Color32::from_rgb(250, 247, 242),
            crust: Color32::from_rgb(242, 237, 228),
            border: Color32::from_rgb(230, 223, 213),
            surface0: Color32::from_rgb(244, 239, 230),
            surface1: Color32::from_rgb(235, 227, 213),
            overlay0: Color32::from_rgb(163, 152, 140),
            subtext0: Color32::from_rgb(133, 122, 111),
            subtext1: Color32::from_rgb(87, 79, 71),
            text: Color32::from_rgb(43, 37, 32),
            accent1: Color32::from_rgb(181, 131, 45),
            accent2: Color32::from_rgb(181, 131, 45),
            run_bg: Color32::from_rgb(43, 37, 32),
            run_fg: Color32::from_rgb(255, 255, 255),
            error: Color32::from_rgb(184, 58, 45),
            number: Color32::from_rgb(158, 93, 27),
            success: Color32::from_rgb(79, 122, 56),
            success_pill_bg: Color32::from_rgb(234, 241, 227),
            keyword: Color32::from_rgb(138, 95, 20),
            string_lit: Color32::from_rgb(79, 122, 56),
            name: "Editorial Light",
        }
    }

    #[must_use]
    pub const fn from_choice(choice: ThemeChoice) -> Self {
        match choice {
            ThemeChoice::CatppuccinMocha => Self::catppuccin_mocha(),
            ThemeChoice::Potato => Self::potato(),
            ThemeChoice::EditorialLight => Self::editorial_light(),
        }
    }
}

/// Applies the palette colors and minimal spacing to the `egui` context.
pub fn apply_palette(ctx: &egui::Context, p: Palette) {
    let mut visuals = if p.is_light {
        Visuals::light()
    } else {
        Visuals::dark()
    };
    visuals.panel_fill = p.base;
    visuals.window_fill = p.mantle;
    visuals.extreme_bg_color = p.base;
    visuals.faint_bg_color = p.surface0;
    visuals.override_text_color = Some(p.text);
    visuals.hyperlink_color = p.accent1;
    visuals.warn_fg_color = p.number;
    visuals.error_fg_color = p.error;
    visuals.selection.bg_fill = p.surface1;
    visuals.selection.stroke = Stroke::new(1.0, p.accent2);

    visuals.window_stroke = Stroke::new(1.0, p.border);
    visuals.window_corner_radius = CornerRadius::same(10);
    visuals.menu_corner_radius = CornerRadius::same(8);

    visuals.widgets.noninteractive.bg_fill = p.base;
    visuals.widgets.noninteractive.weak_bg_fill = p.mantle;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, p.border);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.noninteractive.corner_radius = CornerRadius::same(6);

    visuals.widgets.inactive.bg_fill = p.surface0;
    visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, p.border);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.subtext1);
    visuals.widgets.inactive.corner_radius = CornerRadius::same(6);

    visuals.widgets.hovered.bg_fill = p.surface1;
    visuals.widgets.hovered.weak_bg_fill = p.surface0;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, p.surface1);
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.hovered.corner_radius = CornerRadius::same(6);

    visuals.widgets.active.bg_fill = p.surface1;
    visuals.widgets.active.weak_bg_fill = p.surface1;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0, p.accent2);
    visuals.widgets.active.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.active.corner_radius = CornerRadius::same(6);

    visuals.widgets.open.bg_fill = p.surface0;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0, p.accent2);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.open.corner_radius = CornerRadius::same(6);

    ctx.set_visuals(visuals);
    ctx.global_style_mut(|style| {
        style.spacing.item_spacing = egui::vec2(8.0, 6.0);
        style.spacing.button_padding = egui::vec2(10.0, 5.0);
        style.spacing.window_margin = Margin::same(16);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn theme_choice_round_trips_and_cycles() {
        assert_eq!("potato".parse::<ThemeChoice>(), Ok(ThemeChoice::Potato));
        assert_eq!(
            "catppuccin-mocha".parse::<ThemeChoice>(),
            Ok(ThemeChoice::CatppuccinMocha)
        );
        assert_eq!(
            "editorial-light".parse::<ThemeChoice>(),
            Ok(ThemeChoice::EditorialLight)
        );
        assert!("neon".parse::<ThemeChoice>().is_err());
        assert_eq!(ThemeChoice::Potato.next(), ThemeChoice::CatppuccinMocha);
        assert_eq!(
            ThemeChoice::CatppuccinMocha.next(),
            ThemeChoice::EditorialLight
        );
        assert_eq!(ThemeChoice::EditorialLight.next(), ThemeChoice::Potato);
    }
}
