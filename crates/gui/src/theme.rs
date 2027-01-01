//! Color palettes matching the `PotatoDB` TUI themes.

use std::fmt;
use std::str::FromStr;

use egui::{Color32, CornerRadius, Stroke, Visuals};

/// Which color palette the GUI uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThemeChoice {
    /// Cool dark purple/blue palette.
    CatppuccinMocha,
    /// Warm earthy brown/gold palette (default).
    #[default]
    Potato,
}

impl ThemeChoice {
    /// Cycles to the other theme palette.
    #[must_use]
    pub const fn toggle(self) -> Self {
        match self {
            Self::CatppuccinMocha => Self::Potato,
            Self::Potato => Self::CatppuccinMocha,
        }
    }
}

impl fmt::Display for ThemeChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CatppuccinMocha => f.write_str("Catppuccin Mocha"),
            Self::Potato => f.write_str("Potato"),
        }
    }
}

impl FromStr for ThemeChoice {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "catppuccin" | "catppuccin-mocha" | "mocha" => Ok(Self::CatppuccinMocha),
            "potato" | "spud" => Ok(Self::Potato),
            other => Err(format!(
                "unknown theme '{other}'; expected 'catppuccin-mocha' or 'potato'"
            )),
        }
    }
}

/// Concrete RGB colors for a theme.
#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub base: Color32,
    pub mantle: Color32,
    pub crust: Color32,
    pub surface0: Color32,
    pub surface1: Color32,
    pub overlay0: Color32,
    pub subtext0: Color32,
    pub subtext1: Color32,
    pub text: Color32,
    pub accent1: Color32,
    pub accent2: Color32,
    pub error: Color32,
    pub number: Color32,
    pub success: Color32,
    pub keyword: Color32,
    pub string_lit: Color32,
    pub name: &'static str,
}

impl Palette {
    #[must_use]
    pub const fn catppuccin_mocha() -> Self {
        Self {
            base: Color32::from_rgb(30, 30, 46),
            mantle: Color32::from_rgb(24, 24, 37),
            crust: Color32::from_rgb(17, 17, 27),
            surface0: Color32::from_rgb(49, 50, 68),
            surface1: Color32::from_rgb(69, 71, 90),
            overlay0: Color32::from_rgb(108, 112, 134),
            subtext0: Color32::from_rgb(166, 173, 200),
            subtext1: Color32::from_rgb(186, 194, 222),
            text: Color32::from_rgb(205, 214, 244),
            accent1: Color32::from_rgb(180, 190, 254),
            accent2: Color32::from_rgb(203, 166, 247),
            error: Color32::from_rgb(243, 139, 168),
            number: Color32::from_rgb(250, 179, 135),
            success: Color32::from_rgb(166, 227, 161),
            keyword: Color32::from_rgb(137, 180, 250),
            string_lit: Color32::from_rgb(166, 227, 161),
            name: "Catppuccin Mocha",
        }
    }

    #[must_use]
    pub const fn potato() -> Self {
        Self {
            base: Color32::from_rgb(43, 33, 24),
            mantle: Color32::from_rgb(35, 26, 18),
            crust: Color32::from_rgb(28, 20, 13),
            surface0: Color32::from_rgb(62, 48, 35),
            surface1: Color32::from_rgb(87, 68, 50),
            overlay0: Color32::from_rgb(139, 119, 101),
            subtext0: Color32::from_rgb(186, 168, 140),
            subtext1: Color32::from_rgb(210, 195, 170),
            text: Color32::from_rgb(240, 230, 210),
            accent1: Color32::from_rgb(218, 185, 107),
            accent2: Color32::from_rgb(196, 148, 72),
            error: Color32::from_rgb(204, 85, 61),
            number: Color32::from_rgb(230, 172, 80),
            success: Color32::from_rgb(124, 165, 75),
            keyword: Color32::from_rgb(218, 185, 107),
            string_lit: Color32::from_rgb(124, 165, 75),
            name: "Potato",
        }
    }

    #[must_use]
    pub const fn from_choice(choice: ThemeChoice) -> Self {
        match choice {
            ThemeChoice::CatppuccinMocha => Self::catppuccin_mocha(),
            ThemeChoice::Potato => Self::potato(),
        }
    }
}

/// Applies the palette colors to the `egui` context visuals.
pub fn apply_palette(ctx: &egui::Context, p: Palette) {
    let mut visuals = Visuals::dark();
    visuals.panel_fill = p.base;
    visuals.window_fill = p.mantle;
    visuals.extreme_bg_color = p.crust;
    visuals.faint_bg_color = p.surface0;
    visuals.override_text_color = Some(p.text);
    visuals.hyperlink_color = p.accent1;
    visuals.warn_fg_color = p.number;
    visuals.error_fg_color = p.error;
    visuals.selection.bg_fill = p.surface1;
    visuals.selection.stroke = Stroke::new(1.0, p.accent2);

    visuals.window_stroke = Stroke::new(1.0, p.surface1);
    visuals.window_corner_radius = CornerRadius::same(6);
    visuals.menu_corner_radius = CornerRadius::same(4);

    visuals.widgets.noninteractive.bg_fill = p.base;
    visuals.widgets.noninteractive.weak_bg_fill = p.mantle;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, p.surface1);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text);

    visuals.widgets.inactive.bg_fill = p.surface0;
    visuals.widgets.inactive.weak_bg_fill = p.surface0;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, p.surface1);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.subtext1);

    visuals.widgets.hovered.bg_fill = p.surface1;
    visuals.widgets.hovered.weak_bg_fill = p.surface1;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, p.accent2);
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, p.text);

    visuals.widgets.active.bg_fill = p.surface1;
    visuals.widgets.active.weak_bg_fill = p.surface1;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0, p.accent1);
    visuals.widgets.active.fg_stroke = Stroke::new(1.0, p.accent2);

    visuals.widgets.open.bg_fill = p.surface0;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0, p.accent2);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0, p.text);

    ctx.set_visuals(visuals);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn theme_choice_round_trips_and_toggles() {
        assert_eq!("potato".parse::<ThemeChoice>(), Ok(ThemeChoice::Potato));
        assert_eq!(
            "catppuccin-mocha".parse::<ThemeChoice>(),
            Ok(ThemeChoice::CatppuccinMocha)
        );
        assert!("neon".parse::<ThemeChoice>().is_err());
        assert_eq!(ThemeChoice::Potato.toggle(), ThemeChoice::CatppuccinMocha);
        assert_eq!(ThemeChoice::CatppuccinMocha.toggle().to_string(), "Potato");
    }
}
