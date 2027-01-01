//! Embedded `JetBrains Mono Nerd Font` configuration with ligatures enabled.

use std::sync::Arc;

use egui::{FontData, FontDefinitions, FontFamily};

const FONT_NAME: &str = "jetbrains_mono_nf";

/// `JetBrainsMonoNerdFont-Regular.ttf` (with `calt` and `liga` OpenType ligature tables).
///
/// Licensed under SIL OFL 1.1; vendored under `crates/gui/assets/fonts/`.
const JETBRAINS_MONO_NERD_FONT: &[u8] =
    include_bytes!("../assets/fonts/JetBrainsMonoNerdFont-Regular.ttf");

/// Builds [`FontDefinitions`] with `JetBrains` Mono Nerd Font as the default font for all text.
///
/// `epaint` shapes text using `harfrust`, which enables OpenType `calt` and `liga` features by
/// default, so `JetBrains` Mono coding ligatures render automatically within each shaping run.
/// Existing default fonts are kept as fallbacks for emojis and rare Unicode symbols.
#[must_use]
pub fn font_definitions() -> FontDefinitions {
    let mut fonts = FontDefinitions::default();
    fonts.font_data.insert(
        FONT_NAME.to_owned(),
        Arc::new(FontData::from_static(JETBRAINS_MONO_NERD_FONT)),
    );

    fonts
        .families
        .entry(FontFamily::Monospace)
        .or_default()
        .insert(0, FONT_NAME.to_owned());
    fonts
        .families
        .entry(FontFamily::Proportional)
        .or_default()
        .insert(0, FONT_NAME.to_owned());

    fonts
}

/// Installs the vendored `JetBrains` Mono Nerd Font on the `egui` context.
pub fn install_fonts(ctx: &egui::Context) {
    ctx.set_fonts(font_definitions());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_font_is_sfnt_with_ligature_tables() {
        assert_eq!(
            &JETBRAINS_MONO_NERD_FONT[..4],
            &[0x00, 0x01, 0x00, 0x00],
            "expected TrueType sfnt header"
        );
        let has_subtable = |needle: &[u8; 4]| {
            JETBRAINS_MONO_NERD_FONT
                .windows(4)
                .any(|w| w == needle.as_slice())
        };
        assert!(has_subtable(b"calt"), "font must include calt ligatures");
        assert!(has_subtable(b"liga"), "font must include liga ligatures");
    }

    #[test]
    fn font_definitions_sets_primary_for_both_families() {
        let defs = font_definitions();
        assert!(defs.font_data.contains_key(FONT_NAME));
        assert_eq!(
            defs.families
                .get(&FontFamily::Monospace)
                .and_then(|v| v.first())
                .map(String::as_str),
            Some(FONT_NAME)
        );
        assert_eq!(
            defs.families
                .get(&FontFamily::Proportional)
                .and_then(|v| v.first())
                .map(String::as_str),
            Some(FONT_NAME)
        );
    }
}
