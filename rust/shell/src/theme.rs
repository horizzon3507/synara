//! Synara's exact palette, extracted from upstream apps/web/src/index.css.
//! Dark-first. Colors use rune's hex constructor (sRGB in, linear out).

use rune::Color;

pub fn c(hex: &str) -> Color {
    rune::color::hex(hex).unwrap_or(Color::TRANSPARENT)
}

pub struct Synara {
    pub background: Color,
    pub foreground: Color,
    pub card: Color,
    pub muted_foreground: Color,
    pub border: Color,
    pub input_border: Color,
    pub accent_blue: Color,
    pub accent_orange: Color,
    pub button_secondary_hover: Color,
    pub chip_fill: Color,
}

pub fn dark() -> Synara {
    Synara {
        // upstream dark --background
        background: c("#0e0e0e"),
        // neutral-100
        foreground: c("#f5f5f5"),
        // upstream dark card/popover: background mixed with 1% white
        card: c("#0f0f0f"),
        // upstream dark muted foreground (neutral-500 toward white)
        muted_foreground: c("#7f7f7f"),
        // upstream dark border: white at 4%
        border: c("#ffffff0a"),
        // upstream dark input: white at 5%
        input_border: c("#ffffff0d"),
        // coral accent
        accent_blue: c("#f2612d"),
        accent_orange: c("#f2612d"),
        button_secondary_hover: c("#ffffff10"),
        chip_fill: c("#ffffff0a"),
    }
}

pub fn light() -> Synara {
    Synara {
        // upstream light --background / neutral-800 foreground
        background: c("#fcfcfc"),
        foreground: c("#262626"),
        card: c("#ffffff"),
        // upstream light muted foreground (neutral-500 toward black)
        muted_foreground: c("#686868"),
        // upstream light border/input: black at 5% and 6%
        border: c("#0000000d"),
        input_border: c("#0000000f"),
        accent_blue: c("#c74614"),
        accent_orange: c("#c74614"),
        button_secondary_hover: c("#0000000a"),
        chip_fill: c("#00000008"),
    }
}

pub fn of(dark_theme: bool) -> Synara {
    if dark_theme {
        dark()
    } else {
        light()
    }
}
