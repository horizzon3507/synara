//! Linux desktop integration that is independent from the windowing toolkit:
//! Wayland/X11 window identity inputs, Hyprland translucency detection, and
//! the same color-scheme fallbacks Linux browsers use when the XDG portal is
//! not answering yet. File reads and command probes happen once at startup;
//! live portal changes arrive through `rune::desktop_setting`.

use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WindowTranslucency {
    Native,
    Compositor,
    Opaque,
}

pub(crate) fn parse_hyprland_blur_enabled(output: &str) -> Option<bool> {
    let value: serde_json::Value = serde_json::from_str(output).ok()?;
    if let Some(enabled) = value.get("option").and_then(|v| v.as_str()) {
        if let Some(parsed) = parse_boolish(enabled) {
            return Some(parsed);
        }
    }
    if let Some(enabled) = value.get("int").and_then(|v| v.as_i64()) {
        return Some(enabled != 0);
    }
    if let Some(enabled) = value.get("enabled").and_then(|v| v.as_bool()) {
        return Some(enabled);
    }
    if let Some(enabled) = value.get("value") {
        return match enabled {
            serde_json::Value::Bool(v) => Some(*v),
            serde_json::Value::Number(v) => v.as_i64().map(|v| v != 0),
            serde_json::Value::String(v) => parse_boolish(v),
            _ => None,
        };
    }
    None
}

fn parse_boolish(value: &str) -> Option<bool> {
    match value
        .trim()
        .trim_matches(['\'', '"'])
        .to_ascii_lowercase()
        .as_str()
    {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn hyprland_session(
    instance_signature: Option<&str>,
    current_desktop: Option<&str>,
) -> bool {
    if instance_signature.is_some_and(|v| !v.trim().is_empty()) {
        return true;
    }
    current_desktop.is_some_and(|desktop| {
        desktop
            .split([':', ';', ','])
            .any(|part| part.trim().eq_ignore_ascii_case("hyprland"))
    })
}

pub(crate) fn resolve_window_translucency(
    platform: &str,
    hyprland_instance: Option<&str>,
    current_desktop: Option<&str>,
    hyprland_blur: Option<bool>,
) -> WindowTranslucency {
    match platform {
        "macos" => WindowTranslucency::Native,
        "linux"
            if hyprland_session(hyprland_instance, current_desktop)
                && hyprland_blur == Some(true) =>
        {
            WindowTranslucency::Compositor
        }
        _ => WindowTranslucency::Opaque,
    }
}

fn read_hyprland_blur_enabled() -> Option<bool> {
    let output = std::process::Command::new("hyprctl")
        .args(["-j", "getoption", "decoration:blur:enabled"])
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| parse_hyprland_blur_enabled(&String::from_utf8_lossy(&output.stdout)))
        .flatten()
}

pub(crate) fn window_translucency() -> WindowTranslucency {
    let instance = std::env::var("HYPRLAND_INSTANCE_SIGNATURE").ok();
    let desktop = std::env::var("XDG_CURRENT_DESKTOP").ok();
    let blur = if hyprland_session(instance.as_deref(), desktop.as_deref()) {
        read_hyprland_blur_enabled()
    } else {
        None
    };
    resolve_window_translucency(
        std::env::consts::OS,
        instance.as_deref(),
        desktop.as_deref(),
        blur,
    )
}

pub(crate) fn gtk_theme_is_dark(name: &str) -> bool {
    let trimmed = name.trim().trim_matches(['\'', '"']);
    let lower = trimmed.to_ascii_lowercase();
    lower.ends_with("-dark") || lower.ends_with(":dark") || lower == "dark"
}

pub(crate) fn resolve_gsettings_dark(
    color_scheme: Option<&str>,
    gtk_theme: Option<&str>,
) -> Option<bool> {
    if let Some(raw) = color_scheme {
        let value = raw.trim().trim_matches(['\'', '"']);
        if value.eq_ignore_ascii_case("prefer-dark") {
            return Some(true);
        }
        if value.eq_ignore_ascii_case("prefer-light") {
            return Some(false);
        }
        if value.eq_ignore_ascii_case("default") {
            return Some(gtk_theme.is_some_and(gtk_theme_is_dark));
        }
    }
    gtk_theme.and_then(|theme| gtk_theme_is_dark(theme).then_some(true))
}

pub(crate) fn parse_gtk_settings_ini_dark(contents: &str) -> Option<bool> {
    let contents = contents.strip_prefix('\u{feff}').unwrap_or(contents);
    let mut in_settings = false;
    let mut theme_dark = None;
    for line in contents.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(section) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            in_settings = section.trim().eq_ignore_ascii_case("Settings");
            continue;
        }
        if !in_settings {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("gtk-application-prefer-dark-theme") {
            if value == "1"
                || value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("yes")
            {
                return Some(true);
            }
            if value == "0"
                || value.eq_ignore_ascii_case("false")
                || value.eq_ignore_ascii_case("no")
            {
                return Some(false);
            }
        } else if key.eq_ignore_ascii_case("gtk-theme-name") && gtk_theme_is_dark(value) {
            theme_dark = Some(true);
        }
    }
    theme_dark
}

fn parse_rgb_triplet(value: &str) -> Option<(u8, u8, u8)> {
    let mut parts = value.split(',').map(|s| s.trim().parse::<u8>().ok());
    let (r, g, b) = (parts.next()??, parts.next()??, parts.next()??);
    if parts.next().is_some() {
        return None;
    }
    Some((r, g, b))
}

pub(crate) fn parse_kdeglobals_dark(contents: &str) -> Option<bool> {
    let contents = contents.strip_prefix('\u{feff}').unwrap_or(contents);
    enum Section {
        Other,
        General,
        ColorsWindow,
    }
    let mut section = Section::Other;
    let mut named_scheme = None;
    for line in contents.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(next) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            section = match next.trim() {
                "General" => Section::General,
                "Colors:Window" => Section::ColorsWindow,
                _ => Section::Other,
            };
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match section {
            Section::ColorsWindow if key.trim() == "BackgroundNormal" => {
                if let Some((r, g, b)) = parse_rgb_triplet(value.trim()) {
                    let luma =
                        299u32 * u32::from(r) + 587u32 * u32::from(g) + 114u32 * u32::from(b);
                    return Some(luma < 128_000);
                }
            }
            Section::General if key.trim() == "ColorScheme" => {
                let lower = value.trim().to_ascii_lowercase();
                if lower.contains("dark") {
                    named_scheme = Some(true);
                } else if lower.contains("light") {
                    named_scheme = Some(false);
                }
            }
            _ => {}
        }
    }
    named_scheme
}

pub(crate) fn resolve_color_scheme_fallback(
    is_kde: bool,
    kdeglobals: impl FnOnce() -> Option<bool>,
    gsettings: impl FnOnce() -> Option<bool>,
    gtk_ini: impl FnOnce() -> Option<bool>,
) -> Option<bool> {
    if is_kde {
        kdeglobals().or_else(gtk_ini)
    } else {
        gsettings().or_else(gtk_ini).or_else(kdeglobals)
    }
}

fn xdg_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })
}

fn read_gtk_settings_ini_dark() -> Option<bool> {
    let config = xdg_config_home()?;
    for dir in ["gtk-4.0", "gtk-3.0"] {
        if let Ok(contents) = std::fs::read_to_string(config.join(dir).join("settings.ini")) {
            if let Some(dark) = parse_gtk_settings_ini_dark(&contents) {
                return Some(dark);
            }
        }
    }
    None
}

fn read_kdeglobals_dark() -> Option<bool> {
    let config = xdg_config_home()?;
    std::fs::read_to_string(config.join("kdeglobals"))
        .ok()
        .as_deref()
        .and_then(parse_kdeglobals_dark)
}

fn read_gsetting(key: &str) -> Option<String> {
    let output = std::process::Command::new("gsettings")
        .args(["get", "org.gnome.desktop.interface", key])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (!value.is_empty()).then_some(value)
}

fn read_gsettings_dark() -> Option<bool> {
    let scheme = read_gsetting("color-scheme");
    let gtk_theme = read_gsetting("gtk-theme");
    resolve_gsettings_dark(scheme.as_deref(), gtk_theme.as_deref())
}

pub(crate) fn read_color_scheme_fallback() -> Option<bool> {
    let is_kde = std::env::var("XDG_CURRENT_DESKTOP")
        .unwrap_or_default()
        .split([':', ';', ','])
        .any(|part| part.trim().eq_ignore_ascii_case("kde"));
    resolve_color_scheme_fallback(
        is_kde,
        read_kdeglobals_dark,
        read_gsettings_dark,
        read_gtk_settings_ini_dark,
    )
}

fn executable_in_path(name: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|dir| dir.join(name).is_file()))
}

/// Open an already validated http(s) URL with the platform's user-facing
/// browser handler. Linux desktops expose this through xdg-open; `gio open`
/// is the fallback on minimal images without xdg-utils.
pub(crate) fn open_external_url(url: &str) -> bool {
    if cfg!(target_os = "macos") {
        return std::process::Command::new("open").arg(url).spawn().is_ok();
    }
    if cfg!(target_os = "windows") {
        return std::process::Command::new("rundll32")
            .arg("url.dll,FileProtocolHandler")
            .arg(url)
            .spawn()
            .is_ok();
    }
    if executable_in_path("xdg-open") {
        return std::process::Command::new("xdg-open")
            .arg(url)
            .spawn()
            .is_ok();
    }
    if executable_in_path("gio") {
        return std::process::Command::new("gio")
            .arg("open")
            .arg(url)
            .spawn()
            .is_ok();
    }
    false
}

pub(crate) fn power_management_caption() -> &'static str {
    if cfg!(target_os = "macos") {
        "Uses macOS caffeinate. On: Keep this computer awake at all times. Agent: Keep this computer awake while an agent is working. Off: Let the system sleep normally."
    } else if cfg!(target_os = "linux") {
        "Uses the Linux idle-inhibit backend when available. On: Keep this computer awake at all times. Agent: Keep this computer awake while an agent is working. Off: Let the system sleep normally."
    } else {
        "On: Keep this computer awake at all times. Agent: Keep this computer awake while an agent is working. Off: Let the system sleep normally."
    }
}

pub(crate) fn computer_control_caption() -> &'static str {
    if cfg!(target_os = "macos") {
        "The agent shares your Mac desktop and works in the background. Every computer action the agent takes is logged with a screenshot."
    } else {
        "The agent shares this desktop and works in the background. Every computer action the agent takes is logged with a screenshot."
    }
}

pub(crate) fn browser_engines() -> &'static [(&'static str, &'static str)] {
    if cfg!(target_os = "macos") {
        &[
            ("obscura", "Obscura"),
            ("ego-lite", "Ego Lite"),
            ("webview", "WKWebView"),
        ]
    } else {
        &[("obscura", "Obscura"), ("ego-lite", "Ego Lite")]
    }
}

pub(crate) fn browser_engine_descriptions() -> &'static [(&'static str, &'static str, &'static str)]
{
    if cfg!(target_os = "macos") {
        &[
            ("obscura", "Obscura", "Headless Chrome CDP"),
            ("ego-lite", "Ego Lite", "Visible Chrome CDP"),
            ("webview", "WKWebView", "Native macOS WebView"),
        ]
    } else {
        &[
            ("obscura", "Obscura", "Headless Chrome CDP"),
            ("ego-lite", "Ego Lite", "Visible Chrome CDP"),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hyprland_blur_answer_shapes() {
        assert_eq!(parse_hyprland_blur_enabled(r#"{"option":"1"}"#), Some(true));
        assert_eq!(
            parse_hyprland_blur_enabled(
                r#"{"option":"decoration:blur:enabled","int":1,"float":1.0,"str":"1","set":true}"#
            ),
            Some(true)
        );
        assert_eq!(parse_hyprland_blur_enabled(r#"{"int":0}"#), Some(false));
        assert_eq!(
            parse_hyprland_blur_enabled(r#"{"enabled":true}"#),
            Some(true)
        );
        assert_eq!(parse_hyprland_blur_enabled("not json"), None);
    }

    #[test]
    fn detects_hyprland_without_confusing_other_desktops() {
        assert!(hyprland_session(Some("abc"), None));
        assert!(hyprland_session(None, Some("Hyprland")));
        assert!(hyprland_session(None, Some("GNOME:Hyprland")));
        assert!(!hyprland_session(None, Some("GNOME")));
        assert!(!hyprland_session(None, None));
    }

    #[test]
    fn linux_transparency_requires_hyprland_blur() {
        assert_eq!(
            resolve_window_translucency("linux", Some("abc"), None, Some(true)),
            WindowTranslucency::Compositor
        );
        assert_eq!(
            resolve_window_translucency("linux", Some("abc"), None, Some(false)),
            WindowTranslucency::Opaque
        );
        assert_eq!(
            resolve_window_translucency("linux", None, Some("GNOME"), Some(true)),
            WindowTranslucency::Opaque
        );
        assert_eq!(
            resolve_window_translucency("macos", None, None, None),
            WindowTranslucency::Native
        );
    }

    #[test]
    fn resolves_gnome_color_scheme_and_dark_theme_names() {
        assert_eq!(
            resolve_gsettings_dark(Some("'prefer-dark'"), None),
            Some(true)
        );
        assert_eq!(
            resolve_gsettings_dark(Some("'prefer-light'"), None),
            Some(false)
        );
        assert_eq!(
            resolve_gsettings_dark(Some("'default'"), Some("Adwaita-dark")),
            Some(true)
        );
        assert_eq!(
            resolve_gsettings_dark(None, Some("Adwaita:dark")),
            Some(true)
        );
        assert_eq!(resolve_gsettings_dark(None, Some("Adwaita")), None);
    }

    #[test]
    fn parses_gtk_settings_dark_preference_before_theme_fallback() {
        let ini =
            "[Settings]\ngtk-theme-name=Adwaita-dark\ngtk-application-prefer-dark-theme=false\n";
        assert_eq!(parse_gtk_settings_ini_dark(ini), Some(false));
        let theme = "[Settings]\ngtk-theme-name=Yaru-dark\n";
        assert_eq!(parse_gtk_settings_ini_dark(theme), Some(true));
    }

    #[test]
    fn parses_kde_background_luminance_and_scheme_names() {
        let dark =
            "[Colors:Window]\nBackgroundNormal=20,20,24\n[General]\nColorScheme=BreezeLight\n";
        assert_eq!(parse_kdeglobals_dark(dark), Some(true));
        let light = "[Colors:Window]\nBackgroundNormal=240,240,240\n";
        assert_eq!(parse_kdeglobals_dark(light), Some(false));
        let named = "[General]\nColorScheme=BreezeDark\n";
        assert_eq!(parse_kdeglobals_dark(named), Some(true));
    }
}
