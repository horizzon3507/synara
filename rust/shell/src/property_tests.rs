//! Property tests for historical Rune bugs + implicit invariant proofs &
//! counterexample regressions.
//!
//! Uses a deterministic xorshift64* PRNG so every property check is reproducible,
//! fast, and adds zero extra crate dependencies.

use crate::bridge::trim_terminal_scrollback;
use crate::composer::display_name;
use crate::visuals::{path_links, render_block};
use crate::{ansi_segments, ansi_segments_cached, parse_iso, truncate_chars, MAX_TERM_COLS};
use serde_json::json;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn range(&mut self, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        (self.next_u64() as usize) % max
    }
    fn gen_utf8_string(&mut self, max_chars: usize) -> String {
        const ALPHABET: &[char] = &[
            'a', 'Z', '0', '/', '.', '-', '_', ' ', '\n', '\r', '\t', '\x1b', '[', ']', ';', 'm',
            'K', 'C', '\x07', '\x08', 'é', 'ü', '─', '│', '┌', '✿', '🚀', '中', '日',
        ];
        let n = self.range(max_chars + 1);
        let mut s = String::with_capacity(n * 2);
        for _ in 0..n {
            s.push(ALPHABET[self.range(ALPHABET.len())]);
        }
        s
    }
}

// ---------------------------------------------------------------------------
// Pillar 3: Property tests for every historical bug fixed on branch Rune
// ---------------------------------------------------------------------------

/// Regression for commit 8d3e90f98 (model picker strips `provider/` prefix).
#[test]
fn prop_picker_display_name_strips_provider_prefix() {
    let mut rng = Rng::new(0x8d3e_90f9);
    let providers = ["deepseek", "anthropic", "openai", "commandcode", "org/sub"];
    let models = ["deepseek-v4.1-flash", "claude-opus-4-6", "gpt-5.4", "swe-2"];
    for _ in 0..200 {
        let p = providers[rng.range(providers.len())];
        let m = models[rng.range(models.len())];
        let slug = format!("{p}/{m}");
        let disp = display_name(&slug);
        assert_eq!(disp, m);
        assert!(!disp.contains('/'));
        // Idempotent
        assert_eq!(display_name(&disp), disp);
    }
    assert_eq!(display_name(""), "");
    assert_eq!(display_name("plain-model"), "plain-model");
}

/// Regression for commits 755aa2127 & df207baa3 (ISO timestamp parsing with Z and ±HH:MM offsets).
#[test]
fn prop_parse_iso_rfc3339_offsets_and_fuzz_safety() {
    let mut rng = Rng::new(0x755a_a212);
    for _ in 0..200 {
        let epoch: i64 = 1_577_836_800 + (rng.next_u64() % 300_000_000) as i64;
        let dt_utc = chrono::DateTime::from_timestamp(epoch, 0).unwrap();
        let z_str = dt_utc.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        assert_eq!(parse_iso(&z_str), epoch);

        // Positive & negative half-hour/hour timezone offsets must resolve to identical UTC epoch
        let offset_mins = ((rng.range(25) as i32) - 12) * 30;
        let offset = chrono::FixedOffset::east_opt(offset_mins * 60).unwrap();
        let dt_off = dt_utc.with_timezone(&offset);
        let off_str = dt_off.to_rfc3339();
        assert_eq!(
            parse_iso(&off_str),
            epoch,
            "offset mismatch for {off_str} (expected {epoch})"
        );
    }
    // Arbitrary fuzz strings must never panic
    for _ in 0..300 {
        let s = rng.gen_utf8_string(40);
        let _ = parse_iso(&s);
    }
}

/// Regression for commit 09a930e50 (every shell text_input must wire `.on_edit`).
#[test]
fn regression_shell_text_inputs_wire_on_edit() {
    let composer_src = include_str!("composer.rs");
    assert!(
        composer_src.contains(".on_edit("),
        "composer.rs text_input must wire .on_edit()"
    );
    let main_src = include_str!("main.rs");
    let term_idx = main_src
        .find("\"terminal-input\"")
        .expect("terminal-input key");
    let window = &main_src[term_idx..term_idx + 400];
    assert!(
        window.contains(".on_edit("),
        "terminal-input must wire .on_edit()"
    );
}

// ---------------------------------------------------------------------------
// Pillar 4: Implicit invariants — formal proofs & counterexample fixes
// ---------------------------------------------------------------------------

/// Counterexample 1 (FIXED in bridge.rs):
/// Previously `s.terminal_output.drain(..s.terminal_output.len() - 200_000)` panicked
/// whenever the byte cut landed inside a multi-byte UTF-8 character (e.g. `─`, `✿`, `🚀`).
/// Property proof: for all random UTF-8 buffers & cut limits, `trim_terminal_scrollback`:
///   1. Never panics,
///   2. Leaves `buf.len() <= max_bytes`,
///   3. Preserves an exact suffix of the original string.
#[test]
fn prop_trim_terminal_scrollback_utf8_safe_and_suffix_preserving() {
    let mut rng = Rng::new(0xdead_beef);
    // Explicit counterexample that previously panicked:
    let mut cex = "─".repeat(100_000); // 300,000 bytes; 300_000 - 200_000 = 100_000 (100_000 % 3 == 1, mid-char!)
    trim_terminal_scrollback(&mut cex, 200_000);
    assert!(cex.len() <= 200_000);
    assert!(cex.chars().all(|c| c == '─'));

    for _ in 0..300 {
        let orig = rng.gen_utf8_string(250);
        let max_bytes = rng.range(orig.len() + 16);
        let mut buf = orig.clone();
        trim_terminal_scrollback(&mut buf, max_bytes);
        assert!(buf.len() <= max_bytes);
        assert!(orig.ends_with(&buf), "trimmed buffer is not a suffix of original");
    }
}

/// Counterexample 2 (FIXED in main.rs):
/// Previously `\x1b[999999999C x` caused `ansi_segments` to allocate a 1-billion-element
/// vector (instant OOM crash).
/// Property proof: for all adversarial & random ANSI/CSI/OSC/UTF-8 inputs:
///   1. Never panics or OOMs,
///   2. Every line width is bounded by `MAX_TERM_COLS + 1`,
///   3. `ansi_segments_cached` matches the last 200 lines of `ansi_segments`.
#[test]
fn prop_ansi_segments_bounded_and_cache_coherent() {
    // Explicit adversarial OOM counterexample:
    let oom_attack = "\x1b[999999999Chello\x1b[2147483647Cworld";
    let parsed = ansi_segments(oom_attack);
    let total_chars: usize = parsed[0].iter().map(|(s, _, _)| s.chars().count()).sum();
    assert!(total_chars <= MAX_TERM_COLS + 1);

    // Explicit UTF-8 ESC boundary counterexample:
    let esc_utf8 = "\x1b🚀\x1b[38;2;255;0;128mhi\x1b]0;title\x07\r\x08ok";
    let _ = ansi_segments(esc_utf8);

    // Random fuzzing + cache coherence
    let mut rng = Rng::new(0x1337_c0de);
    for rev in 1u64..=250 {
        let s = rng.gen_utf8_string(300);
        let direct = ansi_segments(&s);
        let expected_tail = if direct.len() > 200 {
            &direct[direct.len() - 200..]
        } else {
            &direct[..]
        };
        let cached1 = ansi_segments_cached(rev, &s);
        let cached2 = ansi_segments_cached(rev, &s);
        assert_eq!(cached1.as_slice(), expected_tail);
        assert_eq!(cached2.as_slice(), expected_tail);
        for line in &direct {
            let line_chars: usize = line.iter().map(|(seg, _, _)| seg.chars().count()).sum();
            assert!(line_chars <= MAX_TERM_COLS + 1);
        }
    }
}

/// Counterexample 4 (FIXED in visuals.rs):
/// Previously:
///   (a) `render_tabs` -> `render_block` had unbounded recursion (stack overflow on deep JSON).
///   (b) `render_compare` produced negative widths when `options.len() >= 8`.
#[test]
fn prop_visuals_deep_tabs_and_many_compare_options_safe() {
    let state = crate::state::ShellState::default();
    let kit = rune_kit::Kit::neutral(true);

    // Build 64-level nested tabs JSON (would stack overflow without depth cap)
    let mut nested = json!({"type": "markdown", "text": "leaf"});
    for i in 0..64 {
        nested = json!({
            "type": "tabs",
            "tabs": [{"label": format!("T{i}"), "blocks": [nested]}]
        });
    }
    let _ = render_block(&nested, "deep-tabs", &state, &kit);

    // Build compare block with 100 options (previously produced negative card & label widths)
    let opts: Vec<serde_json::Value> = (0..100)
        .map(|i| {
            json!({
                "title": format!("Opt {i}"),
                "points": [{"label": "Speed", "value": "fast"}]
            })
        })
        .collect();
    let cmp = json!({"type": "compare", "options": opts});
    let _ = render_block(&cmp, "wide-cmp", &state, &kit);
}

/// Proven Invariant 5: `visuals::path_links` is UTF-8 boundary-safe for ALL strings.
/// (All `is_path_byte` bytes are ASCII < 0x80, so slicing `run[start..e]` can never split
/// a multi-byte UTF-8 sequence even when emoji/CJK/box-drawing chars are adjacent to `/`.)
#[test]
fn prop_path_links_utf8_boundaries_and_slice_exactness() {
    assert_eq!(path_links("see /Users/devin/file.rs.").len(), 1);
    assert_eq!(path_links("🚀/Users/a.rs🔥 and 中文/tmp/x.txt").len(), 2);
    let mut rng = Rng::new(0xabcd_1234);
    for _ in 0..400 {
        let s = rng.gen_utf8_string(120);
        let links = path_links(&s);
        assert!(links.len() <= s.len() / 3);
    }
}

/// Proven Invariant 6: `truncate_chars` never panics on UTF-8 and bounds char length.
#[test]
fn prop_truncate_chars_utf8_safe_and_bounded() {
    let mut rng = Rng::new(0x9988_7766);
    for _ in 0..400 {
        let s = rng.gen_utf8_string(80);
        let max = rng.range(100);
        let out = truncate_chars(&s, max);
        let orig_chars = s.chars().count();
        if orig_chars <= max {
            assert_eq!(out, s);
        } else {
            assert_eq!(out.chars().count(), max + 1);
            assert!(out.ends_with('\u{2026}'));
        }
    }
}

/// Microbenchmark comparing cold vs warm cached `ansi_segments_cached` on a 200 KB terminal log.
#[test]
fn bench_ansi_segments_200kb() {
    let line = "\x1b[32mPASS\x1b[0m \x1b[1msrc/worker.rs\x1b[22m — 128 tests in 0.42s \x1b[38;5;244m(cached)\x1b[0m\n";
    let mut buf = String::with_capacity(200_000);
    while buf.len() < 200_000 {
        buf.push_str(line);
    }
    let rev = 999_999u64;
    let t_cold = std::time::Instant::now();
    let r1 = ansi_segments_cached(rev, &buf);
    let dt_cold = t_cold.elapsed();

    let iters = 10_000u32;
    let t_warm = std::time::Instant::now();
    let mut r2 = ansi_segments_cached(rev, &buf);
    for _ in 1..iters {
        r2 = std::hint::black_box(ansi_segments_cached(rev, std::hint::black_box(&buf)));
    }
    let dt_warm = t_warm.elapsed() / iters;

    eprintln!(
        "BENCH ansi_segments_cached 200KB: cold={:?}, warm={:?}/call ({} iters), lines={}",
        dt_cold,
        dt_warm,
        iters,
        r1.len()
    );
    assert_eq!(r1.len(), 200);
    assert_eq!(r1.as_slice(), r2.as_slice());
}

#[test]
fn prop_picker_tabs_and_visible_models_invariants() {
    let mut s = crate::state::ShellState::default();
    s.models = vec![
        crate::state::ModelOption { provider: "codex".into(), slug: "codex/gpt-5.3-codex".into(), name: "codex/GPT-5.3 Codex".into() },
        crate::state::ModelOption { provider: "claude".into(), slug: "claude/sonnet-4.6".into(), name: "Claude Sonnet 4.6".into() },
        crate::state::ModelOption { provider: "codex".into(), slug: "codex/gpt-5.3-mini".into(), name: "GPT-5.3 Mini".into() },
    ];
    s.starred = vec!["claude/sonnet-4.6".into()];

    let tabs = crate::picker::provider_tabs(&s);
    assert_eq!(tabs, vec!["starred", "codex", "claude"]);

    s.picker_tab = "starred".into();
    let vis_starred = crate::picker::visible_models(&s);
    assert_eq!(vis_starred, vec![("claude/sonnet-4.6".into(), "Claude Sonnet 4.6".into())]);

    s.picker_tab = "codex".into();
    let vis_codex = crate::picker::visible_models(&s);
    assert_eq!(vis_codex.len(), 2);
    assert_eq!(vis_codex[0].1, "GPT-5.3 Codex");

    s.picker_search = rune::TextEdit::new("mini");
    let vis_filtered = crate::picker::visible_models(&s);
    assert_eq!(vis_filtered, vec![("codex/gpt-5.3-mini".into(), "GPT-5.3 Mini".into())]);
}

#[test]
fn prop_motion_builders_and_headless_frame_layout() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.picker_open = true;
    s.fast_mode = true;
    s.working = true;
    s.selected_thread = Some("t1".into());
    s.projects = vec![crate::state::ProjectRow {
        id: "p1".into(),
        name: "Rust-Synara".into(),
        root: "/tmp".into(),
        kind: "project".into(),
    }];
    s.threads = vec![crate::state::ThreadRow {
        id: "t1".into(),
        title: "A very long thread title that must truncate inside sidebar".into(),
        project_id: "p1".into(),
        preview: String::new(),
        needs_you: false,
        needs_reason: String::new(),
        turn_status: "running".into(),
        time_display: "1m".into(),
        provider: "opencode".into(),
        pinned: false,
        has_worktree: true, worktree_path: String::new(), working_directory: String::new(),
        has_fork: false,
        has_handoff: false,
        has_pr: true,
    }];
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(0.35);

    // Sidebar thread status indicator must stay strictly inside the 290px (50 rail + 240 sidebar) right edge.
    let status = rt.presented("tstatus-t1").expect("tstatus-t1 presented").0;
    assert!(
        status[0] + status[2] <= 290.5,
        "sidebar status slot clipped past sidebar right edge: {:?}",
        status
    );
}

#[test]
fn billing_status_parser_and_price_formatter() {
    let raw = serde_json::json!({
        "provider": "polar",
        "environment": "production",
        "available": true,
        "access": "none",
        "subscriptionStatus": null,
        "validUntil": null,
        "cancelAtPeriodEnd": false,
        "checkedAt": "2026-12-07T22:00:00Z",
        "canCheckout": true,
        "canManage": false,
        "plans": [
            { "interval": "month", "amountMinor": 2000, "currency": "USD" },
            { "interval": "year", "amountMinor": 19200, "currency": "USD" }
        ]
    });
    let (avail, access, can_co, can_mgr, cancel, until, plans) = crate::commands::parse_billing_status(&raw);
    assert!(avail);
    assert_eq!(access, "none");
    assert!(can_co);
    assert!(!can_mgr);
    assert!(!cancel);
    assert!(until.is_empty());
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].interval, "month");
    assert_eq!(plans[0].amount_minor, 2000);
    assert_eq!(crate::format_minor_price(2000, "USD"), "$20");
    assert_eq!(crate::format_minor_price(1999, "USD"), "$19.99");
    assert_eq!(crate::format_minor_price(1500, "EUR"), "€15");
    assert_eq!(crate::format_minor_price(500, "JPY"), "5 JPY");

    // Malformed payload must never panic.
    let (avail2, access2, _, _, _, _, plans2) = crate::commands::parse_billing_status(&serde_json::json!({}));
    assert!(!avail2);
    assert_eq!(access2, "none");
    assert!(plans2.is_empty());
}

#[test]
fn surface_menu_sidebar_search_and_alto_paywall_render_and_filter() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.sidebar_surface_menu_open = true;
    s.sidebar_search_open = true;
    s.sidebar_search_input = rune::TextEdit::new("ansi");
    s.projects = vec![crate::state::ProjectRow {
        id: "p1".into(),
        name: "Rust-Synara".into(),
        root: "/tmp/repo".into(),
        kind: "project".into(),
    }];
    s.threads = vec![
        crate::state::ThreadRow {
            id: "t1".into(),
            title: "Frontend 1:1 parity".into(),
            project_id: "p1".into(),
            preview: "layout".into(),
            needs_you: false,
            needs_reason: String::new(),
            turn_status: "completed".into(),
            time_display: "1m".into(),
            provider: "claude".into(),
            pinned: false,
            has_worktree: false, worktree_path: String::new(), working_directory: String::new(),
            has_fork: false,
            has_handoff: false,
            has_pr: false,
        },
        crate::state::ThreadRow {
            id: "t2".into(),
            title: "Benchmark ANSI cache".into(),
            project_id: "p1".into(),
            preview: "166 ns".into(),
            needs_you: false,
            needs_reason: String::new(),
            turn_status: "completed".into(),
            time_display: "2m".into(),
            provider: "claude".into(),
            pinned: false,
            has_worktree: false, worktree_path: String::new(), working_directory: String::new(),
            has_fork: false,
            has_handoff: false,
            has_pr: false,
        },
    ];
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(0.35);

    assert!(rt.presented("sidebar-surface-menu").is_some(), "Synara v popover must render");
    assert!(rt.presented("ssm-synara").is_some());
    assert!(rt.presented("ssm-hubs").is_some());
    assert!(rt.presented("ssm-alto").is_some());
    assert!(rt.presented("sidebar-search-bar").is_some(), "sidebar search bar must render");
    assert!(rt.presented("pnest-t1").is_none(), "non-matching thread must be filtered out");
    assert!(rt.presented("pnest-t2").is_some(), "matching thread must stay visible");

    // Now verify Settings › Synara Alto (Pro) with live Polar plans renders Subscribe buttons.
    let mut s2 = crate::state::ShellState::default();
    s2.dark_theme = true;
    s2.tour_step = -1;
    s2.surface = "settings".into();
    s2.settings_section = "alto".into();
    s2.billing_status = "loaded".into();
    s2.billing_available = true;
    s2.billing_can_checkout = true;
    s2.billing_plans = vec![
        crate::state::BillingPlan { interval: "month".into(), amount_minor: 2000, currency: "USD".into() },
        crate::state::BillingPlan { interval: "year".into(), amount_minor: 19200, currency: "USD".into() },
    ];
    let mut rt2 = rune::Runtime::new(s2, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt2.frame(0.0);
    rt2.frame(0.35);
    assert!(rt2.presented("sb-alto").is_some());
    assert!(rt2.presented("sb-alto-sub-month").is_some());
    assert!(rt2.presented("sb-alto-sub-year").is_some());
}

#[test]
fn design_canvas_camera_parser_and_headless_editor_render() {
    use crate::design_canvas::{
        DesignViewport, fit_design_canvas, parse_canvas_list, parse_canvas_work, zoom_design_canvas,
    };

    // Camera zoom invariants: anchor point stays invariant in world space & zoom stays clamped.
    let vp = DesignViewport { x: 40.0, y: 50.0, zoom: 1.0 };
    let z2 = zoom_design_canvas(&vp, 140.0, 150.0, 2.0);
    assert!((z2.zoom - 2.0).abs() < 1e-6);
    assert!((z2.x - (-60.0)).abs() < 1e-6);
    assert!((z2.y - (-50.0)).abs() < 1e-6);
    let clamped = zoom_design_canvas(&vp, 0.0, 0.0, 999.0);
    assert_eq!(clamped.zoom, 8.0);
    let clamped_min = zoom_design_canvas(&vp, 0.0, 0.0, -5.0);
    assert_eq!(clamped_min.zoom, 0.05);

    // Parser round-trip against upstream canvas.list / canvas.get shapes.
    let works = parse_canvas_list(&serde_json::json!({
        "works": [{ "id": "w1", "title": "Landing", "pageCount": 2, "frameCount": 3 }]
    }));
    assert_eq!(works.len(), 1);
    assert_eq!(works[0].title, "Landing");
    let (title, pages) = parse_canvas_work(&serde_json::json!({
        "work": {
            "title": "Landing",
            "pages": [{
                "id": "p1",
                "title": "Home",
                "viewport": { "x": 10.0, "y": 20.0, "zoom": 0.75 },
                "frames": [{
                    "id": "f1",
                    "title": "Hero",
                    "x": 0.0,
                    "y": 0.0,
                    "width": 400.0,
                    "height": 300.0,
                    "revision": 1,
                    "style": "background:#161616;",
                    "layers": { "roots": [], "nodes": [] }
                }]
            }]
        }
    })).expect("valid work parses");
    assert_eq!(title, "Landing");
    assert_eq!(pages.len(), 1);
    let fit = fit_design_canvas(&pages[0].frames, 800.0, 600.0, 48.0);
    assert!(fit.zoom >= 0.05 && fit.zoom <= 1.5);

    // Headless render of the full Synara Design editor surface.
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "design".into();
    s.canvas.unlocked_local = true;
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(0.35);
    assert!(rt.presented("design-editor").is_some());
    assert!(rt.presented("dc-frame-frame-hero").is_some());
    assert!(rt.presented("dc-frame-frame-card").is_some());
    assert!(rt.presented("dc-inspector").is_some());
    assert!(rt.presented("dc-floating-toolbar").is_some());
    assert!(rt.presented("dc-export-png").is_some());

    // Drag frame, pan stage, wheel zoom, layout payload, and real PNG export on disk.
    let mut cs = crate::design_canvas::CanvasEditorState::starter_workspace();
    crate::design_canvas::apply_frame_drag(&mut cs, "frame-hero", rune::Phase::Down, 0.0, 0.0);
    crate::design_canvas::apply_frame_drag(&mut cs, "frame-hero", rune::Phase::Move, 85.0, 42.5);
    crate::design_canvas::apply_frame_drag(&mut cs, "frame-hero", rune::Phase::Up, 85.0, 42.5);
    let hero = &cs.pages[0].frames[0];
    assert!((hero.x - 100.0).abs() < 1e-4);
    assert!((hero.y - 50.0).abs() < 1e-4);

    // Stage pan & wheel zoom.
    let orig_vx = cs.pages[0].viewport.x;
    let orig_vy = cs.pages[0].viewport.y;
    crate::design_canvas::apply_stage_pan(&mut cs, rune::Phase::Down, 0.0, 0.0);
    crate::design_canvas::apply_stage_pan(&mut cs, rune::Phase::Move, 20.0, -15.0);
    crate::design_canvas::apply_stage_pan(&mut cs, rune::Phase::Up, 20.0, -15.0);
    assert!((cs.pages[0].viewport.x - (orig_vx + 20.0)).abs() < 1e-4);
    assert!((cs.pages[0].viewport.y - (orig_vy - 15.0)).abs() < 1e-4);
    let before_z = cs.pages[0].viewport.zoom;
    assert!(crate::design_canvas::apply_stage_wheel(&mut cs, 0.0, -50.0, 200.0, 150.0, true));
    assert!(cs.pages[0].viewport.zoom > before_z);

    let payload = crate::design_canvas::build_layout_payload("work-123", &cs.pages[0]);
    assert_eq!(payload["id"], "work-123");
    assert_eq!(payload["frames"].as_array().unwrap().len(), 2);

    // Native 2x PNG export writes valid PNG bytes.
    let out_png = std::env::temp_dir().join("synara-design-export-test.png");
    let _ = std::fs::remove_file(&out_png);
    let (w, h) = crate::design_canvas::export_page_png(&cs.pages[0], true, &out_png)
        .expect("export_page_png succeeds");
    assert!(w >= 640 && h >= 480);
    let bytes = std::fs::read(&out_png).expect("png file exists");
    assert_eq!(&bytes[..8], b"\x89PNG\r\n\x1a\n");
    let _ = std::fs::remove_file(&out_png);
}

#[test]
fn rich_composer_mentions_browser_dock_and_provider_quota() {
    // 1. Composer @ mention extraction & completion
    assert_eq!(crate::composer::active_mention_query("fix @src/ma"), Some((4, "src/ma")));
    assert_eq!(crate::composer::active_mention_query("@Cargo"), Some((0, "Cargo")));
    assert_eq!(crate::composer::active_mention_query("email@example.com"), None);
    assert_eq!(crate::composer::active_mention_query("hello @done now"), None);
    assert_eq!(
        crate::composer::apply_mention_completion("check @ma", 6, "src/main.rs"),
        "check @src/main.rs "
    );

    // 2. HTML title/text extractor for Browser dock pane
    let (title, body) = crate::commands::extract_html_title_and_text(
        "<html><head><title>Synara App</title></head><body><h1>Hello</h1><p>World</p></body></html>",
    );
    assert_eq!(title, "Synara App");
    assert!(body.contains("Hello") && body.contains("World"));

    // 3. Provider quota parser ("Left on Devin, weekly")
    let q = crate::commands::parse_provider_quota_tile(&serde_json::json!([
        {
            "provider": "devin",
            "limits": [{ "label": "weekly", "remainingPercent": 72.4, "resetsAt": "2026-12-20T00:00:00Z" }]
        }
    ]))
    .expect("parses devin quota");
    assert_eq!(q.0, "Left on Devin, weekly");
    assert_eq!(q.1, "72%");
    assert!(q.2.starts_with("Resets "));

    let q_used = crate::commands::parse_provider_quota_tile(&serde_json::json!([
        {
            "provider": "claudeAgent",
            "limits": [{ "label": "5h", "usedPercent": 35.0 }]
        }
    ]))
    .expect("falls back to 100 - usedPercent");
    assert_eq!(q_used.0, "Left on Claude, 5h");
    assert_eq!(q_used.1, "65%");
    assert!(crate::commands::parse_provider_quota_tile(&serde_json::json!({})).is_none());

    // 4. Headless render: @ mention popover in composer & Browser dock pane
    let project_root = std::env::temp_dir().join(format!(
        "synara-mention-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&project_root);
    std::fs::create_dir_all(&project_root).expect("mention fixture dir");
    std::fs::write(project_root.join("Cargo.toml"), "[package]\nname = 'fixture'\n")
        .expect("mention fixture file");
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.projects = vec![crate::state::ProjectRow {
        id: "p1".into(),
        name: "Rust-Synara".into(),
        root: project_root.to_string_lossy().into_owned(),
        kind: "git".into(),
    }];
    s.prompt = rune::TextEdit::new("inspect @Cargo");
    // the popover is server-driven now: seed the state the search reply would
    // have produced for the `@Cargo` query.
    s.mention_open = true;
    s.mention_query = "Cargo".into();
    s.mention_results = vec![("Cargo.toml".to_string(), String::new(), "file".to_string())];
    s.dock_panes = vec!["browser".into()];
    s.dock_active = "browser".into();
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(0.35);
    assert!(rt.presented("composer-mentions-popover").is_some());
    assert!(rt.presented("dock-browser").is_some());
    assert!(rt.presented("dock-browser-url-input").is_some());
    assert!(rt.presented("dock-browser-open-ext").is_some());
    let _ = std::fs::remove_dir_all(&project_root);
}



#[test]
fn shortcut_labels_use_ctrl_off_macos() {
    if cfg!(target_os = "macos") {
        assert_eq!(crate::platform_shortcut_label("⌘B", "Ctrl+B"), "⌘B");
    } else {
        assert_eq!(crate::platform_shortcut_label("⌘B", "Ctrl+B"), "Ctrl+B");
        assert!(!crate::platform_shortcut_label("⌘,", "Ctrl+,").contains('⌘'));
    }
}

#[test]
fn system_theme_uses_last_known_portal_preference() {
    let mut s = crate::state::ShellState::default();
    s.theme_mode = "dark".into();
    s.dark_theme = true;
    crate::remember_portal_dark_theme(&mut s, false);
    assert!(s.dark_theme, "manual Dark must override the portal value");

    s.theme_mode = "system".into();
    s.dark_theme = crate::system_theme_dark(&s);
    assert!(!s.dark_theme, "System must reuse the cached portal preference");

    crate::remember_portal_dark_theme(&mut s, true);
    assert!(s.dark_theme, "a later portal change must apply while System is selected");
}

#[test]
fn composer_typed_text_uses_theme_ink_in_light_mode() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = false;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.prompt = rune::TextEdit::new("abc");
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(false, 1.0));
    rt.frame(0.0);
    let pixels = rt
        .capture_subtree_pixels("prompt")
        .expect("composer input must render");
    let has_dark_ink = pixels
        .rgba()
        .chunks_exact(4)
        .any(|px| px[3] > 100 && px[0] < 80 && px[1] < 80 && px[2] < 80);
    assert!(has_dark_ink, "typed composer text must use dark ink in light mode");
}

#[test]
fn composer_image_paste_attaches_png() {
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = ENV_LOCK.lock().expect("env lock");
    let home = std::env::temp_dir().join(format!(
        "synara-paste-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).expect("paste fixture dir");
    let previous_home = std::env::var_os("SYNARA_HOME");
    std::env::set_var("SYNARA_HOME", &home);

    let rgba: Vec<u8> = (0..4u8).flat_map(|i| [i * 60, 20, 200, 255]).collect();
    let image = rune::clipboard::ClipboardImage::from_rgba(2, 2, &rgba).expect("clipboard png");
    let board = rune::clipboard::memory();
    board.set_content(rune::ClipboardContent::new("").with_image(image));

    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.prompt.focused = true;
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.use_clipboard(&board);
    rt.frame(0.0);
    rt.update(|_, tx| tx.request_paste());
    rt.frame(0.0);

    assert_eq!(rt.state.attachments.len(), 1, "image paste must add one attachment");
    let pasted = home.join("paste-cache").join(&rt.state.attachments[0]);
    assert!(pasted.is_file(), "image paste must save the PNG in the flavor paste-cache");
    assert!(rt.state.toasts.iter().any(|toast| toast.title == "Image pasted"));

    match previous_home {
        Some(value) => std::env::set_var("SYNARA_HOME", value),
        None => std::env::remove_var("SYNARA_HOME"),
    }
    let _ = std::fs::remove_dir_all(&home);
}

#[test]
fn thread_detail_preserves_image_only_message_attachments() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("thread-attachments".into());
    crate::state::apply_thread_detail(
        &mut s,
        &json!({
            "thread": {
                "id": "thread-attachments",
                "messages": [
                    {
                        "role": "user",
                        "text": "",
                        "createdAt": "2026-12-08T00:00:00Z",
                        "attachments": [{
                            "id": "att_v2_image",
                            "type": "image",
                            "name": "paste-proof.png",
                            "mimeType": "image/png"
                        }]
                    },
                    {
                        "role": "assistant",
                        "text": "",
                        "createdAt": "2026-12-08T00:01:00Z",
                        "attachments": []
                    }
                ],
                "activities": []
            }
        }),
    );

    assert_eq!(s.messages.len(), 1, "empty rows without attachments stay hidden");
    assert_eq!(s.messages[0].body, "");
    assert_eq!(
        s.messages[0].attachments[0].get("name").and_then(|v| v.as_str()),
        Some("paste-proof.png")
    );

    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("msg-0-attachment-0").is_some());
}

#[test]
fn pill_composer_presents_attachment_chips() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("thread-with-attachment".into());
    s.attachments = vec!["/tmp/paste-proof.png".into()];

    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("composer-attach-0").is_some());
}

#[test]
fn selected_thread_stays_on_thread_surface_while_loading() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("loading-thread".into());
    s.messages.clear();

    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("transcript").is_some());
    assert!(rt.presented("hero").is_none());
}

#[test]
fn send_failure_feedback_creates_visible_toast() {
    let mut s = crate::state::ShellState::default();
    for id in 1..=3 {
        s.toasts.push(crate::state::ToastRow {
            id,
            title: format!("older {id}"),
            body: String::new(),
            provider_actions: false,
        });
    }

    crate::commands::push_send_failure_feedback(&mut s, "send failed: no project");

    assert_eq!(s.status, "send failed: no project");
    assert_eq!(s.toasts.len(), 4);
    assert_eq!(s.toasts[0].title, "Message not sent");
    assert_eq!(s.toasts[0].body, "send failed: no project");
}

#[test]
fn deleting_selected_thread_closes_transcript_immediately() {
    let mut s = crate::state::ShellState::default();
    s.selected_thread = Some("thread-delete-me".into());
    s.messages = vec![crate::state::MessageRow {
        role: "user".into(),
        body: "stale".into(),
        created_at: "now".into(),
        attachments: vec![],
        id: String::new(),
        turn_id: None,
    }];
    s.transcript_visible_limit = 500;

    crate::close_deleted_thread_selection(&mut s, "thread-delete-me");

    assert_eq!(s.selected_thread, None);
    assert!(s.messages.is_empty());
    assert_eq!(s.transcript_visible_limit, 80);
    assert_eq!(s.status, "thread deleted");
}

#[test]
fn create_project_paths_expand_home_prefix() {
    if let Ok(home) = std::env::var("HOME") {
        assert_eq!(crate::expand_home_path("~"), home);
        assert_eq!(crate::expand_home_path("~/projects/shop"), format!("{home}/projects/shop"));
    }
    assert_eq!(crate::expand_home_path("/tmp/project"), "/tmp/project");
    assert_eq!(crate::expand_home_path("~other/project"), "~other/project");
}

#[test]
fn create_project_dialog_presents_inputs_and_actions() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.create_project_open = true;

    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("create-project-card").is_some());
    assert!(rt.presented("create-project-name-input").is_some());
    assert!(rt.presented("create-project-path-input").is_some());
    assert!(rt.presented("create-project-browse").is_some());
    assert!(rt.presented("create-project-submit").is_some());
}

#[test]
fn snapshot_filters_deleted_threads_and_closes_selected_deleted_thread() {
    let mut s = crate::state::ShellState::default();
    s.selected_thread = Some("deleted".into());
    s.threads = vec![crate::state::ThreadRow {
        id: "deleted".into(),
        title: "Deleted".into(),
        project_id: "p1".into(),
        preview: String::new(),
        needs_you: false,
        needs_reason: String::new(),
        turn_status: "completed".into(),
        time_display: "1m".into(),
        provider: "claude".into(),
        pinned: false,
        has_worktree: false, worktree_path: String::new(), working_directory: String::new(),
        has_fork: false,
        has_handoff: false,
        has_pr: false,
    }];
    crate::state::apply_snapshot(
        &mut s,
        &serde_json::json!({
            "threads": [
                {"id": "active", "title": "Active", "deletedAt": null},
                {"id": "deleted", "title": "Deleted", "deletedAt": "2026-12-08T00:00:00Z"}
            ]
        }),
    );
    assert_eq!(s.threads.len(), 1);
    assert_eq!(s.threads[0].id, "active");
    assert_eq!(s.selected_thread, None);
    assert!(s.messages.is_empty());
}

#[test]
fn transcript_tail_window_bounds_2000_messages() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("long-2k".into());
    for i in 0..2000 {
        s.messages.push(crate::state::MessageRow {
            role: if i % 2 == 0 { "user" } else { "assistant" }.into(),
            body: format!("Message #{i}: Reviewing Rust diff.\nfn step_{i}(x: usize) -> usize {{ x + {i} }}"),
            created_at: "2026-12-08T00:00:00Z".into(),
            attachments: Vec::new(),
            id: String::new(),
            turn_id: None,
        });
    }
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("transcript-load-earlier").is_some());
    assert!(rt.presented("msg-1999").is_some());
    assert!(rt.presented("msg-0").is_none());
}

#[test]
fn translucent_sidebar_material_and_appearance_toggle() {
    let mut s = crate::state::ShellState::default();
    s.window_translucent = true;
    assert!(crate::translucent_sidebar_on(&s));
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("sidebar").is_some());
    assert!(rt.presented("hero-backdrop").is_some());
    assert!(rt.presented("hero-center-fade").is_some());
    assert!(
        !rt.system_materials().is_empty(),
        "translucent sidebar must register SystemMaterial::Sidebar rects"
    );

    let mut s_set = crate::state::ShellState::default();
    s_set.window_translucent = true;
    s_set.dark_theme = true;
    s_set.tour_step = -1;
    s_set.surface = "settings".into();
    s_set.settings_section = "appearance".into();
    let mut rt_set = rune::Runtime::new(s_set, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt_set.frame(0.0);
    assert!(rt_set.presented("at-translucent-sidebar").is_some());
    assert!(rt_set.presented("at-ascii-background").is_some());
    assert!(!rt_set.system_materials().is_empty());

    let mut s_off = crate::state::ShellState::default();
    s_off.dark_theme = true;
    s_off.tour_step = -1;
    s_off.settings_toggles.insert("translucent-sidebar".into(), false);
    s_off.settings_toggles.insert("ascii-background".into(), false);
    assert!(!crate::translucent_sidebar_on(&s_off));
    let mut rt_off = rune::Runtime::new(s_off, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt_off.frame(0.0);
    assert!(rt_off.presented("hero-backdrop-off").is_some());
    assert!(rt_off.presented("hero-center-fade-off").is_some());
    assert!(rt_off.presented("hero-backdrop").is_none());
    assert!(rt_off.presented("hero-center-fade").is_none());
    assert!(
        rt_off.system_materials().is_empty(),
        "opaque sidebar mode must not register system materials"
    );
}

#[test]
fn wide_home_ascii_backdrop_uses_bounded_permuted_variants() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    let mut rt = rune::Runtime::new(s, crate::view, (2560.0, 1500.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    let first = rt.presented("hero-backdrop-tile-0-0").expect("first ASCII segment").0;
    let right = rt.presented("hero-backdrop-tile-1-0").expect("right ASCII segment").0;
    let below = rt.presented("hero-backdrop-tile-0-1").expect("lower ASCII segment").0;
    for rect in [first, right, below] {
        assert!(rect[2] <= crate::ascii_wave::ASCII_TILE_WIDTH, "segment width must never repeat inside itself: {rect:?}");
        assert!(rect[3] <= crate::ascii_wave::ASCII_TILE_HEIGHT, "segment height must never repeat inside itself: {rect:?}");
    }
    assert!(right[0] > first[0], "right segment must be horizontally positioned: {first:?} {right:?}");
    assert!(below[1] > first[1], "lower segment must be vertically positioned: {first:?} {below:?}");

    let mut variants = std::collections::HashSet::new();
    for row in 0..4 {
        for col in 0..4 {
            variants.insert(crate::hero_tile_variant(col, row));
        }
    }
    assert_eq!(variants.len(), crate::ascii_wave::ASCII_TILE_VARIANTS, "each macroblock must use every tile once");
    let first_block: Vec<_> = (0..4).map(|col| crate::hero_tile_variant(col, 0)).collect();
    let second_block: Vec<_> = (0..4).map(|col| crate::hero_tile_variant(col + 4, 0)).collect();
    assert_ne!(first_block, second_block, "adjacent macroblocks must not reuse one obvious tile order");

    assert_eq!(crate::hero_tile_variant(7, 0), crate::hero_tile_variant(2, 3), "regression positions should exercise a repeated variant");
    assert_ne!(
        crate::hero_tile_phase(7, 0, 9),
        crate::hero_tile_phase(2, 3, 9),
        "a repeated variant must not repeat the exact same toroidal crop"
    );
    let mut phases = std::collections::HashSet::new();
    for row in 0..9 {
        for col in 0..9 {
            let phase = crate::hero_tile_phase(col, row, 9);
            assert!(phases.insert((phase.0 as i32, phase.1 as i32)), "duplicate phase at {col},{row}");
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn linux_surface_swap_enters_without_full_surface_opacity_fade() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.click("rail-3");
    let opacity = rt.elements().into_iter()
        .find(|e| e.key.as_deref() == Some("surface-pane-tasks"))
        .map(|e| e.opacity);
    assert_eq!(opacity, Some(1.0), "Linux surface swaps must not start inside a full-pane opacity layer");
    let content_opacity = rt.elements().into_iter()
        .find(|e| e.key.as_deref() == Some("tasks"))
        .map(|e| e.opacity);
    assert_eq!(content_opacity, Some(1.0), "Linux surface contents must mount whole with the pane");
}

#[test]
fn home_composer_matches_current_upstream_glass_structure() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.projects.push(crate::state::ProjectRow {
        id: "p1".into(),
        name: "synara".into(),
        root: "/tmp/synara".into(),
        kind: "project".into(),
    });
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);

    let tray = rt.presented("composer-projchip").expect("workspace tray").0;
    let surface = rt.presented("composer-surface").expect("composer surface").0;
    assert!(
        tray[1] + tray[3] <= surface[1] + 0.5,
        "workspace controls must float above the input, not inside it: tray={tray:?} surface={surface:?}"
    );
    assert!(surface[2] <= crate::composer::CHAT_COLUMN_MAX + 0.5);
    assert!(rt.presented("composer-outer").is_none(), "current upstream has one composer surface");
}

#[test]
fn thread_composer_collapses_to_single_row_and_expands_for_attachments() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("t1".into());
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    let row_surface = rt.presented("composer-surface").expect("single-row composer").0;
    assert!(row_surface[3] <= 52.0, "empty short draft must use the compact row: {row_surface:?}");
    assert!(rt.presented("composer-attachments-0-0").is_none());
    assert!(rt.presented("projchip-host").is_none(), "thread composer has no landing project tray");

    let mut expanded = crate::state::ShellState::default();
    expanded.dark_theme = true;
    expanded.tour_step = -1;
    expanded.surface = "chat".into();
    expanded.selected_thread = Some("t1".into());
    expanded.attachments.push("paste-proof.png".into());
    let mut rt = rune::Runtime::new(expanded, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    let block_surface = rt.presented("composer-surface").expect("block composer").0;
    assert!(block_surface[3] > row_surface[3], "attachments must expand the composer: row={row_surface:?} block={block_surface:?}");
    assert!(rt.presented("composer-attachments-1-0").is_some());
    let wrap = rt.presented("composer-wrap").expect("composer wrap").0;
    assert!(wrap[1] + wrap[3] <= 800.5, "expanded composer must stay inside the window: {wrap:?}");
    let transcript = rt.presented("transcript").expect("transcript").0;
    assert!(transcript[3] > 120.0, "transcript must keep flexible space above the composer: {transcript:?}");

    let mut narrow = crate::state::ShellState::default();
    narrow.dark_theme = true;
    narrow.tour_step = -1;
    narrow.surface = "chat".into();
    narrow.selected_thread = Some("t1".into());
    narrow.dock_panes = vec!["browser".into()];
    narrow.dock_active = "browser".into();
    let mut rt = rune::Runtime::new(narrow, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    let narrow_surface = rt.presented("composer-surface").expect("narrow composer").0;
    assert!(rt.presented("composer-editor").is_some(), "narrow thread must use the block composer");
    assert!(narrow_surface[3] > row_surface[3], "narrow thread must not use the cramped pill: {narrow_surface:?}");
    let prompt = rt.presented("prompt").expect("composer prompt").0;
    assert!(prompt[2] >= 160.0, "narrow composer must leave a usable prompt field: {prompt:?}");
}

#[test]
fn obscura_ego_lite_plugins_and_composer_chips_render() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.dock_panes = vec!["browser".into()];
    s.dock_active = "browser".into();
    s.projects.push(crate::state::ProjectRow {
        id: "p1".into(),
        name: "synara".into(),
        root: "/tmp/synara".into(),
        kind: "project".into(),
    });
    let mut rt = rune::Runtime::new(s, crate::view, (1320.0, 820.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    assert!(rt.presented("dock-br-eng-obscura").is_some(), "Obscura engine pill must render");
    assert!(rt.presented("dock-br-eng-ego-lite").is_some(), "Ego Lite engine pill must render");
    if cfg!(target_os = "macos") {
        assert!(rt.presented("dock-br-eng-webview").is_some(), "WKWebView engine pill must render on macOS");
    } else {
        assert!(rt.presented("dock-br-eng-webview").is_none(), "WKWebView engine pill must not render off macOS");
    }
    assert!(rt.presented("projchip-host").is_some(), "This computer chip must render");
    assert!(rt.presented("projchip-branch").is_some(), "Git branch chip must render");
    assert!(rt.presented("projchip-mode").is_some(), "Worktree/Local/Temporary chip must render");
    assert!(rt.presented("proj-pin-p1").is_some(), "Sidebar project pin button must render");
    assert!(rt.presented("proj-cr-p1").is_some(), "Sidebar project code review button must render");
    assert!(rt.presented("proj-term-p1").is_some(), "Sidebar project terminal button must render");
    assert!(rt.presented("proj-new-p1").is_some(), "Sidebar project new thread button must render");

    let mut sp = crate::state::ShellState::default();
    sp.dark_theme = true;
    sp.tour_step = -1;
    sp.surface = "plugins".into();
    let mut rtp = rune::Runtime::new(sp, crate::view, (1320.0, 820.0), rune::Env::new(true, 1.0));
    rtp.frame(0.0);
    assert!(rtp.presented("plugins-surface").is_some(), "Plugins surface must render");
    assert!(rtp.presented("plugin-card-devin-review").is_some(), "Featured plugin card must render");
    assert!(rtp.presented("plugin-card-browser-obscura").is_some(), "Obscura/Ego Lite plugin card must render");

    let mut sc = crate::state::ShellState::default();
    sc.dark_theme = true;
    sc.tour_step = -1;
    sc.surface = "settings".into();
    sc.settings_section = "computer".into();
    let mut rtc = rune::Runtime::new(sc, crate::view, (1320.0, 820.0), rune::Env::new(true, 1.0));
    rtc.frame(0.0);
    assert!(rtc.presented("sb-computer-browser").is_some(), "Settings > Computer use browser engines card must render");
    assert!(rtc.presented("sb-comp-eng-obscura").is_some());
    assert!(rtc.presented("sb-comp-eng-ego-lite").is_some());
}

#[cfg(target_os = "linux")]
#[test]
fn paste_chip_click_dismisses_headless() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("t1".into());
    s.pasted_texts.push(("line 0 filler text\nmore".to_string(), 41, 790));
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(16.0);
    assert!(rt.presented("composer-paste-0").is_some(), "paste chip must render");
    rt.click("composer-paste-0");
    let remaining = rt.state.pasted_texts.len();
    assert_eq!(remaining, 0, "clicking the paste chip must dismiss it");
}


#[cfg(target_os = "linux")]
#[test]
fn paste_chip_click_dismisses_with_toast_present() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("t1".into());
    s.pasted_texts.push(("line 0 filler text\nmore".to_string(), 41, 790));
    s.toasts.push(crate::state::ToastRow {
        id: 1,
        title: "Large paste".into(),
        body: "Collapsed into a pasted text card.".into(),
        provider_actions: false,
    });
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    rt.frame(16.0);
    rt.click("composer-paste-0");
    assert_eq!(rt.state.pasted_texts.len(), 0, "chip must dismiss even with a toast visible");
}




#[cfg(target_os = "linux")]
#[test]
fn paste_chip_click_during_entrance_motion() {
    let mut s = crate::state::ShellState::default();
    s.dark_theme = true;
    s.tour_step = -1;
    s.surface = "chat".into();
    s.selected_thread = Some("t1".into());
    s.pasted_texts.push(("line 0 filler text\nmore".to_string(), 41, 790));
    let mut rt = rune::Runtime::new(s, crate::view, (1200.0, 800.0), rune::Env::new(true, 1.0));
    rt.frame(0.0);
    // keep the 0.16s entrance tween live: only 30ms of frame time elapsed
    rt.frame(0.015);
    rt.frame(0.015);
    let (rect, _) = rt.presented("composer-paste-0").expect("chip presented");
    let cx = rect[0] + rect[2] / 2.0;
    let cy = rect[1] + rect[3] / 2.0;
    // do NOT settle: click while the entrance scale/opacity tween is live,
    // like a real user clicking right after the card appears.
    rt.pointer_move(cx, cy);
    rt.pointer_down(cx, cy);
    rt.pointer_up(cx, cy);
    rt.frame(1.0 / 60.0);
    assert_eq!(rt.state.pasted_texts.len(), 0, "click during entrance motion must still dismiss");
}
