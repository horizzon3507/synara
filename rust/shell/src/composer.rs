//! The composer, structured 1:1 with upstream Electron: a centered 736px
//! column, the surface card (radius 19.2, card fill, hairline border), the
//! editor area, and the footer row with the model chip capsule on the left
//! and the round send button on the right.

use crate::state::ShellState;
use crate::theme::Synara;
use rune::tok::type_;
use rune::{Color, El, col, el, row, text, text_input};
use rune_theme_opencode::icons::{ARROW_UP, CHEVRON_DOWN};

pub const CHAT_COLUMN_MAX: f32 = 736.0;

/// Upstream chips show the short model name, not the full provider/model slug.
pub fn display_name(name_or_slug: &str) -> String {
    let short = name_or_slug.rsplit('/').next().unwrap_or(name_or_slug);
    short.to_string()
}
const COMPOSER_RADIUS: f32 = 19.2;
const CAPSULE_H: f32 = 28.0;

pub const EFFORTS: [&str; 5] = ["Minimal", "Low", "Medium", "High", "Max"];

/// Extract an active `@query` mention at the end of the composer text.
/// Returns `(byte_start_of_at, query_without_at)` if `@` starts the buffer
/// or follows whitespace and has no spaces after it.
pub fn active_mention_query(input: &str) -> Option<(usize, &str)> {
    let at = input.rfind('@')?;
    if at > 0 {
        let prev = input[..at].chars().next_back()?;
        if !prev.is_whitespace() {
            return None;
        }
    }
    let query = &input[at + 1..];
    if query.chars().any(char::is_whitespace) {
        return None;
    }
    Some((at, query))
}

/// Replace the active `@query` starting at `at_byte` with `@{insert} `.
pub fn apply_mention_completion(input: &str, at_byte: usize, insert: &str) -> String {
    let prefix = input.get(..at_byte).unwrap_or("");
    format!("{prefix}@{insert} ")
}

/// Save clipboard PNG bytes into the flavor-owned paste-cache and return the
/// saved file name. Rune has already decoded and size-capped the clipboard
/// image; the header check remains as a narrow invariant before writing it.
pub fn save_clipboard_image_png(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 8 || &bytes[..8] != b"\x89PNG\r\n\x1a\n" {
        return None;
    }
    let dir = crate::desktop_identity::configured_home_dir().join("paste-cache");
    let _ = std::fs::create_dir_all(&dir);
    let ts = chrono::Utc::now().timestamp_millis();
    for attempt in 0..100 {
        let suffix = if attempt == 0 { String::new() } else { format!("-{attempt}") };
        let out = dir.join(format!("paste-{ts}{suffix}.png"));
        let written = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&out)
            .and_then(|mut file| std::io::Write::write_all(&mut file, bytes))
            .is_ok();
        if written {
            return Some(out.file_name()?.to_string_lossy().to_string());
        }
    }
    None
}

/// upstream composerPastedText: a paste only collapses once it is large
/// enough that inlining it would flood the composer — either dimension trips.
pub const PASTED_TEXT_MIN_LINES: usize = 25;
pub const PASTED_TEXT_MIN_CHARS: usize = 4000;

pub fn normalize_pasted(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

pub fn should_collapse_paste(text: &str) -> bool {
    let normalized = normalize_pasted(text);
    if normalized.is_empty() {
        return false;
    }
    normalized.len() >= PASTED_TEXT_MIN_CHARS || normalized.split('\n').count() >= PASTED_TEXT_MIN_LINES
}

/// Collapse a large paste into a composer card instead of inline text,
/// upstream-style. Returns true when the paste collapsed.
pub fn collapse_paste(s: &mut ShellState, text: &str) -> bool {
    if !should_collapse_paste(text) {
        return false;
    }
    let normalized = normalize_pasted(text);
    let lines = normalized.split('\n').count();
    let chars = normalized.len();
    s.pasted_texts.push((normalized, lines, chars));
    s.toasts.push(crate::state::ToastRow {
        id: s.toasts.len() as u64 + 1,
        title: "Large paste".into(),
        body: "Collapsed into a pasted text card.".into(),
        provider_actions: false,
    });
    true
}

/// First non-empty line, trimmed and capped like upstream pastedTextTitle.
pub fn pasted_title(text: &str) -> String {
    for line in text.split('\n') {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            return if trimmed.chars().count() > 140 {
                format!("{}...", trimmed.chars().take(137).collect::<String>())
            } else {
                trimmed.to_string()
            };
        }
    }
    "Pasted text".to_string()
}

/// upstream buildPastedTextBlock + appendPastedTextsToPrompt: the cards ride
/// to the provider as a trailing JSON block after the trimmed prompt.
pub fn append_pasted_block(prompt: &str, pasted: &[(String, usize, usize)]) -> String {
    let usable: Vec<&(String, usize, usize)> = pasted.iter().filter(|(t, _, _)| !t.is_empty()).collect();
    let trimmed = prompt.trim();
    if usable.is_empty() {
        return trimmed.to_string();
    }
    let payload: Vec<serde_json::Value> = usable
        .iter()
        .map(|(t, _, _)| serde_json::json!({"text": t}))
        .collect();
    let block = format!(
        "<pasted_text>\n{}\n</pasted_text>",
        serde_json::to_string(&payload).unwrap_or_default()
    );
    if trimmed.is_empty() {
        block
    } else {
        format!("{trimmed}\n\n{block}")
    }
}

/// upstream extractTrailingPastedTexts: split a transcript prompt back into
/// visible text and pasted-text cards.
pub fn extract_trailing_pasted(prompt: &str) -> (String, Vec<String>) {
    let bytes = prompt.as_bytes();
    let mut search_from = prompt.len();
    // find the last non-whitespace bytes; the block must close the message
    while search_from > 0 && bytes[search_from - 1].is_ascii_whitespace() {
        search_from -= 1;
    }
    const CLOSE: &str = "</pasted_text>";
    let close_start = match search_from.checked_sub(CLOSE.len()) {
        Some(pos) if prompt[pos..search_from] == *CLOSE => pos,
        _ => return (prompt.to_string(), Vec::new()),
    };
    let Some(open_pos) = prompt[..close_start].rfind("<pasted_text>") else {
        return (prompt.to_string(), Vec::new());
    };
    let inner = prompt[open_pos + "<pasted_text>".len()..close_start].trim();
    let visible = prompt[..open_pos].trim_end_matches('\n').to_string();
    // JSON entries first; legacy [#n] entries keep old messages renderable.
    let mut texts: Vec<String> = Vec::new();
    if let Ok(serde_json::Value::Array(entries)) = serde_json::from_str::<serde_json::Value>(inner) {
        for entry in entries {
            if let Some(t) = entry.get("text").and_then(serde_json::Value::as_str) {
                texts.push(t.to_string());
            }
        }
    }
    if texts.is_empty() {
        let mut rest = inner;
        while let Some(start) = rest.find("[#") {
            let after = &rest[start + 2..];
            let Some(close_idx) = after.find(']') else { break };
            let Ok(n) = after[..close_idx].parse::<usize>() else { break };
            let close_tag = format!("[/#{n}]");
            let body = &after[close_idx + 1..];
            if let Some(end) = body.find(&close_tag) {
                texts.push(body[..end].trim_matches('\n').to_string());
                rest = &body[end + close_tag.len()..];
            } else {
                break;
            }
        }
    }
    (visible, texts)
}

pub(crate) fn attachment_display_name(value: &str) -> String {
    if value.starts_with('@') || (!value.contains('/') && !value.contains('\\')) {
        return value.to_string();
    }
    value
        .rsplit(|ch| ch == '/' || ch == '\\')
        .next()
        .filter(|name| !name.is_empty())
        .unwrap_or(value)
        .to_string()
}

pub fn attach_clipboard_image(
    s: &mut crate::state::ShellState,
    content: &rune::ClipboardContent,
) -> bool {
    let Some(image) = content.image() else { return false };
    let Some(name) = save_clipboard_image_png(image.png()) else {
        return false;
    };
    if !s.attachments.contains(&name) {
        s.attachments.push(name.clone());
    }
    s.toasts.push(crate::state::ToastRow {
        id: s.toasts.len() as u64 + 1,
        title: "Image pasted".into(),
        body: format!("Attached {name} from clipboard."),
        provider_actions: false,
    });
    true
}

/// Accept the combined-index selection: skill rows occupy the first
/// `mention_skills.len()` indices, file rows the rest.
pub fn mention_accept_index(s: &mut ShellState, idx: usize) {
    if idx < s.mention_skills.len() {
        let (name, path, _) = s.mention_skills[idx].clone();
        mention_accept_full(s, &name, &path);
        return;
    }
    let file_idx = idx - s.mention_skills.len();
    if let Some((path, _, kind)) = s.mention_results.get(file_idx) {
        // upstream folder mentions carry a trailing slash.
        let mut path = path.clone();
        if kind == "directory" && !path.ends_with('/') {
            path.push('/');
        }
        mention_accept(s, &path);
    }
}

/// Combined selection count: skill rows first, then file rows — the same
/// ordering the upstream command menu gives mention suggestions.
pub fn mention_entry_count(s: &ShellState) -> usize {
    s.mention_skills.len() + s.mention_results.len()
}

fn mentions_popover(s: &ShellState, t: &Synara) -> El {
    if !s.mention_open || active_mention_query(&s.prompt.text).is_none() {
        return el().key("composer-mentions-none");
    }
    if mention_entry_count(s) == 0 {
        return el().key("composer-mentions-empty");
    }
    let mut list = col()
        .key("composer-mentions-popover")
        .w_full()
        .mb(6.0)
        .px(4.0)
        .py(4.0)
        .gap(2.0)
        .radius(10.0)
        .fill(t.card.alpha(0.86))
        .backdrop_blur(14.0)
        .border(1.0, t.border);
    let mut idx = 0usize;
    for (name, path, description) in s.mention_skills.iter() {
        let selected = idx == s.mention_sel;
        let accept_name = name.clone();
        let accept_path = path.clone();
        let label = if description.is_empty() {
            name.clone()
        } else {
            format!("{name}  {description}")
        };
        let row_key = format!("composer-mention-skill-{idx}");
        list = list.child(
            crate::motion::interactive_row(
                row()
                    .key(row_key)
                    .role("button")
                    .label(format!("Use skill {accept_name}"))
                    .w_full()
                    .px(8.0)
                    .py(5.0)
                    .gap(6.0)
                    .radius(6.0)
                    .items_center()
                    .fill(if selected { t.chip_fill } else { rune::Color::TRANSPARENT })
                    .child(text("\u{2726}").font(type_::MONO_CAPTION).color(t.accent_blue))
                    .child(
                        text(label)
                            .font(type_::LABEL)
                            .color(if selected { t.foreground } else { t.muted_foreground })
                            .truncate(),
                    ),
                t.chip_fill,
            )
            .on_press(move |s: &mut ShellState| {
                mention_accept_full(s, &accept_name, &accept_path);
            }),
        );
        idx += 1;
    }
    for (path, parent, kind) in s.mention_results.iter() {
        let selected = idx == s.mention_sel;
        let accept_path = path.clone();
        let basename = path.rsplit('/').next().unwrap_or(path.as_str()).to_string();
        let basename = if kind == "directory" { format!("{basename}/") } else { basename };
        let label = if parent.is_empty() {
            basename
        } else {
            format!("{basename}  {parent}")
        };
        list = list.child(
            crate::motion::interactive_row(
                row()
                    .key(format!("composer-mention-{idx}"))
                    .role("button")
                    .label(format!("Mention {accept_path}"))
                    .w_full()
                    .px(8.0)
                    .py(5.0)
                    .gap(6.0)
                    .radius(6.0)
                    .items_center()
                    .fill(if selected { t.chip_fill } else { rune::Color::TRANSPARENT })
                    .child(text("@").font(type_::MONO_CAPTION).color(t.accent_orange))
                    .child(
                        text(label)
                            .font(type_::LABEL)
                            .color(if selected { t.foreground } else { t.muted_foreground }),
                    ),
                t.chip_fill,
            )
            .on_press(move |s: &mut ShellState| {
                mention_accept(s, &accept_path);
            }),
        );
        idx += 1;
    }
    list.into()
}

fn effort_bars(t: &Synara, effort: usize) -> El {
    let mut bars = row().key("effort-bars").gap(1.0).items_end().h(12.0);
    for i in 0..4 {
        let h = 3.0 + 2.0 * i as f32;
        let filled = i < effort;
        bars = bars.child(
            el().key(format!("bar-{i}"))
                .size(3.0, h)
                .radius(1.0)
                .fill(if filled { t.accent_blue } else { t.border }),
        );
    }
    bars
}

fn model_chip(s: &ShellState, t: &Synara) -> El {
    let model_label = if s.model_explicit {
        display_name(&s.model_name)
    } else {
        "Adaptive".to_string()
    };
    let label_key = if s.model_explicit {
        format!("model-label-{}", s.model_slug)
    } else {
        "model-label-adaptive".to_string()
    };
    crate::motion::interactive_button(
        row().key("model-chip")
            .role("button")
            .label("Model picker")
            .h(CAPSULE_H)
            .px(10.0)
            .gap(6.0)
            .radius(8.0)
            .border(1.0, if s.dark_theme { crate::theme::c("#ffffff10") } else { t.border })
            .items_center()
            .child(if s.model_explicit {
                el().key("model-chip-name-explicit").into()
            } else {
                el().key("model-chip-adaptive-icon")
                    .center()
                    .child(rune::icon(&crate::rail_icons::ADAPTIVE_DOTS, 13.0).color(t.foreground))
                    .into()
            })
            .child(
                crate::motion::composer_label_enter(
                    el().key(label_key).child(
                        text(model_label)
                            .font(type_::LABEL)
                            .color(t.foreground),
                    ),
                ),
            )
            .child(if s.fast_mode {
                text("⚡".to_string())
                    .font(type_::LABEL)
                    .color(t.accent_orange)
                    .into()
            } else {
                el().key("model-chip-fast-none").w(0.0).into()
            })
            .child(if s.model_explicit {
                row().key("model-chip-effort")
                    .gap(6.0)
                    .items_center()
                    .child(
                        text(EFFORTS[s.effort.min(4)])
                            .font(type_::LABEL)
                            .color(t.muted_foreground),
                    )
                    .child(effort_bars(t, s.effort))
                    .into()
            } else {
                el().key("model-chip-effort-none").into()
            }),
        t.chip_fill,
    )
    .on_press(|s: &mut ShellState| {
        s.picker_open = !s.picker_open;
        if s.picker_open {
            if let Some(m) = s.models.iter().find(|m| m.slug == s.model_slug) {
                s.picker_tab = m.provider.clone();
            }
        }
    })
}

fn has_sendable_attachment(s: &ShellState) -> bool {
    !s.pasted_texts.is_empty() || s.attachments.iter().any(|name| !name.starts_with('@'))
}

fn send_button(s: &ShellState, t: &Synara) -> El {
    let has_content = !s.prompt.text.trim().is_empty() || has_sendable_attachment(s);
    if s.working {
        // upstream: while a turn runs the send circle becomes a stop control —
        // prominent fill with a small filled square glyph inside
        return el().key("send-button")
            .role("button")
            .label("Stop turn")
            .size(28.0, 28.0)
            .radius(9999.0)
            .center()
            .fill(t.foreground)
            .press_scale(0.94)
            .press_motion(crate::motion::press_in(), crate::motion::press_out())
            .child(
                el().size(9.0, 9.0).radius(1.5).fill(t.background),
            )
            .on_press(|_s: &mut ShellState| {
                crate::commands::send(crate::commands::ShellCommand::StopTurn);
            });
    }
    el().key("send-button")
        .role("button")
        .label("Send message")
        .size(28.0, 28.0)
        .radius(9999.0)
        .center()
        .fill(if has_content {
            t.foreground
        } else {
            // measured upstream disabled prominent circle: #3a3a3a dark / #cdcdcd light
            crate::theme::c(if s.dark_theme { "#3a3a3a" } else { "#cdcdcd" })
        })
        .press_scale(0.94)
        .press_motion(crate::motion::press_in(), crate::motion::press_out())
        .child(
            rune::icon(&ARROW_UP, 14.0).color(if has_content {
                t.background
            } else {
                crate::theme::c(if s.dark_theme { "#141414" } else { "#ffffff" })
            }),
        )
        .on_press(|s: &mut ShellState| {
            let text = s.prompt.text.clone();
            if !text.trim().is_empty() || has_sendable_attachment(s) {
                let attachments = s.attachments.clone();
                // upstream: pasted-text cards ride inside the message text as
                // a trailing block, so transcript rendering can split them
                // back out.
                let text = crate::composer::append_pasted_block(&text, &s.pasted_texts);
                s.pasted_texts.clear();
                crate::composer::set_prompt_text(s, "");
                s.attachments.clear();
                crate::commands::send(crate::commands::ShellCommand::SendMessage(text, attachments));
            }
        })
}

/// upstream context meter: a small ring beside the model chip showing context
/// window usage; empty state is a plain ring outline.
fn context_meter(t: &Synara) -> El {
    el().key("context-meter")
        .role("button")
        .label("Context usage")
        .size(13.0, 13.0)
        .radius(9999.0)
        .border(1.5, t.muted_foreground)
}

fn plus_button(t: &Synara) -> El {
    crate::motion::interactive_button(
        el().key("composer-plus")
            .role("button")
            .label("Add attachment")
            .size(28.0, 28.0)
            .radius(9999.0)
            .center()
            .fill(t.button_secondary_hover)
            .child(rune::icon(&rune_theme_opencode::icons::PLUS, 13.0).color(t.muted_foreground)),
        t.chip_fill,
    )
    .on_press(|s: &mut ShellState| {
        s.extras_menu_open = !s.extras_menu_open;
    })
}

fn input_editor(s: &ShellState, t: &Synara, placeholder: &str, min_lines: usize, max_lines: usize) -> El {
    // upstream `COMPOSER_PLACEHOLDER_TEXT_CLASS_NAME`: muted ink at 40%, so
    // the empty prompt never reads as already-typed content.
    let placeholder_color = t.muted_foreground.alpha(0.4);
    let field = text_input(&s.prompt, type_::BODY)
        .key("prompt")
        .label("Message composer")
        .w_full()
        .placeholder(placeholder, placeholder_color)
        .color(t.foreground)
        .on_edit(|s: &mut ShellState| &mut s.prompt)
        .on_input_paste(|s: &mut ShellState, content, _tx| {
            attach_clipboard_image(s, content);
            false
        })
        .on_input_change(|s: &mut ShellState, _tx| {
            maybe_prewarm_draft(s);
            maybe_update_mention(s);
            maybe_update_slash_skills(s);
        })
        .on_submit(|s: &mut ShellState, _tx| {
            let text = s.prompt.text.clone();
            if !text.trim().is_empty() || has_sendable_attachment(s) {
                let attachments = s.attachments.clone();
                let text = crate::composer::append_pasted_block(&text, &s.pasted_texts);
                s.pasted_texts.clear();
                crate::composer::set_prompt_text(s, "");
                s.attachments.clear();
                // upstream follow-up behavior preference: with a live turn,
                // Steer mode injects instead of queueing. An armed edit always
                // wins: steering cannot carry an edit-and-resend, and routing
                // one as a plain follow-up would strand the edit target.
                let cmd = if s.followup_steer && s.working && s.edit_target.is_none() {
                    crate::commands::ShellCommand::SendMessageSteer(text, attachments)
                } else {
                    crate::commands::ShellCommand::SendMessage(text, attachments)
                };
                crate::commands::send(cmd);
            }
        });
    rune::auto_grow(field, min_lines, max_lines).grow(1.0)
}

fn attachment_chips(s: &ShellState, t: &Synara) -> Option<El> {
    if s.attachments.is_empty() && s.pasted_texts.is_empty() {
        return None;
    }
    // counts ride in the row key: removing a card must produce a different
    // element key or the stale row stays painted until some unrelated
    // interaction forces a repaint.
    let mut chips = row()
        .key(format!("composer-attachments-{}-{}", s.attachments.len(), s.pasted_texts.len()))
        .px(12.0)
        .pb(2.0)
        .gap(6.0)
        .items_center();
    // upstream pasted-text cards: first-line title with the line/char count,
    // click dismisses.
    for (i, (text_body, lines, chars)) in s.pasted_texts.iter().enumerate() {
        let title = pasted_title(text_body);
        let count = if *lines > 1 { format!("{lines} lines") } else { format!("{chars} chars") };
        chips = chips.child(
            crate::motion::chip_motion_opacity(
                crate::motion::interactive_button(
                    row().key(format!("composer-paste-{i}"))
                        .px(8.0)
                        .py(3.0)
                        .gap(5.0)
                        .items_center()
                        .radius(9999.0)
                        .border(1.0, t.border)
                        .fill(t.chip_fill)
                        .child(rune::icon(&rune_theme_opencode::icons::FILE_DOCUMENT, 10.0).color(t.accent_blue))
                        .child(text(format!("{title} · {count}")).font(type_::LABEL).color(t.foreground).truncate())
                        .child(
                            text("\u{00d7}".to_string())
                                .font(type_::LABEL)
                                .color(t.muted_foreground),
                        ),
                    t.button_secondary_hover,
                ),
            )
            .on_press(move |s: &mut ShellState| {
                if i < s.pasted_texts.len() {
                    s.pasted_texts.remove(i);
                }
            }),
        );
    }
    for (i, name) in s.attachments.iter().enumerate() {
        let nm = name.clone();
        let display = attachment_display_name(name);
        chips = chips.child(
            crate::motion::chip_motion(
                crate::motion::interactive_button(
                    row().key(format!("composer-attach-{i}"))
                        .px(8.0)
                        .py(3.0)
                        .gap(5.0)
                        .items_center()
                        .radius(9999.0)
                        .border(1.0, t.border)
                        .fill(t.chip_fill)
                        .child(rune::icon(&rune_theme_opencode::icons::FILE_DOCUMENT, 10.0).color(t.muted_foreground))
                        .child(text(display).font(type_::LABEL).color(t.foreground))
                        .child(
                            text("\u{00d7}".to_string())
                                .font(type_::LABEL)
                                .color(t.muted_foreground),
                        ),
                    t.button_secondary_hover,
                ),
            )
            .on_press(move |s: &mut ShellState| {
                if let Some(pos) = s.attachments.iter().position(|a| a == &nm) {
                    s.attachments.remove(pos);
                }
            }),
        );
    }
    Some(chips.into())
}

/// Started threads use upstream's compact row while the draft is one short
/// plain line. Attachments or multiline/long drafts expand to the block, as
/// does a narrow pane where the single-row controls would consume the prompt.
fn thread_uses_single_row(s: &ShellState, composer_width: f32) -> bool {
    if !s.attachments.is_empty() || !s.pasted_texts.is_empty() || s.prompt.text.contains('\n') || s.prompt.text.chars().count() > 56 {
        return false;
    }
    let label_width = |value: &str| value.chars().count() as f32 * 6.4;
    let runtime_label = if s.runtime_mode == "approval-required" {
        "Approval required"
    } else {
        "Full access"
    };
    let model_label = if s.model_explicit {
        display_name(&s.model_name)
    } else {
        "Adaptive".to_string()
    };
    // Approximate upstream's measured fit check: fixed circular buttons,
    // context meter, padding and gaps plus the two text-bearing chips. Below
    // 160px of editor the row is not a usable reply field.
    let fixed = 12.0 + 25.0 + 28.0 + 13.0 + 28.0;
    let runtime_w = 46.0 + label_width(runtime_label);
    let mut model_w = 39.0 + label_width(&model_label);
    if s.fast_mode {
        model_w += 10.0;
    }
    if s.model_explicit {
        model_w += 50.0;
    }
    composer_width >= fixed + runtime_w + model_w + 160.0
}

/// Upstream #2505: the first typed character of a new-chat draft boots the
/// Claude runtime in the background, keyed by a client-generated thread id
/// that thread.create later reuses, so the first turn skips process start,
/// init and the MCP handshake. Clearing the draft releases the warm process.
/// Resolves the workspace cwd of the selected thread: its worktree path when
/// the thread runs in one, else the owning project root.
pub fn thread_cwd(s: &ShellState) -> Option<String> {
    let project_root = || {
        s.projects
            .first()
            .map(|p| p.root.clone())
            .filter(|r| !r.is_empty())
    };
    // The home/scratch composer has no thread yet: its provider workspace is
    // the first project, same resolution the draft prewarm uses.
    let Some(tid) = s.selected_thread.as_deref() else {
        return project_root();
    };
    let row = s.threads.iter().find(|t| t.id == tid)?;
    // upstream resolves the folder the provider actually runs in: the
    // thread working directory first (scratch/folderless threads), then the
    // worktree, then the project root.
    if !row.working_directory.is_empty() {
        return Some(row.working_directory.clone());
    }
    if !row.worktree_path.is_empty() {
        return Some(row.worktree_path.clone());
    }
    s.projects
        .iter()
        .find(|p| p.id == row.project_id)
        .map(|p| p.root.clone())
        .filter(|r| !r.is_empty())
        .or_else(project_root)
}

/// Programmatic composer text replacement that preserves keyboard focus.
/// `TextEdit::new` starts unfocused, so swapping the whole value dropped
/// keystrokes until the user clicked the field again (mention acceptance,
/// send-clearing, edit pull-back all hit this).
pub fn set_prompt_text(s: &mut ShellState, text: impl Into<String>) {
    let text = text.into();
    // Mention references only mean something while their token survives in
    // the draft: sending, deleting or overwriting the text drops them.
    let kept = text.clone();
    s.mention_refs.retain(|(tag, _)| kept.contains(tag.as_str()));
    s.prompt.replace_text(text);
}

pub fn close_mention(s: &mut ShellState) {
    s.mention_open = false;
    s.mention_results.clear();
    s.mention_skills.clear();
    s.mention_query.clear();
    s.mention_sel = 0;
}

pub fn maybe_update_mention(s: &mut ShellState) {
    let Some((_at, query)) = active_mention_query(&s.prompt.text) else {
        if s.mention_open {
            close_mention(s);
        }
        return;
    };
    // projects.searchEntries requires a query of at least one character, so
    // a bare `@` does not open the popup.
    if query.is_empty() {
        if s.mention_open {
            close_mention(s);
        }
        return;
    }
    let query = query.to_string();
    if s.mention_open && s.mention_query == query {
        return;
    }
    let Some(cwd) = thread_cwd(s) else {
        return;
    };
    s.mention_open = true;
    s.mention_query = query.clone();
    s.mention_sel = 0;
    s.mention_rev = s.mention_rev.wrapping_add(1);
    let rev = s.mention_rev;
    crate::commands::send(crate::commands::ShellCommand::MentionSearch(cwd, query, rev));
}

fn drafts_path() -> std::path::PathBuf {
    crate::desktop_identity::configured_home_dir().join("rune-drafts.json")
}

/// upstream composerDraftPersistence: drafts survive restarts. The shell
/// keeps the same shape as the in-memory map — thread key to text,
/// attachments and mention references.
pub fn persist_drafts(s: &ShellState) {
    let mut all = s.drafts.clone();
    // the live composer is the draft of wherever it currently sits
    let key = s.selected_thread.clone().unwrap_or_default();
    if s.prompt.text.is_empty() && s.attachments.is_empty() && s.pasted_texts.is_empty() {
        all.remove(&key);
    } else {
        all.insert(key, (s.prompt.text.clone(), s.attachments.clone(), s.mention_refs.clone(), s.pasted_texts.clone()));
    }
    if all.is_empty() {
        let _ = std::fs::remove_file(drafts_path());
        return;
    }
    let entries: Vec<serde_json::Value> = all
        .iter()
        .map(|(k, (text, attachments, refs, pastes))| {
            serde_json::json!({
                "key": k,
                "text": text,
                "attachments": attachments,
                "mentionRefs": refs,
                "pastedTexts": pastes.iter().map(|(t, _, _)| t).collect::<Vec<_>>(),
            })
        })
        .collect();
    let path = drafts_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string(&entries) {
        // atomic-ish write: no half-written draft store after a crash
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, json).is_ok() {
            let _ = std::fs::rename(&tmp, &path);
        }
    }
}

pub fn load_persisted_drafts() -> std::collections::HashMap<String, (String, Vec<String>, Vec<(String, serde_json::Value)>, Vec<(String, usize, usize)>)> {
    let Ok(raw) = std::fs::read_to_string(drafts_path()) else {
        return Default::default();
    };
    let Ok(entries) = serde_json::from_str::<Vec<serde_json::Value>>(&raw) else {
        return Default::default();
    };
    let mut out = std::collections::HashMap::new();
    for entry in entries {
        let Some(key) = entry.get("key").and_then(serde_json::Value::as_str) else { continue };
        let text = entry.get("text").and_then(serde_json::Value::as_str).unwrap_or("").to_string();
        let attachments: Vec<String> = entry
            .get("attachments")
            .and_then(serde_json::Value::as_array)
            .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        let refs: Vec<(String, serde_json::Value)> = entry
            .get("mentionRefs")
            .and_then(serde_json::Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|pair| {
                        let arr = pair.as_array()?;
                        let tag = arr.first()?.as_str()?.to_string();
                        Some((tag, arr.get(1)?.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let pastes: Vec<(String, usize, usize)> = entry
            .get("pastedTexts")
            .and_then(serde_json::Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str())
                    .map(|t| {
                        let lines = t.split('\n').count();
                        let chars = t.len();
                        (t.to_string(), lines, chars)
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.insert(key.to_string(), (text, attachments, refs, pastes));
    }
    out
}

/// Save the current composer draft under `key` and restore the one stored
/// for `new_key` — upstream keeps a separate draft per thread.
pub fn switch_draft(s: &mut ShellState, old_key: &str, new_key: &str) {
    if old_key == new_key {
        return;
    }
    if s.prompt.text.is_empty() && s.attachments.is_empty() && s.pasted_texts.is_empty() {
        s.drafts.remove(old_key);
    } else {
        s.drafts.insert(
            old_key.to_string(),
            (s.prompt.text.clone(), s.attachments.clone(), s.mention_refs.clone(), s.pasted_texts.clone()),
        );
    }
    match s.drafts.get(new_key).cloned() {
        Some((text, attachments, refs, pastes)) => {
            set_prompt_text(s, text);
            s.attachments = attachments;
            s.mention_refs = refs;
            s.pasted_texts = pastes;
        }
        None => {
            set_prompt_text(s, "");
            s.attachments.clear();
            s.mention_refs.clear();
            s.pasted_texts.clear();
        }
    }
    persist_drafts(s);
}

/// upstream: the `/` command menu also lists invocable skills, filtered by
/// the text after the slash. Reuse the mention search plumbing: skills are
/// filtered server-side-independently, so any `/query` keeps them fresh.
pub fn maybe_update_slash_skills(s: &mut ShellState) {
    let trimmed = s.prompt.text.trim_start();
    let slash_active = trimmed.starts_with('/') && !trimmed.contains(' ') && !trimmed.contains('\n');
    if !slash_active {
        if s.slash_skills_open {
            s.slash_skills_open = false;
            s.slash_skills_query.clear();
        }
        return;
    }
    let query = trimmed[1..].to_lowercase();
    if s.slash_skills_open && s.slash_skills_query == query {
        return;
    }
    let Some(cwd) = thread_cwd(s) else {
        return;
    };
    s.slash_skills_open = true;
    s.slash_sel = 0;
    s.slash_skills_query = query.clone();
    s.mention_rev = s.mention_rev.wrapping_add(1);
    let rev = s.mention_rev;
    // a bare `/` has an empty query: the command handler skips the file
    // search then, but the skill catalog fetch is independent and an empty
    // query matches every skill.
    crate::commands::send(crate::commands::ShellCommand::MentionSearch(cwd, query, rev));
}

/// Accept a mention pick: replace the active `@query` with `@path␣` and tag
/// the file as a mention attachment, upstream-style.
pub fn mention_accept(s: &mut ShellState, path: &str) {
    mention_accept_full(s, path, "");
}

/// `path` is the inserted token (file relative path or skill name); a
/// non-empty `skill_path` marks the pick as a skill and carries the SKILL.md
/// absolute path for the structured reference.
pub fn mention_accept_full(s: &mut ShellState, path: &str, skill_path: &str) {
    let Some((at_byte, _)) = active_mention_query(&s.prompt.text) else {
        close_mention(s);
        return;
    };
    // Paths with whitespace cannot survive as a bare `@token` — quote them
    // like the upstream composer does, or the mention fragments at the first
    // space.
    let insert = if path.contains(char::is_whitespace) {
        format!("\"{path}\"")
    } else {
        path.to_string()
    };
    let next = apply_mention_completion(&s.prompt.text, at_byte, &insert);
    crate::composer::set_prompt_text(s, next);
    let tag = format!("@{path}");
    if !s.attachments.contains(&tag) {
        s.attachments.push(tag.clone());
    }
    // The structured reference rides along keyed by its display tag: at send
    // time it becomes a mention/skill pseudo-attachment, so queue drain,
    // steer and edit-and-resend all carry it server-side.
    let reference = if skill_path.is_empty() {
        serde_json::json!({"type": "mention", "name": path.rsplit('/').next().unwrap_or(path), "path": path})
    } else {
        serde_json::json!({"type": "skill", "name": path, "path": skill_path})
    };
    s.mention_refs.retain(|(t, _)| t != &tag);
    s.mention_refs.push((tag, reference));
    close_mention(s);
}

pub fn maybe_prewarm_draft(s: &mut ShellState) {
    // Only the home composer is a draft for a chat that does not exist yet.
    if s.selected_thread.is_some() {
        return;
    }
    if s.prompt.text.trim().is_empty() {
        if let Some(tid) = s.draft_prewarm_id.take() {
            crate::commands::send(crate::commands::ShellCommand::ReleaseDraft(tid));
        }
        return;
    }
    if s.draft_prewarm_id.is_some() {
        return;
    }
    let Some(project) = s.projects.first() else {
        return;
    };
    let thread_id = crate::commands::uuid_pub();
    let found = s
        .models
        .iter()
        .find(|m| m.slug == s.model_slug)
        .or_else(|| s.models.first());
    let model_selection = match found {
        Some(m) if !m.slug.is_empty() => {
            serde_json::json!({"provider": m.provider, "model": m.slug})
        }
        _ => serde_json::json!({"provider": "commandcode", "model": "deepseek/deepseek-v4.1-flash"}),
    };
    s.draft_prewarm_id = Some(thread_id.clone());
    crate::commands::send(crate::commands::ShellCommand::PrewarmDraft {
        thread_id,
        project_id: project.id.clone(),
        runtime_mode: s.runtime_mode.clone(),
        model_selection,
    });
}

fn single_row_composer(s: &ShellState, t: &Synara) -> El {
    // upstream `COMPOSER_SINGLE_ROW_SURFACE_CLASS_NAME`: the leading controls,
    // editor, pickers and send button all live in one pill-shaped glass row.
    let runtime_color = if s.dark_theme {
        crate::theme::c("#e07b42")
    } else {
        t.accent_orange
    };
    let runtime = crate::motion::interactive_button(
        row().key("runtime-mode-chip")
            .role("button")
            .label("Runtime mode")
            .px(6.0)
            .py(3.0)
            .radius(7.0)
            .gap(4.0)
            .items_center()
            .child(rune::icon(&crate::central_icons::CI_SHIELD_ALERT, 12.0).color(runtime_color))
            .child(text(if s.runtime_mode == "approval-required" { "Approval required".to_string() } else { "Full access".to_string() }).font(type_::LABEL).color(runtime_color))
            .child(rune::icon(&CHEVRON_DOWN, 10.0).color(runtime_color)),
        t.chip_fill,
    )
    .on_press(|s: &mut ShellState| {
        s.runtime_menu_open = !s.runtime_menu_open;
    });
    let surface_border = crate::theme::c(if s.dark_theme { "#ffffff06" } else { "#00000006" });
    col().key("composer-column")
        .w_full()
        .child(mentions_popover(s, t))
        .child(
            row().key("composer-surface")
                .w_full()
                .min_h(40.0)
                .pl(6.0)
                .pr(6.0)
                .py(6.0)
                .gap(5.0)
                .items_center()
                .fill(t.card.alpha(0.55))
                .backdrop_blur(28.0)
                .shadow(
                    if s.dark_theme { 6.0 } else { 4.0 },
                    if s.dark_theme { 24.0 } else { 18.0 },
                    Color::BLACK.alpha(if s.dark_theme { 0.30 } else { 0.07 }),
                )
                .border(1.0, surface_border)
                .radius(9999.0)
                .child(plus_button(t))
                .child(runtime)
                .child(input_editor(s, t, if s.working { "Ask for follow-up changes" } else { "Do anything in Synara" }, 1, 1))
                .child(model_chip(s, t))
                .child(context_meter(t))
                .child(send_button(s, t)),
        )
}

fn block_composer(s: &ShellState, t: &Synara, include_project_tray: bool) -> El {
    // upstream home/empty-state composer: three rows inside the card —
    // project/branch + workspace row, editor row with change-model hint,
    // footer row with + / full-access / model chip / send.
    let attach_row: El = attachment_chips(s, t).unwrap_or_else(|| el().key("composer-attachments-none").into());

    // upstream: the editor row is only the input; "Change model" is the chip's
    // accessibility label, never visible text.
    // upstream block editor geometry: 12/14px horizontal padding, 12px top,
    // 8px bottom, and a two-line minimum editor height.
    let editor = row().key("composer-editor")
        .pl(12.0)
        .pr(14.0)
        .pt(12.0)
        .pb(8.0)
        .min_h(68.0)
        .items_start()
        .child(input_editor(s, t, if s.working { "Ask for follow-up changes" } else { "Do anything in Synara" }, 2, 8));

    let runtime_color = if s.dark_theme {
        crate::theme::c("#e07b42")
    } else {
        t.accent_orange
    };
    // upstream footer is flush to the shell edges: 6px left/bottom, 8px right.
    let footer = row().key("composer-footer")
        .pl(6.0)
        .pr(8.0)
        .pb(6.0)
        .gap(6.0)
        .items_center()
        .child(
            crate::motion::interactive_button(
                el().key("composer-plus")
                    .role("button")
                    .label("Add attachment")
                    .size(28.0, 28.0)
                    .center()
                    .fill(if s.dark_theme { crate::theme::c("#242424") } else { t.chip_fill })
                    .radius(9999.0)
                    .child(
                        rune::icon(&rune_theme_opencode::icons::PLUS, 13.0)
                            .color(if s.dark_theme { crate::theme::c("#d4d4d4") } else { t.muted_foreground }),
                    ),
                t.button_secondary_hover,
            )
            .on_press(|s: &mut ShellState| {
                s.extras_menu_open = !s.extras_menu_open;
            }),
        )
        .child(
            crate::motion::interactive_button(
                row().key("runtime-mode-chip")
                    .role("button")
                    .label("Runtime mode")
                    .px(6.0)
                    .py(4.0)
                    .radius(7.0)
                    .gap(5.0)
                    .items_center()
                    .child(rune::icon(&crate::central_icons::CI_SHIELD_ALERT, 13.0).color(runtime_color))
                    .child(
                        text(if s.runtime_mode == "approval-required" {
                            "Approval required".to_string()
                        } else {
                            "Full access".to_string()
                        })
                        .font(type_::LABEL)
                        .color(runtime_color),
                    )
                    .child(
                        rune::icon(&rune_theme_opencode::icons::CHEVRON_DOWN, 11.0).color(runtime_color),
                    ),
                t.chip_fill,
            )
            .on_press(|s: &mut ShellState| {
                s.runtime_menu_open = !s.runtime_menu_open;
            }),
        )
        .child(el().key("footer-spacer").grow(1.0))
        .child(
            row().key("footer-right").gap(8.0).items_center()
                .child(model_chip(s, t))
                .child(if s.surface == "chat" && s.selected_thread.is_some() { context_meter(t) } else { el().key("context-meter-empty").into() }),
        )
        .child(send_button(s, t));

    // upstream home composer: a slim project-chip card sits above the input
    // card — folder icon plus "Work in a project" or the picked project and path.
    // upstream: the composer chip targets the active workspace project —
    // pseudo-projects (kind chat/group) never qualify.
    let proj0 = s.projects.iter().find(|p| p.kind == "project").map(|p| (p.name.clone(), p.root.clone()));
    let (pname, _proot) = proj0.clone().unwrap_or_default();
    let mode_label = match s.composer_thread_mode.as_str() {
        "local" => "Local",
        "temporary" => "Temporary",
        _ => "Worktree",
    };
    // Upstream's empty-landing controls are ghost toolbar capsules: no filled
    // well or outline at rest, only the shared hover wash.
    let chip_bg = if s.dark_theme {
        crate::theme::c("#ffffff08")
    } else {
        crate::theme::c("#00000006")
    };
    let proj_chip = row().key("composer-projchip")
        .w_full()
        .h(32.0)
        .px(6.0)
        .gap(4.0)
        .items_center()
        .child(
            row().key("projchip-host")
                .px(7.0)
                .py(3.0)
                .radius(6.0)
                .gap(4.0)
                .items_center()
                .hover_fill(chip_bg)
                .child(text("This computer").font(type_::LABEL).color(t.foreground))
                .child(rune::icon(&rune_theme_opencode::icons::CHEVRON_DOWN, 10.0).color(t.muted_foreground)),
        )
        .child(
            row().key("projchip-proj")
                .px(7.0)
                .py(3.0)
                .radius(6.0)
                .gap(5.0)
                .items_center()
                .hover_fill(chip_bg)
                .child(rune::icon(&rune_theme_opencode::icons::FOLDER, 12.0).color(t.muted_foreground))
                .child(
                    text(if pname.is_empty() { "Work in a project".to_string() } else { pname.clone() })
                        .font(if pname.is_empty() { type_::LABEL } else { rune::TextStyle::new(13.0, 500.0) })
                        .color(if pname.is_empty() { t.muted_foreground } else { t.foreground }),
                )
                .child(rune::icon(&rune_theme_opencode::icons::CHEVRON_DOWN, 10.0).color(t.muted_foreground)),
        )
        .child(if pname.is_empty() {
            el().key("projchip-branch-none").w(0.0).into()
        } else {
            row().key("projchip-branch")
                .px(7.0)
                .py(3.0)
                .radius(6.0)
                .gap(4.0)
                .items_center()
                .hover_fill(chip_bg)
                .child(text("Rune").font(type_::MONO_CAPTION).color(t.muted_foreground))
                .child(rune::icon(&rune_theme_opencode::icons::CHEVRON_DOWN, 10.0).color(t.muted_foreground))
                .into()
        })
        .child(el().key("projchip-spacer").grow(1.0))
        .child(if pname.is_empty() {
            el().key("projchip-none").w(0.0).into()
        } else {
            row().key("projchip-mode")
                .role("button")
                .label(format!("Thread mode: {mode_label}"))
                .px(8.0)
                .py(3.0)
                .radius(6.0)
                .gap(5.0)
                .items_center()
                .hover_fill(chip_bg)
                .child(rune::icon(&crate::central_icons::CI_CLOCK, 11.5).color(t.muted_foreground))
                .child(text(mode_label.to_string()).font(type_::LABEL).color(t.muted_foreground))
                .on_press(|s: &mut ShellState| {
                    s.composer_thread_mode = match s.composer_thread_mode.as_str() {
                        "worktree" => "local".into(),
                        "local" => "temporary".into(),
                        _ => "worktree".into(),
                    };
                })
                .into()
        });
    // Current upstream uses one glass composer surface. The workspace controls
    // float directly above it; they are not wrapped in a second filled card.
    let surface_border = crate::theme::c(if s.dark_theme { "#ffffff06" } else { "#00000006" });
    col().key("composer-column")
        .w_full()
        .child(mentions_popover(s, t))
        .child(if include_project_tray { proj_chip } else { el().key("composer-projchip-none").h(0.0).into() })
        .child(
            col().key("composer-surface")
                .w_full()
                .fill(t.card.alpha(0.55))
                .backdrop_blur(28.0)
                .shadow(
                    if s.dark_theme { 6.0 } else { 4.0 },
                    if s.dark_theme { 24.0 } else { 18.0 },
                    Color::BLACK.alpha(if s.dark_theme { 0.30 } else { 0.07 }),
                )
                .border(1.0, surface_border)
                .radius(COMPOSER_RADIUS)
                .child(attach_row)
                .child(editor)
                .child(footer),
        )
}

fn composer(s: &ShellState, t: &Synara, pane_width: f32) -> El {
    if s.selected_thread.is_some() {
        let composer_width = (pane_width - 40.0).clamp(0.0, CHAT_COLUMN_MAX);
        if thread_uses_single_row(s, composer_width) {
            single_row_composer(s, t)
        } else {
            block_composer(s, t, false)
        }
    } else {
        block_composer(s, t, true)
    }
}

/// Centered wrapper: the composer column fills the available chat pane up to
/// `CHAT_COLUMN_MAX` so split-view docks never clip the composer or right pane.
pub fn composer_wrap(s: &ShellState, t: &Synara, pane_width: f32) -> El {
    let composer_col = if s.queued_messages.is_empty() || s.selected_thread.is_none() {
        col().key("composer-stack")
            .child(composer(s, t, pane_width).grow(1.0).max_w(CHAT_COLUMN_MAX).min_w(0.0))
    } else {
        // upstream ComposerQueuedHeader: follow-ups waiting for the running
        // turn stack as a panel merging into the top of the composer, each
        // row with edit (pull back into the composer) and cancel actions.
        let mut panel = col().key("queued-panel")
            .w_full()
            .max_w(CHAT_COLUMN_MAX)
            .radius(12.0)
            .border(1.0, t.border)
            .fill(t.card)
            .mb(6.0);
        if let Some(reason) = s.queue_paused_reason.clone() {
            // upstream QueuedComposerPausedNotice: user stops stay neutral,
            // failures warn; resume drains the queue again.
            let detail = match reason.as_str() {
                "error" => "Paused after an error",
                "usage-limit" => "Paused: usage limit",
                _ => "Paused after you stopped the turn",
            };
            panel = panel.child(
                row().key("queued-paused-notice")
                    .w_full()
                    .items_center()
                    .gap(8.0)
                    .px(12.0)
                    .py(6.0)
                    .child(
                        text(format!("Queue paused · {detail}")).font(type_::LABEL).color(t.muted_foreground).grow(1.0),
                    )
                    .child(
                        el().key("queued-resume")
                            .role("button")
                            .label("Resume queued follow-ups")
                            .on_press(move |s: &mut ShellState| {
                                if let Some(tid) = s.selected_thread.clone() {
                                    crate::commands::send(crate::commands::ShellCommand::ResumeQueue(tid));
                                }
                            })
                            .child(
                                el().px(6.0).py(1.0).radius(5.0).border(1.0, t.border)
                                    .child(text("Resume").font(type_::LABEL).color(t.foreground)),
                            ),
                    ),
            );
        }
        for (qi, (mid, qtext, qatts)) in s.queued_messages.iter().enumerate() {
            let preview: String = qtext.chars().take(120).collect();
            let mid_edit = mid.clone();
            let mid_cancel = mid.clone();
            let mid_steer = mid.clone();
            let text_edit = qtext.clone();
            let text_steer = qtext.clone();
            let atts_edit = qatts.clone();
            let atts_steer = qatts.clone();
            // Steer only exists while a turn is live: with no running turn the
            // "steered" message would start as a fresh turn ahead of older
            // queued follow-ups, jumping a queue the user may have paused.
            let mut queued_row = row().key(format!("queued-{qi}"))
                .w_full()
                .items_center()
                .gap(8.0)
                .px(12.0)
                .py(6.0)
                .child(
                    text(preview).font(type_::LABEL).color(t.muted_foreground).wrap().grow(1.0),
                );
            if s.working {
                queued_row = queued_row.child(
                    el().key(format!("queued-{qi}-steer"))
                        .role("button")
                        .label("Steer the running turn with this follow-up")
                        .on_press(move |s: &mut ShellState| {
                            if let Some(tid) = s.selected_thread.clone() {
                                s.carried_attachments = atts_steer.clone();
                                crate::commands::send(crate::commands::ShellCommand::SteerQueuedTurn(
                                    tid, mid_steer.clone(), text_steer.clone(),
                                ));
                            }
                        })
                        .child(
                            el().px(6.0).py(1.0).radius(5.0).border(1.0, t.border)
                                .child(text("Steer").font(type_::LABEL).color(t.foreground)),
                        ),
                );
            }
            panel = panel.child(
                queued_row
                    .child(
                        el().key(format!("queued-{qi}-edit"))
                            .role("button")
                            .label("Edit queued follow-up")
                            .on_press(move |s: &mut ShellState| {
                                if let Some(tid) = s.selected_thread.clone() {
                                    // The queued copy's uploads ride along
                                    // server-side: send_message appends them
                                    // to the re-sent message instead of
                                    // dropping them with the cancelled row.
                                    s.carried_attachments = atts_edit.clone();
                                    crate::commands::send(crate::commands::ShellCommand::CancelQueuedTurn(
                                        tid, mid_edit.clone(), true, text_edit.clone(),
                                    ));
                                }
                            })
                            .child(
                                el().px(6.0).py(1.0).radius(5.0).border(1.0, t.border)
                                    .child(text("Edit").font(type_::LABEL).color(t.foreground)),
                            ),
                    )
                    .child(
                        el().key(format!("queued-{qi}-cancel"))
                            .role("button")
                            .label("Cancel queued follow-up")
                            .on_press(move |s: &mut ShellState| {
                                if let Some(tid) = s.selected_thread.clone() {
                                    crate::commands::send(crate::commands::ShellCommand::CancelQueuedTurn(
                                        tid, mid_cancel.clone(), false, String::new(),
                                    ));
                                }
                            })
                            .child(
                                el().px(6.0).py(1.0).radius(5.0).border(1.0, t.border)
                                    .child(text("Cancel").font(type_::LABEL).color(t.foreground)),
                            ),
                    ),
            );
        }
        col().key("composer-stack")
            .child(panel)
            .child(composer(s, t, pane_width).grow(1.0).max_w(CHAT_COLUMN_MAX).min_w(0.0))
    };
    row().key("composer-wrap")
        .w_full()
        .px(20.0)
        .py(12.0)
        .center()
        .child(composer_col.grow(1.0).max_w(CHAT_COLUMN_MAX).min_w(0.0))
}

/// Builtin slash commands in menu order, shared by the overlay, keyboard
/// navigation and tests.
pub const SLASH_BUILTINS: &[(&str, &str, &str)] = &[
    ("Fork", "Fork this thread into local or a new worktree", "/fork"),
    ("Sidechat", "Open a guarded Side from this thread", "/side"),
    ("Export", "Download this thread as a ZIP archive (thread.json + transcript.md)", "/export"),
    ("Goal", "Set, edit, pause, resume, or clear this thread's persistent goal", "/goal"),
    ("Debug Mode", "Switch this thread into evidence-first debug mode", "/debug"),
    ("Default Mode", "Switch this thread back to normal chat mode", "/default"),
    ("Feedback Synara", "Send feedback to the Synara team", "/feedback"),
    ("Automation", "Create a scheduled automation from this prompt", "/automation"),
];

/// Entries visible for the current slash query: filtered builtins first,
/// then skills — the same sections the overlay renders.
pub fn slash_entries(s: &ShellState) -> (Vec<(&'static str, &'static str, &'static str)>, Vec<(String, String)>) {
    let trimmed = s.prompt.text.trim_start();
    let query = trimmed.strip_prefix('/').unwrap_or("").to_lowercase();
    let builtins = SLASH_BUILTINS
        .iter()
        .copied()
        .filter(|(name, _, cmd)| {
            query.is_empty()
                || name.to_lowercase().contains(&query)
                || cmd.to_lowercase().contains(&query)
        })
        .collect();
    let skills = s
        .mention_skills
        .iter()
        .filter(|(name, _, _)| query.is_empty() || name.to_lowercase().contains(&query))
        .map(|(name, path, _)| (name.clone(), path.clone()))
        .collect();
    (builtins, skills)
}

pub fn slash_entry_count(s: &ShellState) -> usize {
    let (builtins, skills) = slash_entries(s);
    builtins.len() + skills.len()
}

pub fn slash_menu_active(s: &ShellState) -> bool {
    let trimmed = s.prompt.text.trim_start();
    trimmed.starts_with('/') && !trimmed.contains(' ') && !trimmed.contains('\n')
}

/// Accept a slash-menu row: builtins rewrite the draft into the command,
/// skills rewrite it into the skill reference token, upstream-style.
pub fn slash_accept_index(s: &mut ShellState, idx: usize) {
    let (builtins, skills) = slash_entries(s);
    if idx < builtins.len() {
        let (_, _, cmd) = builtins[idx];
        set_prompt_text(s, format!("{cmd} "));
        return;
    }
    if let Some((name, path)) = skills.get(idx - builtins.len()) {
        slash_accept_skill(s, name, path);
    }
}

pub fn slash_accept_skill(s: &mut ShellState, skill_name: &str, skill_path: &str) {
    let token = if skill_name.chars().any(|c| c.is_whitespace()) {
        format!("@\"{}\"", skill_name)
    } else {
        format!("@{skill_name}")
    };
    s.mention_refs.retain(|(t, _)| t != &token);
    s.mention_refs.push((
        token.clone(),
        serde_json::json!({"type": "skill", "name": skill_name, "path": skill_path}),
    ));
    set_prompt_text(s, format!("{token} "));
}

/// Frosted-glass `/` slash-command popover anchored above the composer surface,
/// matching upstream `composerPickerStyles.ts` (`bg-popover/70` + `backdrop-blur-2xl`).
pub fn slash_overlay(s: &ShellState, t: &Synara, k: &rune_kit::Kit) -> El {
    let trimmed = s.prompt.text.trim_start();
    if !trimmed.starts_with('/') || trimmed.contains(' ') || trimmed.contains('\n') {
        return el().key("slash-popover-none");
    }
    let (matches, skill_matches) = slash_entries(s);
    if matches.is_empty() && skill_matches.is_empty() {
        return el().key("slash-popover-empty");
    }
    let icons: [&'static rune::Icon; 8] = [
        &crate::central_icons::CI_EXTERNAL,
        &crate::central_icons::CI_FILE_READ,
        &crate::central_icons::CI_UNDO,
        &crate::central_icons::CI_CHECK_CIRCLE,
        &crate::central_icons::CI_SHIELD_ALERT,
        &crate::central_icons::CI_USER,
        &crate::central_icons::CI_ROBOT,
        &crate::central_icons::CI_LOADER,
    ];
    let panel_w = if s.dock_active == "device" { 356.0 } else { 456.0 };
    let mut panel = col()
        .key("slash-popover")
        .w(panel_w)
        .px(6.0)
        .py(6.0)
        .gap(1.0)
        .radius(12.0)
        .fill(crate::theme::c(if s.dark_theme { "#18181a" } else { "#ffffff" }).alpha(0.74))
        .border(1.0, crate::theme::c(if s.dark_theme { "#ffffff1a" } else { "#00000018" }))
        .child(
            el().key("slash-section-hdr")
                .px(8.0)
                .pt(3.0)
                .pb(5.0)
                .child(text("Built-in").font(type_::MONO_CAPTION).color(t.muted_foreground)),
        );
    for (idx, (name, desc, cmd)) in matches.into_iter().enumerate() {
        let cmd_str = cmd.to_string();
        let selected = idx == s.slash_sel;
        let active_bg = if selected { t.chip_fill } else { Color::TRANSPARENT };
        let ic = icons[idx % icons.len()];
        panel = panel.child(
            crate::motion::interactive_row(
                row()
                    .key(format!("slash-cmd-{idx}"))
                    .role("button")
                    .label(name)
                    .w_full()
                    .px(8.0)
                    .py(6.0)
                    .gap(7.0)
                    .radius(7.0)
                    .fill(active_bg)
                    .items_center()
                    .child(rune::icon(ic, 12.0).color(t.muted_foreground))
                    .child(text(name).font(type_::LABEL).color(t.foreground))
                    .child(
                        el().key(format!("slash-cmd-{idx}-desc"))
                            .grow(1.0)
                            .min_w(0.0)
                            .child(text(desc).font(type_::MONO_CAPTION).color(t.muted_foreground).truncate()),
                    )
                    .child(text(cmd).font(type_::MONO_CAPTION).color(t.muted_foreground)),
                t.chip_fill,
            )
            .on_press(move |s: &mut ShellState| {
                crate::composer::set_prompt_text(s, format!("{cmd_str} "));
            }),
        );
    }
    // upstream ComposerCommandMenu groups invocable skills after the
    // built-in commands in the same `/` menu.
    if !skill_matches.is_empty() {
        panel = panel.child(
            el().key("slash-skills-hdr")
                .px(8.0)
                .pt(3.0)
                .pb(5.0)
                .child(text("Skills").font(type_::MONO_CAPTION).color(t.muted_foreground)),
        );
        let builtin_count = slash_entries(s).0.len();
        for (idx, (name, path)) in skill_matches.into_iter().enumerate() {
            let skill_name = name.clone();
            let skill_path = path.clone();
            let selected = builtin_count + idx == s.slash_sel;
            panel = panel.child(
                crate::motion::interactive_row(
                    row()
                        .key(format!("slash-skill-{idx}"))
                        .role("button")
                        .label(name.clone())
                        .w_full()
                        .px(8.0)
                        .py(6.0)
                        .gap(7.0)
                        .radius(7.0)
                        .fill(if selected { t.chip_fill } else { Color::TRANSPARENT })
                        .items_center()
                        .child(text("\u{2726}").font(type_::LABEL).color(t.accent_blue))
                        .child(text(name).font(type_::LABEL).color(t.foreground))
                        .child(
                            el().key(format!("slash-skill-{idx}-hint"))
                                .grow(1.0)
                                .min_w(0.0)
                                .child(text("Use skill").font(type_::MONO_CAPTION).color(t.muted_foreground).truncate()),
                        ),
                    t.chip_fill,
                )
                .on_press(move |s: &mut ShellState| {
                    crate::composer::slash_accept_skill(s, &skill_name, &skill_path);
                }),
            );
        }
    }
    panel = panel
        .child(el().key("slash-sep").w_full().h(1.0).mt(3.0).mb(2.0).fill(t.border))
        .child(
            el().key("slash-provider-hdr")
                .px(8.0)
                .py(3.0)
                .child(text("Provider").font(type_::MONO_CAPTION).color(t.muted_foreground.alpha(0.55))),
        );
    let floating = crate::motion::popover_motion(panel);
    rune_kit::popover::anchored(k, floating, "composer-column", rune_kit::Placement::TopStart, 8.0)
}

/// Silence unused-import warnings during scaffolding.
#[allow(dead_code)]
fn _unused(t: &Synara) -> Color {
    t.input_border
}
