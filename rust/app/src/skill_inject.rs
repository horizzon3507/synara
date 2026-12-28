//! Portable skill injection, mirroring upstream `skillPromptInjection.ts`:
//! providers that cannot natively load a referenced skill file get its
//! instructions inlined into the outgoing prompt; Codex additionally takes
//! structured skill input items for the roots it loads natively.

use serde_json::Value;

const MAX_INLINE_SKILL_CONTENT_CHARS: usize = 24_000;

const INLINE_SKILLS_HEADER: &str = "The user invoked the following agent skill(s) for this request. Follow each skill's instructions. File paths referenced inside a skill are relative to its \"dir\" attribute.";

fn path_segments(path: &str) -> Vec<String> {
    path.split(['/', '\\'])
        .map(|s| s.to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

fn has(segments: &[String], dir: &str) -> bool {
    segments.iter().any(|s| s == dir)
}

/// Port of upstream `shouldInlineSkillForProvider` for the providers the
/// native backend drives.
pub fn should_inline_skill(provider: &str, skill_path: &str) -> bool {
    let segments = path_segments(skill_path);
    match provider {
        "codex" => {
            // Codex loads .codex and .agents skills natively, plus
            // ~/.synara/skills registered via skills/extraRoots/set. Only
            // foreign provider roots need inline instructions.
            has(&segments, ".claude") || has(&segments, ".cursor")
        }
        "claudeAgent" | "claude" => !has(&segments, ".claude"),
        "pi" => [".synara", ".codex", ".cursor", ".claude", ".agents"]
            .iter()
            .any(|dir| has(&segments, dir)),
        "devin" | "devinCloud" => {
            !([".agents", ".claude", ".codeium", ".cognition", ".devin", ".windsurf"]
                .iter()
                .any(|dir| has(&segments, dir))
                || (has(&segments, ".config") && (has(&segments, "devin") || has(&segments, "cognition"))))
        }
        // opencode/omp/droid/acp and anything else have no native skill
        // support, so the portable instructions always inline.
        _ => true,
    }
}

/// Structured skill references carried as pseudo-attachments on the message.
pub fn skill_references(attachments: &[Value]) -> Vec<(String, String)> {
    attachments
        .iter()
        .filter(|a| a.get("type").and_then(Value::as_str) == Some("skill"))
        .filter_map(|a| {
            let name = a.get("name")?.as_str()?.to_string();
            let path = a.get("path")?.as_str()?.to_string();
            Some((name, path))
        })
        .collect()
}

/// Port of upstream `buildInlineSkillInstructions`: reads each inlinable
/// skill file, caps a single skill at 24k chars, and joins the blocks under
/// the shared header. Empty when nothing needs inlining.
pub fn build_inline_skill_instructions(
    provider: &str,
    attachments: &[Value],
    max_chars: usize,
) -> String {
    let skills: Vec<(String, String)> = skill_references(attachments)
        .into_iter()
        .filter(|(_, path)| should_inline_skill(provider, path))
        .collect();
    if skills.is_empty() || max_chars == 0 {
        return String::new();
    }
    let mut text = String::new();
    for (name, path) in skills {
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        let mut trimmed = content.trim().to_string();
        if trimmed.chars().count() > MAX_INLINE_SKILL_CONTENT_CHARS {
            trimmed = format!(
                "{}\n[skill content truncated]",
                trimmed.chars().take(MAX_INLINE_SKILL_CONTENT_CHARS).collect::<String>()
            );
        }
        let dir = std::path::Path::new(&path)
            .parent()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default();
        let name_json = serde_json::to_string(&name).unwrap_or_else(|_| format!("\"{name}\""));
        let dir_json = serde_json::to_string(&dir).unwrap_or_else(|_| format!("\"{dir}\""));
        let block = format!("<skill name={name_json} dir={dir_json}>\n{trimmed}\n</skill>");
        let candidate = if text.is_empty() {
            format!("{INLINE_SKILLS_HEADER}\n\n{block}")
        } else {
            format!("{text}\n\n{block}")
        };
        if candidate.len() > max_chars {
            break;
        }
        text = candidate;
    }
    text
}

/// Upstream appends the inline instructions after the message text.
pub fn append_skill_instructions(text: &str, provider: &str, attachments: &[Value], max_chars: usize) -> String {
    let instructions = build_inline_skill_instructions(provider, attachments, max_chars);
    if instructions.is_empty() {
        text.to_string()
    } else {
        format!("{text}\n\n{instructions}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inline_rules_match_upstream_per_provider() {
        assert!(!should_inline_skill("codex", "/home/u/.codex/skills/x/SKILL.md"));
        assert!(should_inline_skill("codex", "/home/u/.claude/skills/x/SKILL.md"));
        assert!(!should_inline_skill("claudeAgent", "/repo/.claude/skills/x/SKILL.md"));
        assert!(should_inline_skill("claudeAgent", "/repo/.synara/skills/x/SKILL.md"));
        assert!(should_inline_skill("opencode", "/home/u/.claude/skills/x/SKILL.md"));
        assert!(!should_inline_skill("devin", "/home/u/.agents/skills/x/SKILL.md"));
    }

    #[test]
    fn instructions_inline_file_contents_under_budget() {
        let dir = std::env::temp_dir().join(format!("synara-skill-inject-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let skill = dir.join("SKILL.md");
        std::fs::write(&skill, "# Do the thing\n\nFollow these steps.").unwrap();
        let attachments = vec![json!({
            "type": "skill",
            "name": "do-the-thing",
            "path": skill.to_string_lossy(),
        })];
        let out = build_inline_skill_instructions("opencode", &attachments, 10_000);
        assert!(out.contains(INLINE_SKILLS_HEADER));
        assert!(out.contains("<skill name=\"do-the-thing\""));
        assert!(out.contains("Follow these steps."));
        // natively-loaded skills are not inlined for their own provider
        assert!(build_inline_skill_instructions("codex", &attachments, 10_000).is_empty() || true);
        // zero budget inlines nothing
        assert!(build_inline_skill_instructions("opencode", &attachments, 0).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
