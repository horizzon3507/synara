//! UI→backend command channel. Click handlers are non-blocking: they push a
//! command here, and a dedicated executor thread performs the blocking RPCs
//! against the shared client published by the bridge.

use crate::state::ShellState;
use crate::ws_client::Client;
use rune::AppHandle;
use serde_json::{Value, json};
use std::sync::mpsc::{Sender, channel};
use std::time::Duration;
use std::sync::{Arc, Mutex, OnceLock};

pub enum ShellCommand {
    OpenThread(String),
    SendMessage(String, Vec<String>),
    SendMessageSteer(String, Vec<String>),
    MentionSearch(String, String, u64),
    NewThread,
    TerminalOpen(Option<String>),
    CaptureWindow,
    TerminalWrite(String),
    UpdateProvider(String),
    RefreshProviders,
    FetchRecap,
    FetchTodos,
    FetchAutomations,
    FetchCodeReview,
    FetchReviewDetail(String, String, i64, String),
    FetchReviewDiff(String, String, i64),
    ReviewAction(String, String, i64, String, String, String),
    ReviewCommentPost(String, String, i64, String, String),
    PinReview(String, String, i64, bool),
    SetAutomationEnabled(String, bool),
    RunAutomationNow(String),
    CreateAutomation(String, String, String, String, String, String, String, String, String, i32, i64, String, String),
    DeleteAutomation(String),
    UpdateAutomationFields(String, String, String),
    MarkAutomationRunRead(String, bool),
    CancelAutomationRun(String),
    ArchiveAutomationRun(String),
    CreateTodo(String),
    ToggleTodo(String, bool),
    StopTurn,
    RevertThread(String, i64, &'static str),
    LoadTurnDiff(String, i64, i64, String),
    RespondApproval(String, String, String),
    RespondUserInput(String, String, Value),
    CancelQueuedTurn(String, String, bool, String),
    SteerQueuedTurn(String, String, String),
    ResumeQueue(String),
    ArchiveThread(String),
    PinThread(String, bool),
    DeleteThread(String),
    RenameThread(String, String),
    CreateProject(String, String),
    FetchBillingStatus,
    BillingCheckout(String),
    BillingPortal,
    CanvasList,
    CanvasGet(String),
    CanvasSaveLayout(serde_json::Value),
    CanvasExportPng {
        page: crate::design_canvas::CanvasPage,
        dark: bool,
    },
    BrowserNavigate(String),
    BrowserOpenNative(String),
    FetchProviderUsage,
    /// Upstream #2505: the first typed character of a new-chat draft prewarms
    /// the Claude runtime behind the scenes. Carries the client-generated
    /// draft thread id that thread.create later reuses.
    PrewarmDraft {
        thread_id: String,
        project_id: String,
        runtime_mode: String,
        model_selection: serde_json::Value,
    },
    ReleaseDraft(String),
}

static CMD_TX: OnceLock<Sender<ShellCommand>> = OnceLock::new();
static CLIENT_CELL: OnceLock<Arc<Mutex<Option<Arc<Client>>>>> = OnceLock::new();

pub fn client_cell() -> Arc<Mutex<Option<Arc<Client>>>> {
    CLIENT_CELL
        .get_or_init(|| Arc::new(Mutex::new(None)))
        .clone()
}

pub fn shared_client() -> Option<Arc<Client>> {
    client_cell().lock().ok()?.clone()
}

pub fn send(cmd: ShellCommand) {
    if let Some(tx) = CMD_TX.get() {
        let _ = tx.send(cmd);
    }
}

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn uuid_pub() -> String {
    uuid()
}

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}


/// stats.getRecap wiring for the inbox "Your day so far" card: today's window
/// and yesterday's window in local time, real prompt/token totals.
fn parse_todos(v: serde_json::Value) -> Vec<(String, String, bool)> {
    let arr = if let Some(a) = v.as_array() {
        a.clone()
    } else if let Some(a) = v.get("todos").and_then(|t| t.as_array()) {
        a.clone()
    } else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|t| {
            let id = t.get("id")?.as_str()?.to_string();
            let title = t.get("title").and_then(|x| x.as_str()).unwrap_or("").to_string();
            let done = t.get("completedAt").map(|x| !x.is_null()).unwrap_or(false);
            Some((id, title, done))
        })
        .collect()
}

fn fetch_todos(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    if let Ok(Some(v)) = client.call_result("todo.list", serde_json::Value::Null) {
        let rows = parse_todos(v);
        handle.update(|s, _tx| {
            s.todos = rows;
        });
    }
}

fn cadence_label(schedule: &serde_json::Value) -> String {
    let ty = schedule.get("type").and_then(|v| v.as_str()).unwrap_or("manual");
    match ty {
        "manual" => "Manual".to_string(),
        "project-event" => "On project events".to_string(),
        "once" => "Once".to_string(),
        "interval" => {
            let secs = schedule.get("everySeconds").and_then(|v| v.as_i64()).unwrap_or(0);
            if secs == 3600 {
                "Hourly".to_string()
            } else if secs % 3600 == 0 && secs > 0 {
                format!("Every {} hours", secs / 3600)
            } else if secs == 60 {
                "Every minute".to_string()
            } else if secs % 60 == 0 && secs > 0 {
                format!("Every {} minutes", secs / 60)
            } else if secs == 1 {
                "Every second".to_string()
            } else {
                format!("Every {} seconds", secs)
            }
        }
        "daily" => format!("Daily at {}", schedule.get("timeOfDay").and_then(|v| v.as_str()).unwrap_or("9:00").trim_start_matches('0')),
        "weekdays" => format!("Weekdays at {}", schedule.get("timeOfDay").and_then(|v| v.as_str()).unwrap_or("9:00").trim_start_matches('0')),
        "weekly" => {
            let day = match schedule.get("dayOfWeek").and_then(|v| v.as_i64()).unwrap_or(0) {
                1 => "Mon",
                2 => "Tue",
                3 => "Wed",
                4 => "Thu",
                5 => "Fri",
                6 => "Sat",
                _ => "Sun",
            };
            format!("{} at {}", day, schedule.get("timeOfDay").and_then(|v| v.as_str()).unwrap_or("9:00").trim_start_matches('0'))
        }
        "cron" => format!("Cron {}", schedule.get("expression").and_then(|v| v.as_str()).unwrap_or("")),
        _ => "Manual".to_string(),
    }
}

fn next_run_label(next_run_at: Option<&str>) -> Option<String> {
    let raw = next_run_at?;
    let then = chrono::DateTime::parse_from_rfc3339(raw).ok()?.with_timezone(&chrono::Utc);
    let delta = then - chrono::Utc::now();
    let seconds = delta.num_seconds();
    if seconds < 60 {
        return Some("now".into());
    }
    let minutes = (seconds + 30) / 60;
    if minutes < 60 {
        return Some(if minutes == 1 { "in 1 minute".into() } else { format!("in {minutes} minutes") });
    }
    let hours = (minutes + 30) / 60;
    if hours < 24 {
        return Some(if hours == 1 { "in 1 hour".into() } else { format!("in {hours} hours") });
    }
    let days = (hours + 12) / 24;
    Some(if days == 1 { "in 1 day".into() } else { format!("in {days} days") })
}

fn run_timestamp_label(raw: Option<&str>) -> String {
    let Some(raw) = raw else { return "—".into() };
    let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) else { return raw.to_string() };
    let local = dt.with_timezone(&chrono::Local);
    let now = chrono::Local::now();
    let time = local.format("%H:%M").to_string();
    let day_delta = (local.date_naive() - now.date_naive()).num_days();
    match day_delta {
        0 => format!("Today at {time}"),
        1 => format!("Tomorrow at {time}"),
        -1 => format!("Yesterday at {time}"),
        _ => local.format("%-d %b %Y, %H:%M").to_string(),
    }
}

fn parse_automations(v: serde_json::Value) -> Vec<crate::state::AutomationRow> {
    let defs = v.get("definitions").and_then(|d| d.as_array()).cloned().unwrap_or_default();
    let runs = v.get("runs").and_then(|d| d.as_array()).cloned().unwrap_or_default();
    let memories = v.get("memories").and_then(|d| d.as_array()).cloned().unwrap_or_default();
    defs.iter().filter_map(|d| {
        let id = d.get("id")?.as_str()?.to_string();
        let latest = runs.iter().find(|r| r.get("automationId").and_then(|x| x.as_str()) == Some(id.as_str()));
        let status = latest.and_then(|r| r.get("status")).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let run_id = latest.and_then(|r| r.get("id")).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let unread = latest
            .and_then(|r| r.get("result"))
            .map(|res| {
                res.get("unread").and_then(|x| x.as_bool()).unwrap_or(false)
                    && res.get("archivedAt").map(|x| x.is_null()).unwrap_or(false)
            })
            .unwrap_or(false);
        let enabled = d.get("enabled").and_then(|x| x.as_bool()).unwrap_or(false);
        let cadence = cadence_label(d.get("schedule").unwrap_or(&serde_json::Value::Null));
        let mut segments = vec![cadence.clone()];
        let live = matches!(status.as_str(), "pending" | "claimed" | "running" | "waiting-for-approval");
        if live {
            let label = match status.as_str() {
                "pending" => "Queued",
                "claimed" => "Starting",
                "running" => "Running",
                "waiting-for-approval" => "Waiting for approval",
                _ => "Running",
            };
            segments.push(label.to_string());
        } else if enabled {
            if let Some(nr) = next_run_label(d.get("nextRunAt").and_then(|x| x.as_str())) {
                segments.push(format!("Next run {nr}"));
            }
        } else if let Some(reason) = d.get("disabledReason").and_then(|x| x.as_str()) {
            let count = d.get("consecutiveFailureCount").and_then(|x| x.as_i64()).unwrap_or(0);
            let stopped = match reason {
                "failures" if count == 1 => Some("Stopped after a failed run".to_string()),
                "failures" => Some(format!("Stopped after {count} failed runs")),
                "max-iterations" => Some("Stopped at run limit".to_string()),
                "completion" => Some("Stop condition met".to_string()),
                _ => None,
            };
            if let Some(stopped) = stopped {
                segments.push(stopped);
            }
        }
        if !live && matches!(status.as_str(), "failed" | "cancelled" | "interrupted") {
            segments.push(match status.as_str() { "cancelled" => "Last run cancelled".to_string(), "interrupted" => "Last run interrupted".to_string(), _ => "Last run failed".to_string() });
        }
        let memory = memories.iter()
            .find(|m| m.get("automationId").and_then(|x| x.as_str()) == Some(id.as_str()))
            .and_then(|m| m.get("content"))
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let run_summary = latest
            .and_then(|r| r.get("result"))
            .and_then(|r| r.get("summary"))
            .and_then(|x| x.as_str())
            .or_else(|| latest.and_then(|r| r.get("error")).and_then(|x| x.as_str()))
            .unwrap_or("")
            .to_string();
        let last_run_display = latest
            .map(|r| run_timestamp_label(r.get("finishedAt").and_then(|x| x.as_str()).or_else(|| r.get("startedAt").and_then(|x| x.as_str()))))
            .unwrap_or_else(|| "—".into());
        let automation_id_owned = id.clone();
        Some(crate::state::AutomationRow {
            id,
            name: d.get("name").and_then(|x| x.as_str()).unwrap_or("Automation").to_string(),
            enabled,
            detail: segments.join(" · "),
            prompt: d.get("prompt").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            cadence,
            next_run_at: d.get("nextRunAt").and_then(|x| x.as_str()).map(str::to_string),
            next_run_display: run_timestamp_label(d.get("nextRunAt").and_then(|x| x.as_str())),
            last_run_display,
            run_summary,
            memory,
            project_id: d.get("projectId").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            mode: d.get("mode").and_then(|x| x.as_str()).unwrap_or("standalone").to_string(),
            runtime_mode: d.get("runtimeMode").and_then(|x| x.as_str()).unwrap_or("approval-required").to_string(),
            worktree_mode: d.get("worktreeMode").and_then(|x| x.as_str()).unwrap_or("auto").to_string(),
            status,
            unread,
            run_id,
            runs: {
                let mut rows: Vec<crate::state::AutomationRunRow> = runs.iter()
                    .filter(|r| r.get("automationId").and_then(|x| x.as_str()) == Some(automation_id_owned.as_str()))
                    .filter(|r| r.get("result").and_then(|res| res.get("archivedAt")).map(|x| x.is_null()).unwrap_or(true))
                    .take(20)
                    .map(|r| {
                        let st = r.get("status").and_then(|x| x.as_str()).unwrap_or("").to_string();
                        let res = r.get("result").cloned().unwrap_or(serde_json::Value::Null);
                        let summary = res.get("summary").and_then(|x| x.as_str()).unwrap_or("").to_string();
                        crate::state::AutomationRunRow {
                            id: r.get("id").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                            status: st,
                            summary,
                            time_display: run_timestamp_label(r.get("finishedAt").and_then(|x| x.as_str()).or_else(|| r.get("createdAt").and_then(|x| x.as_str()))),
                            unread: res.get("unread").and_then(|x| x.as_bool()).unwrap_or(false),
                            thread_id: r.get("threadId").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                        }
                    })
                    .collect();
                rows.truncate(20);
                rows
            },
        })
    }).collect()
}

fn set_automation_enabled(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: &str, enabled: bool) {
    if client.call_result("automation.update", serde_json::json!({"id": id, "enabled": enabled})).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn run_automation_now(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: &str) {
    if client.call_result("automation.runNow", serde_json::json!({"automationId": id})).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn archive_automation_run(client: &Arc<Client>, handle: &AppHandle<ShellState>, run_id: &str) {
    if client.call_result("automation.archiveRun", serde_json::json!({"runId": run_id, "archived": true})).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn cancel_automation_run(client: &Arc<Client>, handle: &AppHandle<ShellState>, run_id: &str) {
    if client.call_result("automation.cancelRun", serde_json::json!({"runId": run_id})).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn mark_automation_run_read(client: &Arc<Client>, handle: &AppHandle<ShellState>, run_id: &str, unread: bool) {
    if client.call_result("automation.markRunRead", serde_json::json!({"runId": run_id, "unread": unread})).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn update_automation_fields(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: &str, name: &str, prompt: &str) {
    let mut payload = serde_json::json!({"id": id});
    if !name.trim().is_empty() {
        payload["name"] = serde_json::json!(name.trim());
    }
    payload["prompt"] = serde_json::json!(prompt);
    if client.call_result("automation.update", payload).ok().flatten().is_some() {
        fetch_automations(client, handle);
    }
}

fn delete_automation(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: &str) {
    if client.call_result("automation.delete", serde_json::json!({"id": id})).ok().flatten().is_some() {
        let id_owned = id.to_string();
        handle.update(move |s, _tx| {
            if s.automation_selected.as_deref() == Some(id_owned.as_str()) {
                s.automation_selected = None;
            }
        });
        fetch_automations(client, handle);
    }
}

fn create_automation(client: &Arc<Client>, handle: &AppHandle<ShellState>, project_id: &str, name: &str, prompt: &str, schedule_kind: &str, worktree_mode: &str, mode: &str, runtime: &str, iterations: &str, model: &str, day_of_week: i32, interval_seconds: i64, cron_expression: &str, once_at: &str) {
    // schedule shapes mirror packages/contracts/src/automation.ts upstream.
    let mut schedule = match schedule_kind {
        "manual" => serde_json::json!({"type": "manual"}),
        "once" => serde_json::json!({"type": "once", "runAt": "in 15 minutes"}),
        "daily" => serde_json::json!({"type": "daily", "timeOfDay": "09:00"}),
        "weekdays" => serde_json::json!({"type": "weekdays", "timeOfDay": "09:00"}),
        "weekly" => serde_json::json!({"type": "weekly", "dayOfWeek": day_of_week, "timeOfDay": "09:00"}),
        "custom" => serde_json::json!({"type": "interval", "everySeconds": interval_seconds}),
        "cron" => serde_json::json!({"type": "cron", "expression": cron_expression, "timezone": "UTC"}),
        _ => serde_json::json!({"type": "interval", "everySeconds": 3600}),
    };
    if schedule_kind == "once" {
        // upstream default: 15 minutes from now, ISO.
        let run_at = {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0) + 900;
            let secs = now % 60; let mins = (now / 60) % 60; let hours = (now / 3600) % 24;
            let days = now / 86400;
            // civil-from-days (Howard Hinnant).
            let z = days + 719468;
            let era = if z >= 0 { z } else { z - 146096 } / 146097;
            let doe = z - era * 146097;
            let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
            let y = yoe + era * 400;
            let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
            let mp = (5 * doy + 2) / 153;
            let d = doy - (153 * mp + 2) / 5 + 1;
            let m = if mp < 10 { mp + 3 } else { mp - 9 };
            let yy = if m <= 2 { y + 1 } else { y };
            format!("{yy:04}-{m:02}-{d:02}T{hours:02}:{mins:02}:{secs:02}Z")
        };
        // user-typed "YYYY-MM-DD HH:MM" (treated as UTC) wins over the +15min default
        let typed = once_at.trim();
        let parsed = if typed.len() >= 16 {
            let date_ok = typed.chars().nth(4) == Some('-') && typed.chars().nth(7) == Some('-');
            if date_ok {
                let (dpart, tpart) = typed.split_at(10);
                let tp = tpart.trim_start();
                format!("{dpart}T{tp}:00Z")
            } else {
                run_at.clone()
            }
        } else {
            run_at.clone()
        };
        schedule = serde_json::json!({"type": "once", "runAt": parsed});
    }
    let payload = serde_json::json!({
        "projectId": project_id,
        "name": name.trim(),
        "prompt": prompt,
        "schedule": schedule,
        "enabled": true,
        "modelSelection": {"provider": "commandcode", "model": model},
        "runtimeMode": runtime,
        "interactionMode": interaction_mode(handle),
        "worktreeMode": worktree_mode,
        "mode": mode,
        "stopAfterConsecutiveFailures": 3,
        "acknowledgedRisks": [],
    });
    let mut payload = payload;
    if let Ok(n) = iterations.parse::<i64>() {
        if n > 0 {
            payload["maxIterations"] = serde_json::json!(n);
        }
    }
    if client.call_result("automation.create", payload).ok().flatten().is_some() {
        handle.update(|s, _tx| {
            s.automation_dialog_open = false;
            s.automation_name_input = rune::TextEdit::new("");
            s.automation_prompt_input = rune::TextEdit::new("");
        });
        fetch_automations(client, handle);
    }
}

fn parse_iso_seconds(iso: &str) -> Option<i64> {
    // "YYYY-MM-DDTHH:MM:SS..." UTC — days-from-civil (Howard Hinnant inverse)
    if iso.len() < 19 { return None; }
    let y: i64 = iso.get(0..4)?.parse().ok()?;
    let m: i64 = iso.get(5..7)?.parse().ok()?;
    let d: i64 = iso.get(8..10)?.parse().ok()?;
    let hh: i64 = iso.get(11..13)?.parse().ok()?;
    let mm: i64 = iso.get(14..16)?.parse().ok()?;
    let ss: i64 = iso.get(17..19)?.parse().ok()?;
    let yy = if m <= 2 { y - 1 } else { y };
    let era = if yy >= 0 { yy } else { yy - 399 } / 400;
    let yoe = yy - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(days * 86400 + hh * 3600 + mm * 60 + ss)
}

fn relative_time(iso: &str) -> String {
    // compact upstream-style relative label: 5m / 3h / 2d / 4w
    let then = parse_iso_seconds(iso).unwrap_or(0);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
    let delta = (now - then).max(0);
    if delta < 3600 { format!("{}m", (delta / 60).max(1)) }
    else if delta < 86400 { format!("{}h", delta / 3600) }
    else if delta < 86400 * 7 { format!("{}d", delta / 86400) }
    else { format!("{}w", delta / (86400 * 7)) }
}

fn fetch_review_detail(client: &Arc<Client>, handle: &AppHandle<ShellState>, project_id: &str, repository: &str, number: i64, kind: &str) {
    let tag = if kind == "issue" { "githubInbox.issueDetail" } else { "pullRequests.detail" };
    let payload = serde_json::json!({"projectId": project_id, "repository": repository, "number": number});
    if let Ok(Some(v)) = client.call_result(tag, payload) {
        let title = v.get("title").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let state = v.get("state").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let author = v.get("author").and_then(|a| a.get("login")).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let head = v.get("headBranch").and_then(|x| x.as_str()).unwrap_or("");
        let base = v.get("baseBranch").and_then(|x| x.as_str()).unwrap_or("");
        let adds = v.get("additions").and_then(|x| x.as_i64()).unwrap_or(0);
        let dels = v.get("deletions").and_then(|x| x.as_i64()).unwrap_or(0);
        let meta = format!("#{} {} · {} · {} -> {} · +{} -{}", number, state, author, head, base, adds, dels);
        let _ = &meta;
        let repo = v.get("repository").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let repo_line = format!("{} #{}", repo, number);
        let created = v.get("createdAt").and_then(|x| x.as_str()).unwrap_or("");
        let created_rel = if created.is_empty() { String::new() } else { relative_time(created) };
        let branches = format!("{} -> {}", head, base);
        let state_word = if v.get("isDraft").and_then(|x| x.as_bool()).unwrap_or(false) { "draft".to_string() } else { state.clone() };

        let body = v.get("body").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let body = if body.trim().is_empty() { "No description provided.".to_string() } else { body };
        let mut checks: Vec<(String, String)> = Vec::new();
        if let Some(carr) = v.get("checks").and_then(|x| x.as_array()) {
            for c in carr.iter().take(12) {
                let name = c.get("name").and_then(|x| x.as_str()).unwrap_or("").to_string();
                let status = c.get("status").and_then(|x| x.as_str()).unwrap_or("pending").to_string();
                if !name.is_empty() { checks.push((name, status)); }
            }
        }
        let mut labels: Vec<String> = Vec::new();
        if let Some(larr) = v.get("labels").and_then(|x| x.as_array()) {
            for l in larr.iter().take(8) {
                if let Some(name) = l.get("name").and_then(|x| x.as_str()) {
                    labels.push(name.to_string());
                }
            }
        }
        let mut comments: Vec<crate::state::ReviewComment> = Vec::new();
        if let Some(arr) = v.get("comments").and_then(|x| x.as_array()) {
            for c in arr.iter().take(30) {
                let author = c.get("author").and_then(|a| a.get("login")).and_then(|x| x.as_str()).unwrap_or("ghost").to_string();
                let created = c.get("createdAt").and_then(|x| x.as_str()).unwrap_or("");
                let body = c.get("body").and_then(|x| x.as_str()).unwrap_or("").to_string();
                if body.trim().is_empty() { continue; }
                comments.push(crate::state::ReviewComment {
                    author,
                    reltime: if created.is_empty() { String::new() } else { relative_time(created) },
                    body,
                });
            }
        }
        let mergeable = v.get("mergeable").map(|m| {
            if let Some(b) = m.as_bool() { if b { "MERGEABLE".to_string() } else { "CONFLICTING".to_string() } }
            else { m.as_str().unwrap_or("").to_string() }
        }).unwrap_or_default();
        let is_draft = v.get("isDraft").and_then(|x| x.as_bool()).unwrap_or(false);
        let base_branch = base.to_string();
        let mut reviewers: Vec<String> = Vec::new();
        if let Some(rarr) = v.get("reviewers").and_then(|x| x.as_array()) {
            for r in rarr.iter().take(8) {
                let login = r.get("login").and_then(|x| x.as_str())
                    .or_else(|| r.as_str())
                    .unwrap_or("");
                if !login.is_empty() { reviewers.push(login.to_string()); }
            }
        }
        handle.update(move |s, _tx| {
            s.review_detail_mergeable = mergeable.clone();
            s.review_detail_is_draft = is_draft;
            s.review_detail_base = base_branch.clone();
            s.review_detail_reviewers = reviewers.clone();
            s.review_comments = comments.clone();
            s.review_labels = labels.clone();
            s.review_checks = checks.clone();
            s.review_detail_title = title.clone();
            s.review_detail_meta = meta;
            s.review_detail_state = state_word.clone();
            s.review_detail_repo_line = repo_line.clone();
            s.review_detail_author = author.clone();
            s.review_detail_created = created_rel.clone();
            s.review_detail_branches = branches.clone();
            s.review_detail_body = body;
        });
    }
}

fn fetch_code_review(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    if let Ok(Some(v)) = client.call_result("githubInbox.list", serde_json::json!({})) {
        let mut rows = Vec::new();
        if let Some(items) = v.get("items").and_then(|x| x.as_array()) {
            for it in items {
                let author = it.get("author").and_then(|a| a.get("login")).and_then(|x| x.as_str())
                    .or_else(|| it.get("author").and_then(|x| x.as_str()))
                    .unwrap_or("").to_string();
                let ts = it.get("updatedAt").and_then(|x| x.as_str())
                    .or_else(|| it.get("createdAt").and_then(|x| x.as_str()))
                    .unwrap_or("");
                rows.push(crate::state::ReviewRow {
                    repository: it.get("repository").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    project_id: it.get("projectId").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    number: it.get("number").and_then(|x| x.as_i64()).unwrap_or(0),
                    title: it.get("title").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    author,
                    time_display: relative_time(ts),
                    state: it.get("state").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    kind: it.get("kind").and_then(|x| x.as_str()).unwrap_or("pullRequest").to_string(),
                    is_draft: it.get("isDraft").and_then(|x| x.as_bool()).unwrap_or(false),
                    pinned: it.get("isPinned").and_then(|x| x.as_bool()).unwrap_or(false),
                    created_iso: it.get("createdAt").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    updated_iso: it.get("updatedAt").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                });
            }
        }
        handle.update(move |s, _tx| {
            s.review_items = rows;
        });
    }
}

fn fetch_automations(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    if let Ok(Some(v)) = client.call_result("automation.list", serde_json::json!({})) {
        let rows = parse_automations(v);
        handle.update(|s, _tx| {
            s.automations = rows;
        });
    }
}

fn toggle_todo(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: &str, currently_done: bool) {
    let payload = serde_json::json!({
        "id": id,
        "completed": !currently_done,
    });
    if client.call_result("todo.update", payload).ok().flatten().is_some() {
        fetch_todos(client, handle);
    }
}

fn create_todo(client: &Arc<Client>, handle: &AppHandle<ShellState>, title: &str) {
    let title = title.trim();
    if title.is_empty() {
        return;
    }
    let id = uuid::Uuid::new_v4().to_string();
    let payload = serde_json::json!({
        "id": id,
        "title": title,
    });
    if client.call_result("todo.create", payload).ok().flatten().is_some() {
        handle.update(|s, _tx| {
            s.task_input = rune::TextEdit::new("");
        });
        fetch_todos(client, handle);
    }
}

fn fetch_recap(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    let now = chrono::Local::now();
    // upstream inboxDay: the working day starts at 4am local
    let today_start = now.date_naive().and_hms_opt(4, 0, 0).unwrap();
    // windows must be UTC RFC3339: projections store "...Z" and the backend
    // compares them as strings — mixed offsets break the comparison
    let utc = |ndt: chrono::NaiveDateTime| -> String {
        // the rust port's ISO parser is off-by-one for "+HH:MM" offsets; Z parses correctly
        ndt.and_local_timezone(chrono::Local).unwrap().with_timezone(&chrono::Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    };
    let today_from = utc(today_start);
    let tomorrow_from = utc(today_start + chrono::Duration::days(1));
    let yesterday_start = (now.date_naive() - chrono::Duration::days(1)).and_hms_opt(4, 0, 0).unwrap();
    let yesterday_from = utc(yesterday_start);

    let mk = |from: &str, to: &str| serde_json::json!({"from": from, "to": to, "slotBoundaries": []});
    // hourly boundaries across the working day for the sparkline dashes
    let mut hour_edges: Vec<String> = Vec::new();
    {
        let mut h = today_start;
        loop {
            h = h + chrono::Duration::hours(1);
            let iso = utc(h);
            if iso >= tomorrow_from { break; }
            hour_edges.push(iso);
            if hour_edges.len() > 20 { break; }
        }
    }
    let mk_hourly = |from: &str, to: &str, edges: &[String]| serde_json::json!({"from": from, "to": to, "slotBoundaries": edges});
    let today_r = client.call_result("stats.getRecap", mk_hourly(&today_from, &tomorrow_from, &hour_edges));
    let yesterday_r = client.call_result("stats.getRecap", mk(&yesterday_from, &today_from));
    let account_raw = client.call_result("account.status", serde_json::json!({}));
    let account_state = account_raw
        .as_ref()
        .ok()
        .cloned()
        .flatten()
        .and_then(|v| v.get("state").and_then(|x| x.as_str()).map(|x| x.to_string()))
        .unwrap_or_default();
    let _ = std::fs::write("/tmp/account-debug.json", serde_json::json!({
        "ok": account_raw.as_ref().ok().cloned(),
        "err": account_raw.as_ref().err().cloned(),
    }).to_string());
    let _ = std::fs::write("/tmp/recap-debug.json", serde_json::json!({
        "today_arg": mk(&today_from, &tomorrow_from),
        "today": today_r.as_ref().map(|o| o.clone()).unwrap_or(None),
        "today_err": today_r.as_ref().err().cloned(),
        "yesterday": yesterday_r.as_ref().map(|o| o.clone()).unwrap_or(None),
        "yesterday_err": yesterday_r.as_ref().err().cloned(),
    }).to_string());
    let today = today_r.ok().flatten();
    let yesterday = yesterday_r.ok().flatten();

    let extract = |r: Option<serde_json::Value>| -> (i64, i64) {
        r.map(|v| {
            let t = v.get("totals").cloned().unwrap_or(serde_json::Value::Null);
            let prompts = t.get("prompts").and_then(serde_json::Value::as_i64).unwrap_or(0);
            let tokens = t.get("tokens").map(|tk| {
                tk.get("user").and_then(serde_json::Value::as_i64).unwrap_or(0)
                    + tk.get("automation").and_then(serde_json::Value::as_i64).unwrap_or(0)
                    + tk.get("agent").and_then(serde_json::Value::as_i64).unwrap_or(0)
            }).unwrap_or(0);
            (prompts, tokens)
        }).unwrap_or((0, 0))
    };
    let (tp, tt) = extract(today.clone());
    let (yp, yt) = extract(yesterday);
    // per-hour token totals for the sparkline dashes
    let hour_tokens: Vec<i64> = today
        .as_ref()
        .and_then(|v| v.get("slots"))
        .and_then(serde_json::Value::as_array)
        .map(|slots| {
            slots.iter().map(|sl| {
                sl.get("tokens").map(|tk| {
                    tk.get("user").and_then(serde_json::Value::as_i64).unwrap_or(0)
                        + tk.get("automation").and_then(serde_json::Value::as_i64).unwrap_or(0)
                        + tk.get("agent").and_then(serde_json::Value::as_i64).unwrap_or(0)
                }).unwrap_or(0)
            }).collect()
        })
        .unwrap_or_default();
    let hour_prompts: Vec<i64> = today
        .as_ref()
        .and_then(|v| v.get("slots"))
        .and_then(serde_json::Value::as_array)
        .map(|slots| {
            slots.iter().map(|sl| {
                sl.get("prompts").and_then(serde_json::Value::as_i64).unwrap_or(0)
            }).collect()
        })
        .unwrap_or_default();
    // dominant model across the day, for "mostly with <model>" upstream copy
    let top_model = today
        .as_ref()
        .and_then(|v| v.get("models"))
        .and_then(serde_json::Value::as_array)
        .and_then(|ms| ms.first())
        .and_then(|m| m.get("model").or_else(|| m.get("name")))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();
    // tile grid data: dominant model tokens/turns, top project, agent minutes,
    // failed turns, cache reads — all straight from stats.getRecap totals.
    let model_tokens = today
        .as_ref()
        .and_then(|v| v.get("models"))
        .and_then(serde_json::Value::as_array)
        .and_then(|ms| ms.first())
        .and_then(|m| m.get("tokens"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let model_turns = today
        .as_ref()
        .and_then(|v| v.get("models"))
        .and_then(serde_json::Value::as_array)
        .and_then(|ms| ms.first())
        .and_then(|m| m.get("turns"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let proj = today
        .as_ref()
        .and_then(|v| v.get("projects"))
        .and_then(serde_json::Value::as_array)
        .and_then(|ps| ps.first())
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let proj_title = proj.get("title").and_then(serde_json::Value::as_str).unwrap_or("").to_string();
    let proj_prompts = proj.get("prompts").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let proj_tokens = proj.get("tokens").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let totals_obj = today.as_ref().and_then(|v| v.get("totals")).cloned().unwrap_or(serde_json::Value::Null);
    let agent_ms = totals_obj.get("agentWorkMs").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let failed_turns = totals_obj.get("failedTurns").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let cache_tokens = totals_obj.get("cacheReadTokens").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let chats_count = totals_obj.get("chats").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let total_tokens_all = {
        let tk = totals_obj.get("tokens").cloned().unwrap_or(serde_json::Value::Null);
        tk.get("user").and_then(serde_json::Value::as_i64).unwrap_or(0)
            + tk.get("automation").and_then(serde_json::Value::as_i64).unwrap_or(0)
            + tk.get("agent").and_then(serde_json::Value::as_i64).unwrap_or(0)
    };
    handle.update(move |s, _tx| {
        if !account_state.is_empty() {
            s.account_state = account_state.clone();
        }
        s.recap_today_prompts = tp;
        s.recap_today_tokens = tt;
        s.recap_yesterday_prompts = yp;
        s.recap_yesterday_tokens = yt;
        s.recap_top_model = top_model;
        s.recap_model_tokens = model_tokens;
        s.recap_model_turns = model_turns;
        s.recap_proj_title = proj_title;
        s.recap_proj_prompts = proj_prompts;
        s.recap_proj_tokens = proj_tokens;
        s.recap_agent_ms = agent_ms;
        s.recap_failed_turns = failed_turns;
        s.recap_cache_tokens = cache_tokens;
        s.recap_chats = chats_count;
        s.recap_total_tokens = total_tokens_all;
        s.recap_hour_tokens = hour_tokens;
            s.recap_hour_prompts = hour_prompts;
    });
}

pub fn start_executor(handle: AppHandle<ShellState>) {
    let (tx, rx) = channel::<ShellCommand>();
    let _ = CMD_TX.set(tx);
    std::thread::spawn(move || {
        for cmd in rx {
            let Some(client) = shared_client() else {
                continue;
            };
            match cmd {
                ShellCommand::OpenThread(tid) => open_thread(&client, &handle, tid),
                ShellCommand::NewThread => {
                    handle.update(|s, _tx| {
                        let old_key = s.selected_thread.clone().unwrap_or_default();
                        crate::composer::switch_draft(s, &old_key, "");
                        s.selected_thread = None;
                        crate::composer::close_mention(s);
                        s.messages.clear();
            s.transcript_visible_limit = 80;
                    });
                }
                ShellCommand::SendMessage(text, attachments) => send_message(&client, &handle, text, attachments, None),
                ShellCommand::SendMessageSteer(text, attachments) => send_message(&client, &handle, text, attachments, Some("steer")),
                ShellCommand::PrewarmDraft { thread_id, project_id, runtime_mode, model_selection } => {
                    let body = json!({
                        "threadId": thread_id,
                        "projectId": project_id,
                        "runtimeMode": runtime_mode,
                        "modelSelection": model_selection,
                    });
                    std::thread::spawn(move || {
                        let _ = client.post_json("/api/provider/prewarm-draft", body);
                    });
                }
                ShellCommand::ReleaseDraft(thread_id) => {
                    let body = json!({"threadId": thread_id});
                    std::thread::spawn(move || {
                        let _ = client.post_json("/api/provider/release-draft", body);
                    });
                }
                ShellCommand::StopTurn => stop_turn(&client, &handle),
                ShellCommand::RevertThread(thread_id, turn_count, scope) => {
                    let cmd = json!({
                        "type": "thread.checkpoint.revert",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "turnCount": turn_count,
                        "scope": scope,
                        "createdAt": now_iso(),
                    });
                    let result = client.call_result("orchestration.dispatchCommand", cmd);
                    let errmsg = match &result {
                        Ok(Some(_)) => None,
                        Ok(None) => Some("revert failed: empty reply".to_string()),
                        Err(e) => Some(format!("revert failed: {e}")),
                    };
                    if let Some(errmsg) = errmsg {
                        handle.update(move |s, _tx| {
                            s.status = errmsg;
                        });
                    }
                }
                ShellCommand::LoadTurnDiff(thread_id, from_turn, to_turn, key) => {
                    let result = client.call_result(
                        "orchestration.getTurnDiff",
                        json!({
                            "threadId": thread_id,
                            "fromTurnCount": from_turn,
                            "toTurnCount": to_turn,
                        }),
                    );
                    let diff = match result {
                        Ok(Some(v)) => v.get("diff").and_then(Value::as_str).unwrap_or("").to_string(),
                        _ => String::new(),
                    };
                    handle.update(move |s, _tx| {
                        if diff.is_empty() {
                            s.status = "No diff available for this turn".into();
                        } else {
                            s.change_diff = Some((key, diff));
                        }
                    });
                }
                ShellCommand::RespondApproval(thread_id, request_id, decision) => {
                    let cmd = json!({
                        "type": "thread.approval.respond",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "requestId": request_id,
                        "decision": decision,
                        "createdAt": now_iso(),
                    });
                    if let Err(e) = client.call_result("orchestration.dispatchCommand", cmd) {
                        let msg = format!("approval response failed: {e}");
                        handle.update(move |s, _tx| {
                            s.status = msg;
                        });
                    }
                }
                ShellCommand::ResumeQueue(thread_id) => {
                    let cmd = json!({
                        "type": "thread.queue.resume",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "createdAt": now_iso(),
                    });
                    match client.call_result("orchestration.dispatchCommand", cmd) {
                        Ok(_) => {
                            handle.update(move |s, _tx| {
                                s.queue_paused_reason = None;
                                s.status = "queue resumed".into();
                            });
                        }
                        Err(e) => {
                            let msg = format!("queue resume failed: {e}");
                            handle.update(move |s, _tx| {
                                s.status = msg;
                            });
                        }
                    }
                }
                ShellCommand::MentionSearch(cwd, query, rev) => {
                    let skills_result = client.call_result(
                        "provider.listSkills",
                        json!({ "cwd": cwd }),
                    );
                    // projects.searchEntries requires at least one character;
                    // a bare slash or at-sign still fetches the skill catalog.
                    let result = if query.is_empty() {
                        Ok(None)
                    } else {
                        // upstream mention menu searches files and folders;
                        // omitting kind returns both.
                        client.call_result(
                            "projects.searchEntries",
                            json!({
                                "cwd": cwd,
                                "query": query,
                                "limit": 8,
                            }),
                        )
                    };
                    let skill_query = query.to_ascii_lowercase();
        handle.update(move |s, _tx| {
                        if s.mention_rev == rev {
                            // upstream: skill suggestions join the mention
                            // menu ahead of files; listSkills is unfiltered,
                            // so match the query client-side.
                            s.mention_skills = match &skills_result {
                                Ok(Some(v)) => v
                                    .get("skills")
                                    .and_then(Value::as_array)
                                    .map(|a| {
                                        a.iter()
                                            .filter_map(|sk| {
                                                let name = sk.get("name")?.as_str()?.to_string();
                                                let path = sk.get("path")?.as_str()?.to_string();
                                                let description = sk
                                                    .get("description")
                                                    .and_then(Value::as_str)
                                                    .unwrap_or("")
                                                    .to_string();
                                                if name.to_ascii_lowercase().contains(&skill_query) {
                                                    Some((name, path, description))
                                                } else {
                                                    None
                                                }
                                            })
                                            .take(4)
                                            .collect()
                                    })
                                    .unwrap_or_default(),
                                _ => Vec::new(),
                            };
                        }
                    });
                    handle.update(move |s, _tx| {
                        // A stale reply must not overwrite a newer search.
                        if s.mention_rev != rev {
                            return;
                        }
                        match result {
                            Ok(Some(v)) => {
                                s.mention_results = v
                                    .get("entries")
                                    .and_then(Value::as_array)
                                    .map(|a| {
                                        a.iter()
                                            .filter_map(|e| {
                                                let path = e.get("path")?.as_str()?.to_string();
                                                let parent = e
                                                    .get("parentPath")
                                                    .and_then(Value::as_str)
                                                    .unwrap_or("")
                                                    .to_string();
                                                let kind = e
                                                    .get("kind")
                                                    .and_then(Value::as_str)
                                                    .unwrap_or("file")
                                                    .to_string();
                                                Some((path, parent, kind))
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default();
                            }
                            _ => s.mention_results.clear(),
                        }
                    });
                }
                ShellCommand::SteerQueuedTurn(thread_id, message_id, text) => {
                    // upstream steer-on-queued-row: pull the message out of the
                    // queue and re-dispatch it into the live turn as a steer.
                    let cancel = json!({
                        "type": "thread.queued-turn.cancel",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "messageId": message_id,
                        "createdAt": now_iso(),
                    });
                    match client.call_result("orchestration.dispatchCommand", cancel) {
                        Ok(_) => send_message(&client, &handle, text, Vec::new(), Some("steer")),
                        Err(e) => {
                            let msg = format!("steer queued message failed: {e}");
                            handle.update(move |s, _tx| {
                                s.status = msg;
                            });
                        }
                    }
                }
                ShellCommand::CancelQueuedTurn(thread_id, message_id, edit, text) => {
                    let cmd = json!({
                        "type": "thread.queued-turn.cancel",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "messageId": message_id,
                        "createdAt": now_iso(),
                    });
                    match client.call_result("orchestration.dispatchCommand", cmd) {
                        Ok(_) if edit => {
                            // upstream edit-on-queued-row: drop the queued item
                            // and hand its text back to the composer. An
                            // unsent draft already there must survive — append
                            // instead of replacing it.
                            let text = text.clone();
                            handle.update(move |s, _tx| {
                                let existing = s.prompt.text.clone();
                                let merged = if existing.trim().is_empty() {
                                    text.clone()
                                } else {
                                    format!("{existing}\n\n{}", text.clone())
                                };
                                crate::composer::set_prompt_text(s, merged);
                                s.status = "queued message pulled back for editing".into();
                            });
                        }
                        Ok(_) => {
                            handle.update(move |s, _tx| {
                                s.status = "queued message cancelled".into();
                            });
                        }
                        Err(e) => {
                            let msg = format!("cancel queued message failed: {e}");
                            handle.update(move |s, _tx| {
                                s.status = msg;
                            });
                        }
                    }
                }
                ShellCommand::RespondUserInput(thread_id, request_id, answers) => {
                    let cmd = json!({
                        "type": "thread.user-input.respond",
                        "commandId": uuid(),
                        "threadId": thread_id,
                        "requestId": request_id,
                        "answers": answers,
                        "createdAt": now_iso(),
                    });
                    if let Err(e) = client.call_result("orchestration.dispatchCommand", cmd) {
                        let msg = format!("user-input response failed: {e}");
                        handle.update(move |s, _tx| {
                            s.status = msg;
                        });
                    }
                }
                ShellCommand::RenameThread(tid, title) => {
                    let cmd = json!({
                        "type": "thread.meta.update",
                        "commandId": uuid(),
                        "threadId": tid,
                        "title": title,
                        "createdAt": now_iso(),
                    });
                    let _ = client.call_result("orchestration.dispatchCommand", cmd);
                }
                ShellCommand::CreateProject(name, path) => create_project(&client, &handle, name, path),
                ShellCommand::DeleteThread(tid) => {
                    let cmd = json!({
                        "type": "thread.delete",
                        "commandId": uuid(),
                        "threadId": tid,
                        "createdAt": now_iso(),
                    });
                    let _ = client.call_result("orchestration.dispatchCommand", cmd);
                }
                ShellCommand::PinThread(tid, pinned) => {
                    let cmd = json!({
                        "type": "thread.meta.update",
                        "commandId": uuid(),
                        "threadId": tid,
                        "isPinned": pinned,
                        "createdAt": now_iso(),
                    });
                    let _ = client.call_result("orchestration.dispatchCommand", cmd);
                }
                ShellCommand::ArchiveThread(tid) => {
                    let cmd = json!({
                        "type": "thread.archive",
                        "commandId": uuid(),
                        "threadId": tid,
                        "createdAt": now_iso(),
                    });
                    let _ = client.call_result("orchestration.dispatchCommand", cmd);
                }
                ShellCommand::FetchBillingStatus => fetch_billing_status(&client, &handle),
                ShellCommand::BillingCheckout(interval) => billing_redirect(&client, &handle, "account.billingCheckout", json!({ "interval": interval }), "Opened checkout in browser"),
                ShellCommand::BillingPortal => billing_redirect(&client, &handle, "account.billingPortal", json!({}), "Opened billing portal in browser"),
                ShellCommand::CanvasList => canvas_list(&client, &handle),
                ShellCommand::CanvasGet(id) => canvas_get(&client, &handle, id),
                ShellCommand::CanvasSaveLayout(payload) => canvas_save_layout(&client, &handle, payload),
                ShellCommand::CanvasExportPng { page, dark } => canvas_export_png(&handle, page, dark),
                ShellCommand::BrowserNavigate(url) => browser_navigate(&handle, url),
                ShellCommand::BrowserOpenNative(url) => {
                    if url.starts_with("https://") || url.starts_with("http://") {
                        let helper = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                            .join("../native/webview/synara-webview");
                        let launched = helper.is_file()
                            && std::process::Command::new(&helper).arg(&url).spawn().is_ok();
                        if !launched {
                            let _ = crate::linux_desktop::open_external_url(&url);
                        }
                    }
                }
                ShellCommand::TerminalOpen(project_root) => terminal_open(&client, &handle, project_root),
                ShellCommand::CaptureWindow => capture_window(&handle),
                ShellCommand::TerminalWrite(data) => {
                    let (tid, term) = current_terminal_key(&handle);
                    client.call(
                        "terminal.write",
                        json!({"threadId": tid, "terminalId": term, "data": data}),
                    );
                }
                ShellCommand::UpdateProvider(provider) => {
                    client.call("server.updateProvider", json!({"provider": provider}));
                }
                ShellCommand::FetchRecap => {
                    fetch_recap(&client, &handle);
                    fetch_provider_usage(&client, &handle);
                }
                ShellCommand::FetchProviderUsage => fetch_provider_usage(&client, &handle),
                ShellCommand::FetchTodos => fetch_todos(&client, &handle),
                ShellCommand::FetchAutomations => fetch_automations(&client, &handle),
                ShellCommand::FetchCodeReview => fetch_code_review(&client, &handle),
                ShellCommand::FetchReviewDetail(p, r, n, k) => fetch_review_detail(&client, &handle, &p, &r, n, &k),
                ShellCommand::ReviewCommentPost(p, r, n, body, kind) => {
        let payload = serde_json::json!({"projectId": p, "repository": r, "number": n, "body": body});
        if client.call_result("pullRequests.comment", payload).is_ok() {
            fetch_review_detail(&client, &handle, &p, &r, n, &kind);
        }
    },
    ShellCommand::ReviewAction(p, r, n, act, kind, method) => {
        let payload = serde_json::json!({"projectId": p, "repository": r, "number": n, "action": act, "mergeMethod": method});
        if client.call_result("pullRequests.action", payload).is_ok() {
            fetch_review_detail(&client, &handle, &p, &r, n, &kind);
            fetch_code_review(&client, &handle);
        }
    },
    ShellCommand::FetchReviewDiff(p, r, n) => {
        let payload = serde_json::json!({"projectId": p, "repository": r, "number": n});
        let mut patch = String::new();
        let mut truncated = false;
        let mut available = false;
        if let Ok(Some(v)) = client.call_result("pullRequests.diff", payload) {
            patch = v.get("patch").and_then(|x| x.as_str()).unwrap_or("").to_string();
            truncated = v.get("truncated").and_then(|x| x.as_bool()).unwrap_or(false);
            available = true;
        }
        handle.update(move |s, _tx| {
            s.review_diff = patch;
            s.review_diff_truncated = truncated;
            s.review_diff_state = if available { "ready".into() } else { "unavailable".into() };
        });
    },
    ShellCommand::PinReview(p, r, n, pin) => {
                    let payload = serde_json::json!({"projectId": p, "repository": r, "number": n, "isPinned": pin});
                    if client.call_result("pullRequests.setPinned", payload).is_ok() {
                        fetch_code_review(&client, &handle);
                    }
                },
                ShellCommand::SetAutomationEnabled(id, enabled) => set_automation_enabled(&client, &handle, &id, enabled),
                ShellCommand::RunAutomationNow(id) => run_automation_now(&client, &handle, &id),
                ShellCommand::CreateAutomation(project, name, prompt, kind, worktree, mode, runtime, iterations, model, day, interval, cron, once_at) => create_automation(&client, &handle, &project, &name, &prompt, &kind, &worktree, &mode, &runtime, &iterations, &model, day, interval, &cron, &once_at),
                ShellCommand::DeleteAutomation(id) => delete_automation(&client, &handle, &id),
                ShellCommand::UpdateAutomationFields(id, name, prompt) => update_automation_fields(&client, &handle, &id, &name, &prompt),
                ShellCommand::MarkAutomationRunRead(run_id, unread) => mark_automation_run_read(&client, &handle, &run_id, unread),
                ShellCommand::CancelAutomationRun(run_id) => cancel_automation_run(&client, &handle, &run_id),
                ShellCommand::ArchiveAutomationRun(run_id) => archive_automation_run(&client, &handle, &run_id),
                ShellCommand::CreateTodo(title) => create_todo(&client, &handle, &title),
                ShellCommand::ToggleTodo(id, done) => toggle_todo(&client, &handle, &id, done),
                ShellCommand::RefreshProviders => {
                    client.call("server.refreshProviders", json!({}));
                }
            }
        }
    });
}


fn create_project(client: &Arc<Client>, handle: &AppHandle<ShellState>, name: String, path: String) {
    let path = path.trim().to_string();
    let name = name.trim().to_string();
    if path.is_empty() {
        handle.update(|s, _tx| {
            s.status = "project create failed: choose a folder".into();
        });
        return;
    }
    if !std::path::Path::new(&path).is_dir() {
        handle.update(|s, _tx| {
            s.status = "project create failed: folder does not exist".into();
        });
        return;
    }
    let title = if name.is_empty() {
        std::path::Path::new(&path)
            .file_name()
            .and_then(|part| part.to_str())
            .unwrap_or("Project")
            .to_string()
    } else {
        name
    };
    let cmd = json!({
        "type": "project.create",
        "commandId": uuid(),
        "projectId": uuid(),
        "kind": "project",
        "title": title,
        "workspaceRoot": path,
        "defaultModelSelection": Value::Null,
        "isPinned": false,
        "createdAt": now_iso(),
    });
    let result = client.call_result("orchestration.dispatchCommand", cmd);
    handle.update(move |s, _tx| match result {
        Ok(Some(_)) => {
            s.status = "project added".into();
        }
        Ok(None) => {
            s.status = "project create failed: empty reply".into();
        }
        Err(error) => {
            s.status = format!("project create failed: {error}");
        }
    });
}

/// Fetch any visual spec the transcript has not loaded yet. Cheap: visuals are
/// content-addressed, so each id is fetched once and cached in state.
fn fetch_missing_visual_specs(
    client: &Arc<Client>,
    handle: &AppHandle<ShellState>,
    tid: &str,
) {
    let (tx, rx) = channel();
    handle.update(move |s, _tx2| {
        let missing: Vec<String> = s
            .visuals
            .iter()
            .filter(|v| v.spec.is_none())
            .map(|v| v.visual_id.clone())
            .collect();
        let _ = tx.send(missing);
    });
    let missing = rx.recv().unwrap_or_default();
    for vid in missing {
        let payload = json!({"threadId": tid, "visualId": vid});
        if let Some(res) = client.call("orchestration.getInlineVisual", payload) {
            if let Some(html) = res.get("html").and_then(Value::as_str) {
                let spec = html.to_string();
                let vid2 = vid.clone();
                handle.update(move |s, _tx2| {
                    if let Some(v) = s.visuals.iter_mut().find(|v| v.visual_id == vid2) {
                        v.spec = Some(spec.clone());
                    }
                });
            }
        }
    }
}

fn open_thread(client: &Arc<Client>, handle: &AppHandle<ShellState>, tid: String) {
    handle.update({
        let tid = tid.clone();
        move |s, _tx| {
            let switching_away = s
                .edit_target
                .as_ref()
                .is_some_and(|(edit_tid, _)| edit_tid != &tid);
            // upstream keeps one composer draft per thread. The draft of the
            // thread being left is stashed under its id and the target
            // thread's own draft is restored. Mid-edit, the composer holds
            // the edit prefill rather than the draft, so the edit stash is
            // what gets filed under the old thread instead.
            let old_key = s.selected_thread.clone().unwrap_or_default();
            if old_key != tid {
                if switching_away {
                    s.edit_target = None;
                    if let Some(stashed) = s.edit_stashed_draft.take() {
                        if stashed.is_empty() {
                            s.drafts.remove(&old_key);
                        } else {
                            s.drafts.insert(old_key.clone(), (stashed, Vec::new(), Vec::new(), Vec::new()));
                        }
                        crate::composer::set_prompt_text(s, "");
                        s.attachments.clear();
                        s.mention_refs.clear();
                    }
                }
                crate::composer::switch_draft(s, &old_key, &tid);
            } else if switching_away {
                s.edit_target = None;
                if let Some(stashed) = s.edit_stashed_draft.take() {
                    crate::composer::set_prompt_text(s, stashed);
                }
            }
            s.selected_thread = Some(tid);
            crate::composer::close_mention(s);
            s.messages.clear();
            s.transcript_visible_limit = 80;
            s.status = "loading thread…".into();
            // upstream navigates to the thread route regardless of origin surface
            s.surface = "chat".into();
            // upstream reveals the active thread in the sidebar list
            s.sidebar_chats_open = true;
        }
    });
    let payload = json!({"threadId": tid});
    if let Some(detail) = client.call("orchestration.getThreadDetailSnapshot", payload.clone()) {
        let tid2 = tid.clone();
        handle.update(move |s, _tx| {
            if s.selected_thread.as_deref() == Some(tid2.as_str()) {
                crate::state::apply_thread_detail(s, &detail);
                s.status = "connected".into();
            }
        });
    }
    // upstream projectReactQuery prewarms the search index when a project
    // opens so the first `@` keystroke does not wait for the walk; the
    // server side is idempotent for fresh indexes.
    {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            let _ = tx.send(crate::composer::thread_cwd(s));
        });
        if let Ok(Some(cwd)) = rx.recv() {
            let client = client.clone();
            std::thread::spawn(move || {
                let _ = client.call("projects.prewarmSearchIndex", json!({"cwd": cwd}));
            });
        }
    }
    fetch_missing_visual_specs(&client, &handle, &tid);
    // Safety net: upstream subscription events can be missed entirely when the
    // turn starts and finishes before subscribeThread is live, leaving the
    // transcript frozen at the pre-stream state. Poll the detail snapshot while
    // the turn is active so the transcript always converges.
    {
        let client = client.clone();
        let handle = handle.clone();
        let payload = payload.clone();
        std::thread::spawn(move || {
            for iter in 0..120 {
                std::thread::sleep(Duration::from_millis(1500));
                let still_selected = {
                    let (tx, rx) = channel();
                    handle.update(move |s, _tx| {
                        let sel = s.selected_thread.clone();
                        let working = s.working;
                        let _ = tx.send((sel, working));
                    });
                    rx.recv().unwrap_or((None, false))
                };
                let tid = payload.get("threadId").and_then(Value::as_str).unwrap_or("");
                if still_selected.0.as_deref() != Some(tid) {
                    break;
                }
                if let Some(detail) =
                    client.call("orchestration.getThreadDetailSnapshot", payload.clone())
                {
                                let tid4 = tid.to_string();
                    handle.update(move |s, _tx| {
                        if s.selected_thread.as_deref() == Some(tid4.as_str()) {
                            crate::state::apply_thread_detail(s, &detail);
                        }
                    });
                    fetch_missing_visual_specs(&client, &handle, tid);
                }
                if !still_selected.1 && iter >= 4 {
                    // turn settled (after the startup grace window); stop polling.
                    // upstream regenerates the thread title once the first turn
                    // completes; ask the backend, then refresh the shell snapshot
                    // so the sidebar row and tab pick up the new title.
                    let tid_owned = payload
                        .get("threadId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let regen_client = client.clone();
                    let regen_handle = handle.clone();
                    std::thread::spawn(move || {
                        let _ = regen_client.call(
                            "orchestration.regenerateThreadTitle",
                            json!({"threadId": tid_owned}),
                        );
                        if let Some(snap) = regen_client.call("orchestration.getShellSnapshot", json!({})) {
                            regen_handle.update(move |s, _tx| {
                                crate::state::apply_snapshot(s, &snap);
                            });
                        }
                    });
                    break;
                }
            }
        });
    }
    // Live subscription: each chunk triggers a detail refetch.
    let client = client.clone();
    let handle = handle.clone();
    std::thread::spawn(move || {
        let stream_client = client.clone();
        let fetch_client = client.clone();
        let stream_payload = payload.clone();
        stream_client.call_stream("orchestration.subscribeThread", stream_payload.clone(), move |_values| {
            if let Some(detail) =
                fetch_client.call("orchestration.getThreadDetailSnapshot", stream_payload.clone())
            {
                let tid3 = payload
                    .get("threadId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                handle.update(move |s, _tx| {
                    if s.selected_thread.as_deref() == Some(tid3.as_str()) {
                        crate::state::apply_thread_detail(s, &detail);
                    }
                });
            }
        });
    });
}

fn runtime_mode(handle: &AppHandle<ShellState>) -> String {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let _ = tx.send(s.runtime_mode.clone());
    });
    rx.recv().unwrap_or_else(|_| "full-access".into())
}

fn interaction_mode(handle: &AppHandle<ShellState>) -> String {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let _ = tx.send(s.interaction_mode.clone());
    });
    rx.recv().unwrap_or_else(|_| "default".into())
}

fn model_selection(handle: &AppHandle<ShellState>) -> Value {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let found = s
            .models
            .iter()
            .find(|m| m.slug == s.model_slug)
            .or_else(|| s.models.first());
        let v = match found {
            Some(m) if !m.slug.is_empty() => json!({"provider": m.provider, "model": m.slug}),
            _ => json!({"provider": "commandcode", "model": "deepseek/deepseek-v4.1-flash"}),
        };
        let _ = tx.send(v);
    });
    rx.recv().unwrap_or_else(|_| json!({"provider": "commandcode"}))
}

fn paste_cache_attachment_path_in(root: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    if std::path::Path::new(name).file_name()?.to_str()? != name {
        return None;
    }
    let path = root.join("paste-cache").join(name);
    path.is_file().then_some(path)
}

fn composer_attachment_source_in(
    root: &std::path::Path,
    value: &str,
) -> Result<Option<(std::path::PathBuf, String)>, String> {
    if value.starts_with('@') {
        return Ok(None);
    }
    let path = std::path::Path::new(value);
    let explicit_path = path.is_absolute() || value.contains('/') || value.contains('\\');
    let source = if explicit_path {
        path.to_path_buf()
    } else {
        match paste_cache_attachment_path_in(root, value) {
            Some(path) => path,
            None => return Err(format!("attachment {value} is no longer available")),
        }
    };
    if source.is_dir() {
        return Err(format!("folder attachments are not supported yet: {value}"));
    }
    if !source.is_file() {
        return Err(format!("attachment {value} is no longer available"));
    }
    let name = source
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(value)
        .to_string();
    Ok(Some((source, name)))
}

fn attachment_upload_type(path: &std::path::Path) -> (&'static str, &'static str) {
    let ext = path
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "png" => ("image", "image/png"),
        "jpg" | "jpeg" => ("image", "image/jpeg"),
        "webp" => ("image", "image/webp"),
        "gif" => ("image", "image/gif"),
        "txt" | "log" => ("file", "text/plain"),
        "md" => ("file", "text/markdown"),
        "json" => ("file", "application/json"),
        "pdf" => ("file", "application/pdf"),
        _ => ("file", "application/octet-stream"),
    }
}

fn restored_failed_draft(current: &str, draft: &str) -> String {
    if draft.trim().is_empty() {
        return current.to_string();
    }
    if current.trim().is_empty() {
        return draft.to_string();
    }
    if current.starts_with(draft) {
        return current.to_string();
    }
    format!("{draft}\n{current}")
}

fn validate_attachment_size(
    path: &std::path::Path,
    name: &str,
    kind: &str,
) -> Result<(), String> {
    let size = std::fs::metadata(path)
        .map_err(|error| format!("failed to inspect attachment {name}: {error}"))?
        .len();
    let limit = if kind == "image" { 10 * 1024 * 1024 } else { 25 * 1024 * 1024 };
    if size > limit {
        return Err(format!(
            "attachment {name} is too large ({} MiB maximum)",
            limit / 1024 / 1024
        ));
    }
    Ok(())
}

fn upload_composer_attachments(
    client: &Arc<Client>,
    thread_id: &str,
    values: &[String],
) -> Result<Vec<Value>, String> {
    let root = crate::desktop_identity::configured_home_dir();
    let mut uploaded = Vec::new();
    for value in values {
        let Some((path, name)) = composer_attachment_source_in(&root, value)? else {
            continue;
        };
        let (kind, mime) = attachment_upload_type(&path);
        validate_attachment_size(&path, &name, kind)?;
        let bytes = std::fs::read(&path)
            .map_err(|error| format!("failed to read attachment {name}: {error}"))?;
        let attachment = client
            .upload_attachment(thread_id, kind, &name, mime, &bytes)
            .ok_or_else(|| format!("failed to upload attachment {name}"))?;
        uploaded.push(attachment);
    }
    Ok(uploaded)
}

pub(crate) fn push_send_failure_feedback(s: &mut ShellState, status: &str) {
    s.status = status.to_string();
    let id = s.toasts.iter().map(|toast| toast.id).max().unwrap_or(0) + 1;
    s.toasts.insert(0, crate::state::ToastRow {
        id,
        title: "Message not sent".into(),
        body: status.to_string(),
        provider_actions: false,
    });
}

fn restore_composer_draft(handle: &AppHandle<ShellState>, text: &str, attachment_names: &[String], status: String) {
    let restore = attachment_names.to_vec();
    let draft = text.to_string();
    handle.update(move |s, _tx| {
        for name in restore {
            if !s.attachments.contains(&name) {
                s.attachments.push(name);
            }
        }
        let restored = restored_failed_draft(&s.prompt.text, &draft);
        if restored != s.prompt.text {
            crate::composer::set_prompt_text(s, restored);
        }
        push_send_failure_feedback(s, &status);
    });
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GoalSlashAction {
    Show,
    TooLong,
    Clear,
    Pause,
    Resume,
    Edit,
    Set(String),
}

/// Upstream composerSlashCommands.ts `parseGoalSlashCommandArgs`: control
/// words are reserved unless the objective is escaped with `--`.
fn parse_goal_slash_command(text: &str) -> Option<GoalSlashAction> {
    let rest = text.strip_prefix("/goal")?;
    if !rest.is_empty() && !rest.chars().next().is_some_and(char::is_whitespace) {
        return None;
    }
    let trimmed = rest.trim();
    let literal = trimmed == "--" || trimmed.strip_prefix("--").is_some_and(|tail| tail.chars().next().is_some_and(char::is_whitespace));
    let goal = if literal {
        trimmed.strip_prefix("--").unwrap_or_default().trim()
    } else {
        trimmed
    };
    if goal.is_empty() {
        return Some(GoalSlashAction::Show);
    }
    if !literal {
        match goal.to_lowercase().as_str() {
            "clear" => return Some(GoalSlashAction::Clear),
            "pause" => return Some(GoalSlashAction::Pause),
            "resume" => return Some(GoalSlashAction::Resume),
            "edit" => return Some(GoalSlashAction::Edit),
            _ => {}
        }
    }
    if goal.chars().count() > 4000 {
        return Some(GoalSlashAction::TooLong);
    }
    Some(GoalSlashAction::Set(goal.to_string()))
}

fn push_goal_feedback(s: &mut ShellState, title: &str, body: &str) {
    s.status = if body.is_empty() { title.to_string() } else { format!("{title}: {body}") };
    let id = s.toasts.iter().map(|toast| toast.id).max().unwrap_or(0) + 1;
    s.toasts.insert(0, crate::state::ToastRow {
        id,
        title: title.into(),
        body: body.into(),
        provider_actions: false,
    });
}

fn current_thread_goal(client: &Arc<Client>, thread_id: &str) -> Option<String> {
    client
        .call(
            "orchestration.getThreadDetailSnapshot",
            json!({"threadId": thread_id}),
        )?
        .get("thread")
        .and_then(|thread| thread.get("goal"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn dispatch_goal_meta(client: &Arc<Client>, command: Value) -> Result<(), String> {
    match client.call_result("orchestration.dispatchCommand", command) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err("empty reply".into()),
        Err(error) => Err(error),
    }
}

/// Consume `/goal` in the shell instead of leaking it to the provider. The
/// backend owns admission for start-with-message, so passing that behavior for
/// every new objective is safe: busy or ineligible threads fall back to the
/// same deferred continuation path as upstream.
fn handle_goal_slash_message(
    client: &Arc<Client>,
    handle: &AppHandle<ShellState>,
    text: &str,
    attachment_names: &[String],
    action: GoalSlashAction,
) {
    let existing_thread = handle_thread_target(handle);
    if existing_thread.is_none() && !matches!(action, GoalSlashAction::Set(_)) {
        handle.update(|s, _tx| {
            push_goal_feedback(s, "Thread goal unavailable", "Open a thread before updating its goal");
        });
        return;
    }
    let tid = match existing_thread {
        Some(t) => t,
        None => {
            let title = match &action {
                GoalSlashAction::Set(goal) => goal.as_str(),
                _ => text,
            };
            match create_thread(client, handle, title) {
                Ok(t) => t,
                Err(error) => {
                    restore_composer_draft(handle, text, attachment_names, format!("goal update failed: {error}"));
                    return;
                }
            }
        }
    };
    match action {
        GoalSlashAction::Show => {
            let goal = current_thread_goal(client, &tid).unwrap_or_default();
            handle.update(move |s, _tx| {
                if goal.trim().is_empty() {
                    push_goal_feedback(s, "No thread goal is set", "");
                } else {
                    push_goal_feedback(s, "Thread goal", goal.trim());
                }
            });
        }
        GoalSlashAction::TooLong => {
            handle.update(|s, _tx| {
                push_goal_feedback(s, "Thread goal is too long", "Keep the goal within 4,000 characters");
            });
        }
        GoalSlashAction::Edit => {
            let goal = current_thread_goal(client, &tid).unwrap_or_default();
            handle.update(move |s, _tx| {
                crate::composer::set_prompt_text(s, format!("/goal -- {}", goal.trim()));
            });
        }
        GoalSlashAction::Clear | GoalSlashAction::Pause | GoalSlashAction::Resume | GoalSlashAction::Set(_) => {
            let (patch, success_title) = match &action {
                GoalSlashAction::Clear => (json!({"goal": ""}), "Thread goal cleared"),
                GoalSlashAction::Pause => (json!({"goalPaused": true}), "Thread goal paused"),
                GoalSlashAction::Resume => (json!({"goalPaused": false}), "Thread goal resumed"),
                GoalSlashAction::Set(goal) => (
                    json!({"goal": goal, "goalStartBehavior": "start-with-message"}),
                    "Thread goal updated",
                ),
                _ => unreachable!(),
            };
            let mut command = json!({
                "type": "thread.meta.update",
                "commandId": uuid(),
                "threadId": tid,
                "createdAt": now_iso(),
            });
            if let (Some(target), Some(patch)) = (command.as_object_mut(), patch.as_object()) {
                for (key, value) in patch {
                    target.insert(key.clone(), value.clone());
                }
            }
            match dispatch_goal_meta(client, command) {
                Ok(()) => {
                    handle.update(move |s, _tx| {
                        crate::composer::set_prompt_text(s, "");
                        push_goal_feedback(s, success_title, "");
                    });
                }
                Err(error) => {
                    restore_composer_draft(handle, text, attachment_names, format!("goal update failed: {error}"));
                }
            }
        }
    }
    if !attachment_names.is_empty() {
        let restore = attachment_names.to_vec();
        handle.update(move |s, _tx| {
            for name in restore {
                if !s.attachments.contains(&name) {
                    s.attachments.push(name);
                }
            }
        });
    }
}

fn send_message(
    client: &Arc<Client>,
    handle: &AppHandle<ShellState>,
    text: String,
    attachment_names: Vec<String>,
    dispatch_mode: Option<&str>,
) {
    if let Some(action) = parse_goal_slash_command(&text) {
        handle_goal_slash_message(client, handle, &text, &attachment_names, action);
        return;
    }
    // Edit-and-resend: when the composer was prefilled from a user message,
    // the send goes through the rollback-aware upstream command instead of a
    // fresh turn.
    // Steering targets the live turn, never the message being edited: without
    // this guard a steer sent mid-edit would roll the edited prompt back and
    // prune its conversation tail instead of injecting into the running turn.
    let edit_target: Option<(String, String)> = if dispatch_mode == Some("steer") {
        None
    } else {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            let _ = tx.send(s.edit_target.clone());
        });
        rx.recv().ok().flatten()
    };
    if let Some((edit_tid, edit_mid)) = edit_target {
        let current = handle_thread_target(handle);
        if current.as_deref() == Some(edit_tid.as_str()) {
            let cmd = json!({
                "type": "thread.message.edit-and-resend",
                "commandId": uuid(),
                "threadId": edit_tid,
                "messageId": edit_mid,
                "text": text,
                "runtimeMode": runtime_mode(handle),
                "interactionMode": interaction_mode(handle),
                "modelSelection": model_selection(handle),
                "createdAt": now_iso(),
            });
            let result = client.call_result("orchestration.dispatchCommand", cmd);
            let edit_text = text.clone();
            let queued_attachments = attachment_names.clone();
            handle.update(move |s, _tx| {
                s.edit_target = None;
                match result {
                    Ok(Some(_)) => {
                        // Edit-and-resend carries the original message's
                        // attachments; anything newly queued cannot ride
                        // along, so hand it back instead of dropping it.
                        if !queued_attachments.is_empty() {
                            s.attachments = queued_attachments.clone();
                            s.status = "edited — new attachments can't edit in place, still queued".into();
                        } else {
                            s.status = "sent".into();
                        }
                        // Hand the stashed pre-edit draft back rather than
                        // clearing the composer over it.
                        if let Some(stashed) = s.edit_stashed_draft.take() {
                            crate::composer::set_prompt_text(s, stashed);
                        } else {
                            s.prompt = rune::TextEdit::default();
                        }
                    }
                    other => {
                        // Rejected edits must not lose the typed replacement
                        // or the attachments: the composer already cleared
                        // both on submit.
                        crate::composer::set_prompt_text(s, edit_text.clone());
                        if !queued_attachments.is_empty() {
                            s.attachments = queued_attachments.clone();
                        }
                        s.status = match other {
                            Ok(None) => "edit resend failed: empty reply".into(),
                            Err(e) => format!("edit resend failed: {e}"),
                            Ok(Some(_)) => unreachable!(),
                        };
                    }
                }
            });
            return;
        }
    }
    let tid = handle_thread_target(handle);
    let tid = match tid {
        Some(t) => t,
        None => match create_thread(client, handle, &text) {
            Ok(t) => t,
            Err(error) => {
                restore_composer_draft(handle, &text, &attachment_names, format!("send failed: {error}"));
                return;
            }
        },
    };
    let mut attachments = match upload_composer_attachments(client, &tid, &attachment_names) {
        Ok(attachments) => attachments,
        Err(error) => {
            restore_composer_draft(handle, &text, &attachment_names, error);
            return;
        }
    };
    // Attachments carried over from an edited queued follow-up: already
    // uploaded server-side, so they join the new message without re-upload.
    let carried: Vec<Value> = {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            let _ = tx.send(std::mem::take(&mut s.carried_attachments));
        });
        rx.recv().unwrap_or_default()
    };
    attachments.extend(carried);
    // upstream: workspace file mentions travel as structured mention items,
    // not inline text alone — the composer tagged them as `@path` values,
    // which the uploader skips. They join the message as mention
    // pseudo-attachments so every replay path (queue, steer, edit-and-resend)
    // carries them server-side.
    // Structured references captured when the mention was accepted win over
    // inference; a bare `@tag` without one falls back to a file mention.
    let refs: Vec<(String, Value)> = {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            let _ = tx.send(s.mention_refs.clone());
        });
        rx.recv().unwrap_or_default()
    };
    for value in &attachment_names {
        let Some(rel) = value.strip_prefix('@') else {
            continue;
        };
        if rel.is_empty() {
            continue;
        }
        let structured = refs.iter().find(|(t, _)| t == value).map(|(_, r)| r.clone());
        let mention = structured.unwrap_or_else(|| {
            let name = rel.rsplit(['/', '\\']).next().unwrap_or(rel);
            json!({
                "type": "mention",
                "name": name,
                "path": rel,
            })
        });
        if !attachments.contains(&mention) {
            attachments.push(mention);
        }
    }
    let optimistic_attachments = attachments.clone();
    let plan_source: Option<(String, String)> = {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            let _ = tx.send(s.plan_source.clone());
        });
        rx.recv().ok().flatten()
    };
    let mut cmd = json!({
        "type": "thread.turn.start",
        "commandId": uuid(),
        "threadId": tid,
        "message": {
            "messageId": uuid(),
            "role": "user",
            "text": text,
            "attachments": attachments,
        },
        "runtimeMode": runtime_mode(handle),
        "interactionMode": interaction_mode(handle),
        "modelSelection": model_selection(handle),
        "createdAt": now_iso(),
    });
    if let Some(mode) = dispatch_mode {
        cmd["dispatchMode"] = json!(mode);
    }
    if let Some((plan_tid, plan_id)) = plan_source {
        if plan_tid == tid {
            cmd["sourceProposedPlan"] = json!({"threadId": plan_tid, "planId": plan_id});
            handle.update(move |s, _tx| {
                s.plan_source = None;
            });
        }
    }
    // optimistic: upstream renders the user bubble immediately on send
    let optimistic = text.clone();
    handle.update(move |s, _tx| {
        s.messages.push(crate::state::MessageRow {
            role: "user".into(),
            body: optimistic,
            created_at: now_iso(),
            attachments: optimistic_attachments,
            id: String::new(),
            turn_id: None,
        });
    });
    let result = client.call_result("orchestration.dispatchCommand", cmd);
    handle.update(move |s, _tx| match result {
        Ok(Some(_)) => {
            s.status = "sent".into();
        }
        Ok(None) => {
            s.status = "send failed: empty reply".into();
        }
        Err(e) => {
            s.status = format!("send failed: {e}");
        }
    });
}

fn stop_turn(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    let tid = match handle_thread_target(handle) {
        Some(t) => t,
        None => return,
    };
    let cmd = json!({
        "type": "thread.turn.interrupt",
        "commandId": uuid(),
        "threadId": tid,
        "createdAt": now_iso(),
    });
    let _ = client.call_result("orchestration.dispatchCommand", cmd);
}

fn handle_thread_target(handle: &AppHandle<ShellState>) -> Option<String> {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let _ = tx.send(s.selected_thread.clone());
    });
    rx.recv().ok().flatten()
}

/// Upstream behavior: sending with no open thread auto-creates a thread in the
/// first project, selects it, then starts the turn.
fn create_thread(client: &Arc<Client>, handle: &AppHandle<ShellState>, text: &str) -> Result<String, String> {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let _ = tx.send(s.projects.first().map(|p| p.id.clone()));
    });
    let Some(pid) = rx.recv().ok().flatten() else {
        return Err("no project".into());
    };
    // A draft prewarmed while typing carries its client-generated id;
    // reusing it lets the first turn adopt the warm runtime (#2505).
    let (tx2, rx2) = channel();
    handle.update(move |s, _tx| {
        let _ = tx2.send(s.draft_prewarm_id.take());
    });
    let tid = rx2.recv().ok().flatten().unwrap_or_else(uuid);
    // the title mirrors what the reader sees: pasted-text payloads are not
    // prose, so a paste-only or paste-heavy message titles from the visible
    // text or the paste titles, upstream previewTitle-style.
    let title_source = {
        let (visible, pastes) = crate::composer::extract_trailing_pasted(text);
        if !visible.trim().is_empty() {
            visible
        } else {
            pastes
                .iter()
                .map(|p| crate::composer::pasted_title(p))
                .collect::<Vec<_>>()
                .join("\n")
        }
    };
    let title: String = title_source.chars().take(40).collect();
    let mut create = json!({
        "type": "thread.create",
        "commandId": uuid(),
        "threadId": tid,
        "projectId": pid,
        "title": title,
        "runtimeMode": runtime_mode(handle),
        "interactionMode": interaction_mode(handle),
        "envMode": "local",
        "createdAt": now_iso(),
    });
    for key in ["branch", "worktreePath", "associatedWorktreePath", "associatedWorktreeBranch", "associatedWorktreeRef"] {
        create[key] = Value::Null;
    }
    create["modelSelection"] = model_selection(handle);
    let result = client.call_result("orchestration.dispatchCommand", create);
    match result {
        Ok(Some(_)) => {
            let tid2 = tid.clone();
            handle.update(move |s, _tx| {
                s.selected_thread = Some(tid2);
                crate::composer::close_mention(s);
                s.messages.clear();
            s.transcript_visible_limit = 80;
            });
            // pick up live streaming for the new thread
            crate::commands::send(ShellCommand::OpenThread(tid.clone()));
            Ok(tid)
        }
        other => {
            let err = match other {
                Ok(None) => "empty reply".to_string(),
                Err(e) => e,
                _ => unreachable!(),
            };
            Err(format!("thread create failed: {err}"))
        }
    }
}

fn current_terminal_key(handle: &AppHandle<ShellState>) -> (String, String) {
    let (tx, rx) = channel();
    handle.update(move |s, _tx| {
        let tid = s.selected_thread.clone().unwrap_or_else(|| "shell".to_string());
        let _ = tx.send(tid);
    });
    let tid = rx.recv().unwrap_or_else(|_| "shell".to_string());
    (tid, "main".to_string())
}

fn terminal_open(client: &Arc<Client>, handle: &AppHandle<ShellState>, project_root: Option<String>) {
    let (tid, term) = current_terminal_key(handle);
    let cwd = {
        let (tx, rx) = channel();
        handle.update(move |s, _tx| {
            // upstream opens the terminal in the thread workspace; the shell
            // previously passed the project *name* as cwd, which never exists.
            // A project-scoped open (the sidebar project button) pins the
            // workspace to that project instead of the selected thread's.
            let cwd = project_root
                .clone()
                .filter(|r| !r.is_empty())
                .or_else(|| crate::composer::thread_cwd(s))
                .unwrap_or_else(|| {
                    s.projects
                        .first()
                        .map(|p| p.root.clone())
                        .filter(|r| !r.is_empty())
                        .unwrap_or_else(|| "/tmp".to_string())
                });
            let _ = tx.send(cwd);
        });
        rx.recv().unwrap_or_else(|_| "/tmp".to_string())
    };
    let result = client.call(
        "terminal.open",
        json!({
            "threadId": tid,
            "terminalId": term,
            "cwd": cwd,
            "cols": 100,
            "rows": 30,
            "streamOutput": true,
        }),
    );
    if let Some(snap) = result {
        let history = snap
            .get("history")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        handle.update(move |s, _tx| {
            s.terminal_active = true;
            s.set_terminal_output(history.clone());
        });
    } else {
        // already open or error: mark active anyway so output events render.
        handle.update(move |s, _tx| {
            s.terminal_active = true;
        });
    }
}

fn capture_window(handle: &AppHandle<ShellState>) {
    // interactive macOS window picker: the user clicks a window and the shot lands
    // as a composer attachment, matching upstream AppSnap capture behavior.
    let path = format!("/tmp/synara-appsnap-{}.png", uuid());
    let p = path.clone();
    let handle = handle.clone();
    std::thread::spawn(move || {
        let _ = std::process::Command::new("screencapture")
            .args(["-w", "-o", &p])
            .status();
        if std::path::Path::new(&p).exists() {
            let attachment = p.clone();
            handle.update(move |s, _tx| {
                if !s.attachments.contains(&attachment) {
                    s.attachments.push(attachment.clone());
                }
            });
        }
    });
}

pub(crate) fn parse_billing_status(v: &Value) -> (bool, String, bool, bool, bool, String, Vec<crate::state::BillingPlan>) {
    let available = v.get("available").and_then(Value::as_bool).unwrap_or(false);
    let access = v.get("access").and_then(Value::as_str).unwrap_or("none").to_string();
    let can_checkout = v.get("canCheckout").and_then(Value::as_bool).unwrap_or(false);
    let can_manage = v.get("canManage").and_then(Value::as_bool).unwrap_or(false);
    let cancel_at_period_end = v.get("cancelAtPeriodEnd").and_then(Value::as_bool).unwrap_or(false);
    let valid_until = v.get("validUntil").and_then(Value::as_str).unwrap_or("").to_string();
    let plans = v
        .get("plans")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|p| {
                    let interval = p.get("interval")?.as_str()?.to_string();
                    let amount_minor = p.get("amountMinor")?.as_i64()?;
                    let currency = p.get("currency").and_then(Value::as_str).unwrap_or("USD").to_string();
                    Some(crate::state::BillingPlan { interval, amount_minor, currency })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    (available, access, can_checkout, can_manage, cancel_at_period_end, valid_until, plans)
}

fn fetch_billing_status(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    handle.update(|s, _tx| {
        s.billing_status = "loading".into();
        s.billing_error.clear();
    });
    match client.call_result("account.billingStatus", json!({})) {
        Ok(Some(v)) => {
            let (available, access, can_checkout, can_manage, cancel_at_period_end, valid_until, plans) =
                parse_billing_status(&v);
            handle.update(move |s, _tx| {
                s.billing_status = "loaded".into();
                s.billing_available = available;
                s.billing_access = access;
                s.billing_can_checkout = can_checkout;
                s.billing_can_manage = can_manage;
                s.billing_cancel_at_period_end = cancel_at_period_end;
                s.billing_valid_until = valid_until;
                s.billing_plans = plans;
                s.billing_error.clear();
            });
        }
        Ok(None) => {
            handle.update(|s, _tx| {
                s.billing_status = "error".into();
                s.billing_error = "Empty billing response from server".into();
            });
        }
        Err(err) => {
            handle.update(move |s, _tx| {
                s.billing_status = "error".into();
                s.billing_error = err;
            });
        }
    }
}

fn billing_redirect(client: &Arc<Client>, handle: &AppHandle<ShellState>, tag: &str, payload: Value, ok_msg: &str) {
    handle.update(|s, _tx| {
        s.billing_busy = true;
        s.billing_error.clear();
    });
    match client.call_result(tag, payload) {
        Ok(Some(v)) => {
            let url = v.get("url").and_then(Value::as_str).unwrap_or("").to_string();
            if url.starts_with("https://") || url.starts_with("http://") {
                let _ = crate::linux_desktop::open_external_url(&url);
                let msg = ok_msg.to_string();
                handle.update(move |s, _tx| {
                    s.billing_busy = false;
                    s.billing_error.clear();
                    s.toasts.push(crate::state::ToastRow {
                        id: s.toasts.len() as u64 + 1,
                        title: "Synara Alto (Pro)".into(),
                        body: msg,
                        provider_actions: false,
                    });
                });
            } else {
                handle.update(|s, _tx| {
                    s.billing_busy = false;
                    s.billing_error = "Invalid checkout redirect URL".into();
                });
            }
        }
        Ok(None) => {
            handle.update(|s, _tx| {
                s.billing_busy = false;
                s.billing_error = "No redirect URL returned".into();
            });
        }
        Err(err) => {
            handle.update(move |s, _tx| {
                s.billing_busy = false;
                s.billing_error = err;
            });
        }
    }
}

fn canvas_list(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    match client.call_result("canvas.list", json!({})) {
        Ok(Some(v)) => {
            let works = crate::design_canvas::parse_canvas_list(&v);
            let first_id = works.first().map(|w| w.id.clone());
            handle.update(move |s, _tx| {
                s.canvas.pro_locked = false;
                if !works.is_empty() {
                    s.canvas.works = works;
                }
            });
            if let Some(wid) = first_id {
                canvas_get(client, handle, wid);
            }
        }
        Err(err) if err.contains("PRO_REQUIRED") => {
            handle.update(|s, _tx| {
                s.canvas.pro_locked = true;
            });
        }
        _ => {}
    }
}

fn canvas_get(client: &Arc<Client>, handle: &AppHandle<ShellState>, id: String) {
    if let Ok(Some(v)) = client.call_result("canvas.get", json!({ "id": id })) {
        if let Some((title, pages)) = crate::design_canvas::parse_canvas_work(&v) {
            handle.update(move |s, _tx| {
                s.canvas.active_work_id = id;
                s.canvas.active_work_title = title;
                if !pages.is_empty() {
                    s.canvas.pages = pages;
                    s.canvas.active_page_idx = 0;
                    s.canvas.selected_frame_id =
                        s.canvas.pages[0].frames.first().map(|f| f.id.clone());
                }
            });
        }
    }
}

fn canvas_save_layout(client: &Arc<Client>, handle: &AppHandle<ShellState>, payload: serde_json::Value) {
    match client.call_result("canvas.layout", payload) {
        Ok(_) => {
            handle.update(|s, _tx| {
                s.canvas.status_msg = "Saved".into();
            });
        }
        Err(err) if err.contains("PRO_REQUIRED") => {
            handle.update(|s, _tx| {
                s.canvas.pro_locked = true;
            });
        }
        _ => {}
    }
}

fn canvas_export_png(
    handle: &AppHandle<ShellState>,
    page: crate::design_canvas::CanvasPage,
    dark: bool,
) {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    let slug: String = page
        .title
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '-' })
        .collect();
    let ts = chrono::Utc::now().timestamp();
    let out_path = std::path::PathBuf::from(home)
        .join("Desktop")
        .join(format!("synara-design-{}-{}.png", slug.trim_matches('-'), ts));
    match crate::design_canvas::export_page_png(&page, dark, &out_path) {
        Ok((w, h)) => {
            let label = format!("Exported {w}×{h} → {}", out_path.display());
            handle.update(move |s, _tx| {
                s.canvas.status_msg = format!("Exported {w}×{h}");
                s.toasts.push(crate::state::ToastRow {
                    id: s.toasts.len() as u64 + 1,
                    title: "Synara Design".into(),
                    body: label,
                    provider_actions: false,
                });
            });
        }
        Err(err) => {
            handle.update(move |s, _tx| {
                s.canvas.status_msg = format!("Export failed: {err}");
            });
        }
    }
}

pub fn extract_html_title_and_text(html: &str) -> (String, String) {
    let lower = html.to_ascii_lowercase();
    let title = if let (Some(a), Some(b)) = (lower.find("<title>"), lower.find("</title>")) {
        if a + 7 < b {
            html[a + 7..b].trim().to_string()
        } else {
            String::new()
        }
    } else {
        String::new()
    };
    let mut text_out = String::with_capacity(html.len().min(4096));
    let mut in_tag = false;
    let mut last_ws = true;
    for ch in html.chars() {
        if text_out.len() >= 4000 {
            break;
        }
        match ch {
            '<' => in_tag = true,
            '>' => {
                in_tag = false;
                if !last_ws {
                    text_out.push(' ');
                    last_ws = true;
                }
            }
            c if !in_tag => {
                if c.is_whitespace() {
                    if !last_ws {
                        text_out.push(' ');
                        last_ws = true;
                    }
                } else {
                    text_out.push(c);
                    last_ws = false;
                }
            }
            _ => {}
        }
    }
    (title, text_out.trim().to_string())
}

fn cdp_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("browserhost tokio runtime")
    })
}

fn decode_cdp_png_to_pixels(b64: &str) -> Option<rune::Pixels> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    let img = image::load_from_memory_with_format(&bytes, image::ImageFormat::Png).ok()?.to_rgba8();
    let (w, h) = img.dimensions();
    Some(rune::Pixels::from_rgba(w, h, img.into_raw()))
}

fn browser_navigate(handle: &AppHandle<ShellState>, url: String) {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return;
    }
    let (tx_eng, rx_eng) = channel();
    handle.update(move |s, _tx| {
        let _ = tx_eng.send((
            s.browser_engine.clone(),
            s.selected_thread.clone().unwrap_or_else(|| "default".into()),
        ));
    });
    let (engine, thread_id) = rx_eng
        .recv()
        .unwrap_or_else(|_| ("obscura".into(), "default".into()));

    if (engine == "obscura" || engine == "ego-lite") && browserhost_rs::cdp::cdp_available() {
        let rt = cdp_runtime();
        let backend = engine.clone();
        let u = url.clone();
        let tid = thread_id.clone();
        let cdp_res = rt.block_on(async move {
            let opened = browserhost_rs::cdp::call_cdp_tool(
                "browser_open",
                &json!({ "url": u, "backend": backend }),
                Some(&tid),
            )
            .await?;
            let title = opened
                .get("title")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let shot = browserhost_rs::cdp::call_cdp_tool(
                "browser_screenshot",
                &json!({ "backend": backend }),
                Some(&tid),
            )
            .await
            .ok();
            let pixels = shot
                .as_ref()
                .and_then(|v| v.get("data").or_else(|| v.get("base64")).and_then(|s| s.as_str()))
                .and_then(decode_cdp_png_to_pixels);
            Ok::<(String, Option<rune::Pixels>), String>((title, pixels))
        });
        match cdp_res {
            Ok((title, pixels)) => {
                let label = if engine == "ego-lite" { "Ego Lite (visible CDP)" } else { "Obscura (headless CDP)" };
                let preview = if engine == "ego-lite" {
                    format!("Live Chrome window open via Ego Lite CDP at {url}")
                } else {
                    format!("Rendered live via Obscura headless Chrome CDP at {url}")
                };
                handle.update(move |s, _tx| {
                    s.browser_title = if title.is_empty() { url.clone() } else { title };
                    s.browser_status = format!("{label} · connected");
                    s.browser_preview_text = preview;
                    s.browser_frame = pixels;
                });
                return;
            }
            Err(err) => {
                let fallback_note = format!("CDP ({engine}) unavailable ({err}); falling back to HTTP preview.");
                handle.update(move |s, _tx| {
                    s.browser_status = fallback_note;
                    s.browser_frame = None;
                });
            }
        }
    }

    let agent = ureq::AgentBuilder::new()
        .timeout(std::time::Duration::from_secs(5))
        .build();
    match agent.get(&url).call() {
        Ok(resp) => {
            let status = resp.status();
            let body = resp.into_string().unwrap_or_default();
            let kb = (body.len() as f64 / 1024.0).max(0.1);
            let (title, preview) = extract_html_title_and_text(&body);
            handle.update(move |s, _tx| {
                s.browser_title = title;
                s.browser_status = format!("{status} OK · {kb:.1} KB");
                s.browser_preview_text = preview;
                s.browser_frame = None;
            });
        }
        Err(err) => {
            let msg = format!("Connection error: {err}");
            handle.update(move |s, _tx| {
                s.browser_title = String::new();
                s.browser_status = "Error".into();
                s.browser_preview_text = msg;
                s.browser_frame = None;
            });
        }
    }
}

/// Parse `server.listProviderUsage` into `(title, value_pct, reset_detail)` for the Inbox quota card.
pub fn parse_provider_quota_tile(v: &Value) -> Option<(String, String, String)> {
    let arr = v.as_array()?;
    let pick = arr
        .iter()
        .find(|e| e.get("provider").and_then(|x| x.as_str()) == Some("devin"))
        .or_else(|| {
            arr.iter().find(|e| {
                e.get("limits")
                    .and_then(|l| l.as_array())
                    .map(|a| !a.is_empty())
                    .unwrap_or(false)
            })
        })?;
    let provider = pick.get("provider").and_then(|x| x.as_str()).unwrap_or("Devin");
    let display_prov = match provider {
        "devin" => "Devin",
        "claudeAgent" | "claude" => "Claude",
        "codex" => "Codex",
        "cursor" => "Cursor",
        "antigravity" => "Antigravity",
        other => other,
    };
    let limit = pick.get("limits")?.as_array()?.first()?;
    let window = limit.get("label").and_then(|x| x.as_str()).unwrap_or("weekly");
    let rem = limit
        .get("remainingPercent")
        .and_then(|x| x.as_f64())
        .or_else(|| {
            limit
                .get("usedPercent")
                .and_then(|x| x.as_f64())
                .map(|u| (100.0 - u).clamp(0.0, 100.0))
        })?;
    let pct = format!("{}%", rem.round().clamp(0.0, 100.0) as i64);
    let reset = limit
        .get("resetsAt")
        .and_then(|x| x.as_str())
        .and_then(|iso| next_run_label(Some(iso)).map(|d| format!("Resets {d}")))
        .unwrap_or_else(|| "Live quota".into());
    Some((format!("Left on {display_prov}, {window}"), pct, reset))
}

fn fetch_provider_usage(client: &Arc<Client>, handle: &AppHandle<ShellState>) {
    if let Ok(Some(v)) = client.call_result("server.listProviderUsage", json!({})) {
        if let Some((title, value, detail)) = parse_provider_quota_tile(&v) {
            handle.update(move |s, _tx| {
                s.quota_title = title;
                s.quota_value = value;
                s.quota_detail = detail;
            });
        }
    }
}

// upstream sort-aware rendering hooks: expose the ISO helpers to the view layer.
pub(crate) fn parse_iso_seconds_pub(iso: &str) -> Option<i64> {
    parse_iso_seconds(iso)
}

pub(crate) fn relative_time_pub(iso: &str) -> String {
    relative_time(iso)
}


#[cfg(test)]
mod tests {
    use super::{
        GoalSlashAction, attachment_upload_type, composer_attachment_source_in,
        parse_goal_slash_command, paste_cache_attachment_path_in, restored_failed_draft,
        validate_attachment_size,
    };

    #[test]
    fn goal_slash_parser_matches_upstream_controls() {
        assert_eq!(parse_goal_slash_command("/goal"), Some(GoalSlashAction::Show));
        assert_eq!(parse_goal_slash_command("/goal clear"), Some(GoalSlashAction::Clear));
        assert_eq!(parse_goal_slash_command("/goal pause"), Some(GoalSlashAction::Pause));
        assert_eq!(parse_goal_slash_command("/goal resume"), Some(GoalSlashAction::Resume));
        assert_eq!(parse_goal_slash_command("/goal edit"), Some(GoalSlashAction::Edit));
        assert_eq!(
            parse_goal_slash_command("/goal ship the release"),
            Some(GoalSlashAction::Set("ship the release".into()))
        );
        assert_eq!(
            parse_goal_slash_command("/goal -- clear"),
            Some(GoalSlashAction::Set("clear".into()))
        );
        assert_eq!(parse_goal_slash_command("/goalkeeper"), None);
        assert_eq!(
            parse_goal_slash_command(&format!("/goal {}", "x".repeat(4001))),
            Some(GoalSlashAction::TooLong)
        );
    }

    #[test]
    fn failed_upload_restores_draft_without_clobbering_newer_text() {
        assert_eq!(restored_failed_draft("", "hello"), "hello");
        assert_eq!(restored_failed_draft("hello", "hello"), "hello");
        assert_eq!(restored_failed_draft("new draft", "hello"), "hello\nnew draft");
        assert_eq!(restored_failed_draft("keep", ""), "keep");
    }

    #[test]
    fn paste_cache_attachment_lookup_stays_inside_cache() {
        let root = std::env::temp_dir().join(format!(
            "synara-attachment-path-test-{}",
            std::process::id()
        ));
        let cache = root.join("paste-cache");
        std::fs::create_dir_all(&cache).expect("cache dir");
        let file = cache.join("paste-test.png");
        std::fs::write(&file, b"png").expect("paste fixture");

        assert_eq!(
            paste_cache_attachment_path_in(&root, "paste-test.png"),
            Some(file)
        );
        assert_eq!(paste_cache_attachment_path_in(&root, "../paste-test.png"), None);
        assert_eq!(paste_cache_attachment_path_in(&root, "missing.png"), None);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn composer_attachment_sources_include_real_files_and_reject_missing_ones() {
        let root = std::env::temp_dir().join(format!(
            "synara-attachment-source-test-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("root");
        let file = root.join("notes.md");
        std::fs::write(&file, b"notes").expect("file fixture");
        let value = file.display().to_string();

        assert_eq!(
            composer_attachment_source_in(&root, &value).expect("file resolves"),
            Some((file.clone(), "notes.md".to_string()))
        );
        assert_eq!(composer_attachment_source_in(&root, "@thread").expect("mention"), None);
        assert!(composer_attachment_source_in(&root, "missing.png").is_err());
        assert!(composer_attachment_source_in(&root, &root.display().to_string()).is_err());
        assert_eq!(attachment_upload_type(&file), ("file", "text/markdown"));
        assert_eq!(
            attachment_upload_type(std::path::Path::new("shot.png")),
            ("image", "image/png")
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn attachment_size_validation_rejects_over_limit_before_reading() {
        let root = std::env::temp_dir().join(format!(
            "synara-attachment-size-test-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("root");
        let file = root.join("large.pdf");
        std::fs::write(&file, b"x").expect("file");
        let handle = std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .expect("open");
        handle.set_len(25 * 1024 * 1024 + 1).expect("len");

        let error = validate_attachment_size(&file, "large.pdf", "file")
            .expect_err("oversized file must fail before upload");
        assert!(error.contains("25 MiB"));
        assert!(validate_attachment_size(std::path::Path::new("missing.pdf"), "missing.pdf", "file").is_err());

        let _ = std::fs::remove_dir_all(&root);
    }
}
