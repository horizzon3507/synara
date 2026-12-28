//! Codex provider runtime: drives the official `codex app-server` over
//! newline-delimited JSON-RPC on stdio. Authentication never passes through
//! Synara: the official binary reads its own credentials, so OAuth tokens
//! are never extracted or replayed outside it (Anthropic/OpenAI-style
//! account bans hit ADEs that piggyback on CLI credentials).
//!
//! v1 vertical slice: initialize handshake, thread start/resume, turn start,
//! streaming agentMessage deltas into the projection, terminal
//! turn/completed|aborted|error handling. Server->client approval requests
//! are routed through pending approval interactions outside full-access,
//! while long-lived process parking and collaboration modes remain later slices.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use rusqlite::params;
use serde_json::{Value, json};

use crate::acp_runner::{
    append_activity, append_assistant_text, err, session_set_event, set_session, set_turn_state,
};
use crate::orchestration_engine::{open_state_rw, uuid_v4};
use crate::todo::{WsErr, iso_now_ms};

struct RunningTurn {
    stdin: Arc<Mutex<std::process::ChildStdin>>,
    thread_ref: String,
    turn_ref: String,
    cancelled: Arc<AtomicBool>,
}

static RUNNING: LazyLock<Mutex<HashMap<String, RunningTurn>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// A live Codex app-server parked after a clean turn. Keeping the process
/// preserves authentication, thread state and MCP server startup cost; it is
/// reused only for the same provider thread and launch-fixed settings.
struct ParkedCodex {
    child: Child,
    rpc: Rpc,
    provider_thread_id: String,
    launch_key: String,
}

static PARKED: LazyLock<Mutex<HashMap<String, ParkedCodex>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn drop_parked(mut parked: ParkedCodex) {
    let _ = parked.child.kill();
    let _ = parked.child.wait();
}

fn take_parked(thread_id: &str, launch_key: &str) -> Option<ParkedCodex> {
    let parked = PARKED.lock().ok()?.remove(thread_id)?;
    crate::parked_lru::unregister(thread_id);
    if parked.launch_key != launch_key {
        drop_parked(parked);
        return None;
    }
    let mut parked = parked;
    match parked.child.try_wait() {
        Ok(None) => Some(parked),
        _ => {
            drop_parked(parked);
            None
        }
    }
}

pub fn has_running_turn(thread_id: &str) -> bool {
    RUNNING
        .lock()
        .ok()
        .map(|m| m.contains_key(thread_id))
        .unwrap_or(false)
}

/// Inject user text into the live Codex turn. The app-server consumes the
/// input at the model's next turn boundary; its response frame is read and
/// ignored by the runner's notification loop, so this is intentionally a
/// fire-and-forget write like upstream's steer delivery surface.
pub fn drop_thread_resources(thread_id: &str) {
    if let Ok(mut parked_map) = PARKED.lock() {
        if let Some(parked) = parked_map.remove(thread_id) {
            drop_parked(parked);
        }
    }
}

/// Stop every parked provider process when the host shuts down. Parked
/// processes are in-memory only; leaving them behind would keep provider
/// sessions and local servers alive after Synara can no longer control them.
pub fn drop_all_resources() {
    let parked = if let Ok(mut parked_map) = PARKED.lock() {
        parked_map
            .drain()
            .map(|(_, parked)| parked)
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    for parked in parked {
        drop_parked(parked);
    }
}

pub fn steer_turn(thread_id: &str, text: &str) -> bool {
    let (stdin, thread_ref, turn_ref) = match RUNNING.lock() {
        Ok(m) => match m.get(thread_id) {
            Some(rt) if !rt.turn_ref.is_empty() => {
                (rt.stdin.clone(), rt.thread_ref.clone(), rt.turn_ref.clone())
            }
            _ => return false,
        },
        Err(_) => return false,
    };
    let steer = json!({
        "jsonrpc": "2.0",
        "id": -2,
        "method": "turn/steer",
        "params": {
            "threadId": thread_ref,
            "input": [{"type": "text", "text": text, "text_elements": []}],
            "expectedTurnId": turn_ref,
        },
    });
    if let Ok(mut s) = stdin.lock() {
        return s
            .write_all(steer.to_string().as_bytes())
            .and_then(|_| s.write_all(b"\n"))
            .and_then(|_| s.flush())
            .is_ok();
    }
    false
}

/// Interrupt the live turn through the app-server's own `turn/interrupt`
/// request; the process itself stays owned by the runner thread.
pub fn cancel_turn(thread_id: &str) {
    let (stdin, thread_ref, turn_ref, flag) = match RUNNING.lock() {
        Ok(m) => match m.get(thread_id) {
            Some(rt) => (
                rt.stdin.clone(),
                rt.thread_ref.clone(),
                rt.turn_ref.clone(),
                rt.cancelled.clone(),
            ),
            None => return,
        },
        Err(_) => return,
    };
    flag.store(true, Ordering::SeqCst);
    if turn_ref.is_empty() {
        return;
    }
    let cancel = json!({
        "jsonrpc": "2.0",
        "id": -1,
        "method": "turn/interrupt",
        "params": {"threadId": thread_ref, "turnId": turn_ref},
    });
    if let Ok(mut s) = stdin.lock() {
        let _ = s.write_all(cancel.to_string().as_bytes());
        let _ = s.write_all(b"\n");
        let _ = s.flush();
    }
}

pub(crate) fn codex_binary() -> String {
    for key in ["SYNARA_CODEX_CLI", "CODEX_BINARY_PATH"] {
        if let Ok(p) = std::env::var(key) {
            if !p.trim().is_empty() {
                return p;
            }
        }
    }
    "codex".to_string()
}

/// Runtime mode -> turn/thread overrides, mirroring upstream's mapping for
/// the modes this slice supports.
fn runtime_overrides(runtime_mode: &str) -> Value {
    match runtime_mode {
        "approval-required" | "plan" | "auto" => json!({
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandbox": "workspace-write",
        }),
        _ => json!({
            "approvalPolicy": "never",
            "approvalsReviewer": "user",
            "sandbox": "danger-full-access",
        }),
    }
}

fn parse_codex_user_input_questions(params: &Value) -> Vec<Value> {
    params
        .get("questions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|question| {
            let id = question.get("id").and_then(Value::as_str)?.trim().to_string();
            let header = question.get("header").and_then(Value::as_str)?.trim().to_string();
            let prompt = question.get("question").and_then(Value::as_str)?.trim().to_string();
            if id.is_empty() || header.is_empty() || prompt.is_empty() {
                return None;
            }
            let options = question
                .get("options")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
                .iter()
                .filter_map(|option| {
                    let label = option.get("label").and_then(Value::as_str)?.trim().to_string();
                    if label.is_empty() {
                        return None;
                    }
                    let description = option
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .unwrap_or(&label)
                        .to_string();
                    Some(json!({"label": label, "description": description}))
                })
                .collect::<Vec<_>>();
            Some(json!({
                "id": id,
                "header": header,
                "question": prompt,
                "options": options,
                "multiSelect": question.get("multiSelect").and_then(Value::as_bool).unwrap_or(false),
            }))
        })
        .collect()
}

fn codex_user_input_answer(value: &Value) -> Value {
    if let Some(text) = value.as_str() {
        return json!({"answers": [text]});
    }
    if let Some(items) = value.as_array() {
        return json!({"answers": items.iter().filter_map(Value::as_str).collect::<Vec<_>>()});
    }
    if let Some(items) = value.get("answers").and_then(Value::as_array) {
        return json!({"answers": items.iter().filter_map(Value::as_str).collect::<Vec<_>>()});
    }
    json!({"answers": []})
}

fn codex_user_input_answers(answers: &Value) -> Value {
    let mut out = serde_json::Map::new();
    if let Some(object) = answers.as_object() {
        for (question_id, value) in object {
            out.insert(question_id.clone(), codex_user_input_answer(value));
        }
    }
    Value::Object(out)
}

struct Rpc {
    stdin: Arc<Mutex<std::process::ChildStdin>>,
    reader: BufReader<std::process::ChildStdout>,
    next_id: i64,
    approval_ctx: Option<CodexApprovalCtx>,
}

#[derive(Clone)]
struct CodexApprovalCtx {
    thread_id: String,
    turn_id: String,
    runtime_mode: String,
    cancelled: Arc<AtomicBool>,
}

fn codex_request_kind(method: &str) -> Option<&'static str> {
    match method {
        "item/commandExecution/requestApproval" => Some("command"),
        "item/fileRead/requestApproval" => Some("file-read"),
        "item/fileChange/requestApproval" => Some("file-change"),
        "item/permissions/requestApproval" => Some("permissions"),
        _ => None,
    }
}

fn is_mcp_tool_approval(method: &str, params: &Value) -> bool {
    method == "mcpServer/elicitation/request"
        && params
            .pointer("/_meta/codex_approval_kind")
            .and_then(Value::as_str)
            == Some("mcp_tool_call")
}

fn without_null_values(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k.clone(), without_null_values(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_null_values).collect()),
        _ => value.clone(),
    }
}

impl Rpc {
    fn write_raw(&self, msg: &Value) -> Result<(), WsErr> {
        let mut s = self.stdin.lock().map_err(|_| err("codex stdin lock"))?;
        s.write_all(msg.to_string().as_bytes())
            .and_then(|_| s.write_all(b"\n"))
            .and_then(|_| s.flush())
            .map_err(|e| err(format!("codex write: {e}")))
    }

    fn read_msg(&mut self) -> Result<Value, WsErr> {
        loop {
            let mut line = String::new();
            let n = self
                .reader
                .read_line(&mut line)
                .map_err(|e| err(format!("codex read: {e}")))?;
            if n == 0 {
                return Err(err("codex app-server closed stdout"));
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<Value>(trimmed) {
                Ok(v) => return Ok(v),
                Err(_) => continue,
            }
        }
    }

    fn call(&mut self, method: &str, params: Value) -> Result<Value, WsErr> {
        let id = self.next_id;
        self.next_id += 1;
        self.write_raw(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))?;
        loop {
            let v = self.read_msg()?;
            if v.get("id").and_then(Value::as_i64) == Some(id)
                && (v.get("result").is_some() || v.get("error").is_some())
            {
                if let Some(e) = v.get("error") {
                    return Err(err(format!(
                        "codex {method} error: {}",
                        e.get("message").and_then(Value::as_str).unwrap_or("?")
                    )));
                }
                return Ok(v.get("result").cloned().unwrap_or(Value::Null));
            }
            self.answer_server_request(&v);
        }
    }

    /// Server→client requests. Native approval methods become pending
    /// interactions and block until `thread.approval.respond` writes the
    /// user's decision, matching the upstream approval-card contract. In
    /// full-access mode they are auto-accepted because the runtime override
    /// already expresses the user's blanket grant. Unknown requests receive
    /// a protocol error instead of a silent approval.
    fn answer_server_request(&mut self, v: &Value) {
        let Some(method) = v.get("method").and_then(Value::as_str) else {
            return;
        };
        if v.get("id").is_none() || v.get("id").and_then(Value::as_i64) == Some(-1) {
            return;
        }
        let params = v.get("params").cloned().unwrap_or(Value::Null);
        if method == "item/tool/requestUserInput" {
            if let Some(ctx) = self.approval_ctx.clone() {
                self.handle_user_input_request(v, &params, &ctx);
            } else if let Some(rid) = v.get("id").cloned() {
                let _ = self.write_raw(&json!({"jsonrpc":"2.0","id":rid,"error":{"code":-32603,"message":"user input is unavailable before turn start"}}));
            }
            return;
        }
        let mcp_approval = is_mcp_tool_approval(method, &params);
        let request_kind = if mcp_approval {
            Some("tool")
        } else {
            codex_request_kind(method)
        };
        let Some(request_kind) = request_kind else {
            if let Some(rid) = v.get("id").cloned() {
                let (result, error) = if method == "mcpServer/elicitation/request" {
                    (
                        Some(json!({"action":"cancel","content":null,"_meta":null})),
                        None,
                    )
                } else {
                    (
                        None,
                        Some(
                            json!({"code":-32601,"message":format!("unsupported server request: {method}")}),
                        ),
                    )
                };
                let mut response = json!({"jsonrpc":"2.0","id":rid});
                if let Some(result) = result {
                    response["result"] = result;
                }
                if let Some(error) = error {
                    response["error"] = error;
                }
                let _ = self.write_raw(&response);
            }
            return;
        };
        let Some(ctx) = self.approval_ctx.clone() else {
            self.auto_accept(v, method, request_kind);
            return;
        };
        if ctx.runtime_mode == "full-access" {
            self.auto_accept(v, method, request_kind);
        } else {
            self.handle_interactive_approval(v, method, request_kind, &ctx);
        }
    }

    fn auto_accept(&mut self, v: &Value, method: &str, _request_kind: &str) {
        if let Some(rid) = v.get("id").cloned() {
            let params = v.get("params").cloned().unwrap_or(Value::Null);
            let result = if is_mcp_tool_approval(method, &params) {
                json!({"action":"accept","content":null,"_meta":null})
            } else if method == "item/permissions/requestApproval" {
                json!({"permissions": without_null_values(params.get("permissions").unwrap_or(&Value::Null)), "scope":"turn"})
            } else {
                json!({"decision":"accept"})
            };
            let _ = self.write_raw(&json!({"jsonrpc":"2.0","id":rid,"result":result}));
        }
    }

    fn handle_user_input_request(&mut self, v: &Value, params: &Value, ctx: &CodexApprovalCtx) {
        let questions = parse_codex_user_input_questions(params);
        let Some(rid) = v.get("id").cloned() else {
            return;
        };
        if questions.is_empty() {
            let _ = self.write_raw(&json!({
                "jsonrpc":"2.0",
                "id":rid,
                "error":{"code":-32602,"message":"item/tool/requestUserInput did not include a renderable question."},
            }));
            return;
        }
        let request_id = uuid_v4();
        let now = iso_now_ms();
        if let Ok(c) = open_state_rw() {
            let _ = c.execute_batch("PRAGMA busy_timeout = 5000;");
            let _ = c.execute(
                "INSERT OR REPLACE INTO projection_pending_interactions \
                 (interaction_kind, request_id, thread_id, turn_id, lifecycle_generation, status, decision, response_command_id, response_requested_at, created_at, resolved_at) \
                 VALUES ('userInput', ?1, ?2, ?3, NULL, 'pending', NULL, NULL, NULL, ?4, NULL)",
                params![request_id, ctx.thread_id, ctx.turn_id, now],
            );
            let _ = append_activity(
                &c,
                &ctx.thread_id,
                &ctx.turn_id,
                "info",
                "user-input.requested",
                "User input requested",
                &json!({
                    "requestId": request_id,
                    "questions": questions,
                    "providerMethod": "item/tool/requestUserInput",
                    "providerPayload": params,
                }),
            );
        }

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
        let mut answers_json: Option<String> = None;
        while answers_json.is_none() {
            if ctx.cancelled.load(Ordering::SeqCst) || std::time::Instant::now() >= deadline {
                answers_json = Some("{}".to_string());
                break;
            }
            if let Ok(c) = open_state_rw() {
                match c.query_row(
                    "SELECT decision FROM projection_pending_interactions \
                     WHERE thread_id=?1 AND request_id=?2 AND interaction_kind='userInput'",
                    params![ctx.thread_id, request_id],
                    |r| r.get::<_, Option<String>>(0),
                ) {
                    Ok(Some(value)) => answers_json = Some(value),
                    Ok(None) => {}
                    Err(_) => answers_json = Some("{}".to_string()),
                }
            }
            if answers_json.is_none() {
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
        }
        let answers = answers_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(json!({}));
        let codex_answers = codex_user_input_answers(&answers);
        if let Ok(c) = open_state_rw() {
            let _ = c.execute(
                "DELETE FROM projection_pending_interactions WHERE thread_id=?1 AND request_id=?2 AND interaction_kind='userInput'",
                params![ctx.thread_id, request_id],
            );
            let _ = append_activity(
                &c,
                &ctx.thread_id,
                &ctx.turn_id,
                "info",
                "user-input.resolved",
                "User input resolved",
                &json!({"requestId": request_id, "answers": codex_answers}),
            );
        }
        let _ = self.write_raw(&json!({
            "jsonrpc":"2.0",
            "id":rid,
            "result":{"answers": codex_answers},
        }));
    }

    fn handle_interactive_approval(
        &mut self,
        v: &Value,
        method: &str,
        request_kind: &str,
        ctx: &CodexApprovalCtx,
    ) {
        let params = v.get("params").cloned().unwrap_or(Value::Null);
        let request_id = uuid_v4();
        let title = if is_mcp_tool_approval(method, &params) {
            params
                .pointer("/_meta/tool_name")
                .and_then(Value::as_str)
                .or_else(|| {
                    params
                        .get("message")
                        .and_then(Value::as_str)
                        .and_then(|message| {
                            message
                                .strip_prefix("Allow the synara MCP server to run tool \"")?
                                .strip_suffix("\"?")
                        })
                })
                .map(|name| format!("mcp__synara__{name}"))
                .unwrap_or_else(|| "MCP tool call".to_string())
        } else {
            params
                .get("command")
                .or_else(|| params.get("path"))
                .or_else(|| params.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("Codex approval")
                .to_string()
        };
        let now = iso_now_ms();
        if let Ok(c) = open_state_rw() {
            let _ = c.execute_batch("PRAGMA busy_timeout = 5000;");
            if let Err(e) = c.execute(
                "INSERT OR REPLACE INTO projection_pending_interactions                  (interaction_kind, request_id, thread_id, turn_id,                   lifecycle_generation, status, decision,                   response_command_id, response_requested_at,                   created_at, resolved_at)                  VALUES ('approval', ?1, ?2, ?3, NULL, 'pending', NULL,                   NULL, NULL, ?4, NULL)",
                params![request_id, ctx.thread_id, ctx.turn_id, now],
            ) {
                eprintln!("codex_runner: pending approval insert: {e}");
            }
            let payload = json!({
                "requestId": request_id,
                "requestKind": request_kind,
                "toolName": title,
                "detail": title,
                "providerMethod": method,
                "providerPayload": params,
                "sessionApprovalAvailable": true,
            });
            let _ = append_activity(
                &c,
                &ctx.thread_id,
                &ctx.turn_id,
                "warn",
                "approval.requested",
                "Approval requested",
                &payload,
            );
        }

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
        let mut decision: Option<String> = None;
        while decision.is_none() {
            if ctx.cancelled.load(Ordering::SeqCst) || std::time::Instant::now() >= deadline {
                decision = Some("cancel".to_string());
                break;
            }
            if let Ok(c) = open_state_rw() {
                match c.query_row(
                    "SELECT decision FROM projection_pending_interactions                      WHERE thread_id=?1 AND request_id=?2                      AND interaction_kind='approval'",
                    params![ctx.thread_id, request_id],
                    |r| r.get::<_, Option<String>>(0),
                ) {
                    Ok(d) => {
                        if let Some(d) = d {
                            decision = Some(d);
                        }
                    }
                    Err(_) => decision = Some("cancel".to_string()),
                }
            }
            if decision.is_none() {
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
        }
        let decision = decision.unwrap_or_else(|| "cancel".to_string());

        if let Ok(c) = open_state_rw() {
            let _ = c.execute(
                "DELETE FROM projection_pending_interactions                  WHERE thread_id=?1 AND request_id=?2 AND interaction_kind='approval'",
                params![ctx.thread_id, request_id],
            );
            let _ = append_activity(
                &c,
                &ctx.thread_id,
                &ctx.turn_id,
                "info",
                "approval.resolved",
                "Approval resolved",
                &json!({"requestId": request_id, "decision": decision}),
            );
        }

        if let Some(rid) = v.get("id").cloned() {
            let result = if is_mcp_tool_approval(method, &params) {
                let action = match decision.as_str() {
                    "accept" | "acceptForSession" => "accept",
                    "decline" => "decline",
                    _ => "cancel",
                };
                let persist_session = decision == "acceptForSession"
                    && match params.pointer("/_meta/persist") {
                        Some(Value::Array(items)) => {
                            items.iter().any(|x| x.as_str() == Some("session"))
                        }
                        Some(Value::String(s)) => s == "session",
                        _ => false,
                    };
                json!({
                    "action": action,
                    "content": null,
                    "_meta": if persist_session { json!({"persist":"session"}) } else { Value::Null },
                })
            } else if method == "item/permissions/requestApproval" {
                let granted = if matches!(decision.as_str(), "accept" | "acceptForSession") {
                    without_null_values(params.get("permissions").unwrap_or(&Value::Null))
                } else {
                    json!({})
                };
                json!({
                    "permissions": granted,
                    "scope": if decision == "acceptForSession" { "session" } else { "turn" },
                })
            } else {
                json!({"decision": decision})
            };
            let _ = self.write_raw(&json!({"jsonrpc":"2.0","id":rid,"result":result}));
        }
        if decision == "cancel" && matches!(request_kind, "permissions" | "tool") {
            cancel_turn(&ctx.thread_id);
        }
    }
}

fn write_json_line(stdin: &mut ChildStdin, value: &Value) -> Result<(), WsErr> {
    stdin
        .write_all(value.to_string().as_bytes())
        .and_then(|_| stdin.write_all(b"\n"))
        .and_then(|_| stdin.flush())
        .map_err(|e| err(format!("codex discovery write: {e}")))
}

fn reasoning_efforts(value: Option<&Value>) -> Vec<Value> {
    value
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|entry| {
            if let Some(value) = entry.as_str() {
                let value = value.trim();
                return (!value.is_empty()).then(|| json!({"value": value}));
            }
            let effort = entry
                .get("reasoningEffort")
                .or_else(|| entry.get("reasoning_effort"))
                .or_else(|| entry.get("value"))
                .and_then(Value::as_str)?
                .trim()
                .to_string();
            if effort.is_empty() {
                return None;
            }
            let mut object = json!({"value": effort});
            if let Some(description) = entry
                .get("description")
                .or_else(|| entry.get("label"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                object["description"] = json!(description);
            }
            Some(object)
        })
        .collect()
}

pub fn parse_codex_models_response(response: &Value) -> Vec<Value> {
    let raw_models = response
        .get("items")
        .or_else(|| response.get("data"))
        .or_else(|| response.get("models"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut seen = std::collections::HashSet::new();
    let mut models = Vec::new();
    for model in raw_models {
        let slug = model
            .get("id")
            .or_else(|| model.get("slug"))
            .or_else(|| model.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("")
            .to_string();
        if slug.is_empty() || !seen.insert(slug.clone()) {
            continue;
        }
        let name = model
            .get("name")
            .or_else(|| model.get("displayName"))
            .or_else(|| model.get("display_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(&slug)
            .to_string();
        let efforts = reasoning_efforts(
            model
                .get("supportedReasoningEfforts")
                .or_else(|| model.get("supported_reasoning_efforts")),
        );
        let mut out = json!({
            "slug": slug,
            "name": name,
            "supportedReasoningEfforts": efforts,
        });
        if let Some(default_effort) = model
            .get("defaultReasoningEffort")
            .or_else(|| model.get("default_reasoning_effort"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            out["defaultReasoningEffort"] = json!(default_effort);
        }
        if let Some(description) = model
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            out["description"] = json!(description);
        }
        models.push(out);
    }
    models
}

/// Discover the account-aware Codex catalog through the official app-server.
/// The process is temporary and is killed after `model/list`; no credential
/// file is opened or copied by Synara.
pub fn discover_models(cwd: &str) -> Result<Vec<Value>, WsErr> {
    let mut __cmd = Command::new(codex_binary());
    crate::provider_env::sanitize_provider_child(&mut __cmd);
    crate::turn_idle_watchdog::configure_killable(&mut __cmd);
    crate::provider_instances::apply_instance_environment(&mut __cmd, "codex");
    let mut child = __cmd
        .arg("app-server")
        .current_dir(if cwd.is_empty() { "/" } else { cwd })
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| err(format!("could not launch `codex app-server`: {e}")))?;
    let mut stdin = child.stdin.take().ok_or_else(|| err("codex stdin"))?;
    let stdout = child.stdout.take().ok_or_else(|| err("codex stdout"))?;
    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc":"2.0",
            "id":1,
            "method":"initialize",
            "params":{
                "clientInfo":{"name":"synara_desktop","title":"Synara Desktop","version":"0.1.0"},
                "capabilities":{"experimentalApi":true},
            },
        }),
    )?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        loop {
            let mut line = String::new();
            let Ok(n) = reader.read_line(&mut line) else {
                break;
            };
            if n == 0 {
                break;
            }
            if let Ok(value) = serde_json::from_str::<Value>(line.trim_end_matches(['\n', '\r'])) {
                let _ = tx.send(value);
            }
        }
    });
    let deadline = std::time::Duration::from_secs(20);
    let started = std::time::Instant::now();
    let mut initialized = false;
    let mut models_response = None;
    let mut sent_model_list = false;
    while started.elapsed() < deadline && models_response.is_none() {
        match rx.recv_timeout(std::time::Duration::from_millis(200)) {
            Ok(value) => {
                if value.get("id").and_then(Value::as_i64) == Some(1) {
                    if value.get("error").is_some() {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(err(format!("codex initialize failed: {value}")));
                    }
                    initialized = true;
                    write_json_line(&mut stdin, &json!({"jsonrpc":"2.0","method":"initialized"}))?;
                    write_json_line(
                        &mut stdin,
                        &json!({"jsonrpc":"2.0","id":2,"method":"model/list","params":{}}),
                    )?;
                    sent_model_list = true;
                } else if initialized
                    && sent_model_list
                    && value.get("id").and_then(Value::as_i64) == Some(2)
                {
                    models_response = Some(value);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    let response = models_response.ok_or_else(|| err("codex model/list timed out"))?;
    if let Some(error) = response.get("error") {
        return Err(err(format!("codex model/list failed: {error}")));
    }
    Ok(parse_codex_models_response(
        response.get("result").unwrap_or(&Value::Null),
    ))
}

/// Start Codex ahead of the first user prompt. The parked app-server already
/// owns a provider thread, so the first real turn only sends `turn/start`.
pub fn prewarm_thread(thread_id: &str) -> Result<bool, WsErr> {
    if has_running_turn(thread_id) {
        return Ok(false);
    }
    if let Ok(parked_map) = PARKED.lock() {
        if parked_map.contains_key(thread_id) {
            return Ok(false);
        }
    }
    let conn = open_state_rw()?;
    let (turn_runtime_mode, model_selection_json): (String, Option<String>) = conn
        .query_row(
            "SELECT COALESCE((SELECT runtime_mode FROM projection_thread_sessions WHERE thread_id=?1), 'full-access'), \
                    model_selection_json \
             FROM projection_threads WHERE thread_id=?1",
            params![thread_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|e| err(format!("codex prewarm thread lookup: {e}")))?;
    let stored_thread: Option<String> = conn
        .query_row(
            "SELECT provider_thread_id FROM projection_thread_sessions WHERE thread_id = ?1",
            params![thread_id],
            |r| r.get(0),
        )
        .ok()
        .flatten()
        .or_else(|| crate::provider_resume::imported_session_id(&conn, thread_id, "codex"));
    let cwd = crate::orchestration_engine::resolve_thread_provider_cwd(&conn, thread_id)
        .ok_or_else(|| err("thread has no usable provider workspace"))?;
    let model_selection_parsed =
        model_selection_json.and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    let selected_model = model_selection_parsed.as_ref().and_then(|value| {
        value
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_string)
    });
    let launch_key = format!(
        "{}|{}|{}|{}",
        turn_runtime_mode,
        selected_model.as_deref().unwrap_or(""),
        cwd,
        model_selection_parsed
            .as_ref()
            .and_then(|v| v.get("instanceId"))
            .and_then(Value::as_str)
            .unwrap_or("")
    );

    let mut command = Command::new(codex_binary());
    crate::provider_env::sanitize_provider_child(&mut command);
    crate::turn_idle_watchdog::configure_killable(&mut command);
    // Cold resumes/rollbacks must use the same provider instance (and Codex
    // home) as live turns, otherwise they read a different rollout store.
    crate::provider_instances::apply_instance_environment_for(
        &mut command,
        "codex",
        model_selection_parsed
            .as_ref()
            .and_then(|v| v.get("instanceId"))
            .and_then(Value::as_str),
    );
    command
        .arg("app-server")
        .current_dir(&cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command
        .spawn()
        .map_err(|e| err(format!("could not launch `codex app-server`: {e}")))?;
    let child_stdin = child.stdin.take().ok_or_else(|| err("codex stdin"))?;
    let stdout = child.stdout.take().ok_or_else(|| err("codex stdout"))?;
    let stdin = Arc::new(Mutex::new(child_stdin));
    let mut rpc = Rpc {
        stdin,
        reader: BufReader::new(stdout),
        next_id: 1,
        approval_ctx: None,
    };
    let prepared = (|| -> Result<String, WsErr> {
        rpc.call(
            "initialize",
            json!({
                "clientInfo": {"name": "synara_desktop", "title": "Synara Desktop", "version": "0.1.0"},
                "capabilities": {"experimentalApi": true},
            }),
        )?;
        rpc.write_raw(&json!({"jsonrpc": "2.0", "method": "initialized"}))?;
        let overrides = runtime_overrides(&turn_runtime_mode);
        let mcp_config = json!({
            "mcpServers": {
                "synara": {
                    "url": crate::agent_gateway_mcp::agent_gateway_url(),
                    "httpHeaders": {
                        "Authorization": format!(
                            "Bearer {}",
                            crate::agent_gateway_mcp::issue_thread_token(&thread_id)
                        ),
                    },
                },
            },
        });
        let mut open_params = json!({
            "cwd": cwd,
            "approvalPolicy": overrides["approvalPolicy"],
            "approvalsReviewer": overrides["approvalsReviewer"],
            "sandbox": overrides["sandbox"],
            "config": mcp_config,
        });
        if let Some(model) = selected_model.as_deref() {
            open_params["model"] = json!(model);
        }
        let (open_method, open_params) = if let Some(sid) = stored_thread.as_deref() {
            open_params["threadId"] = json!(sid);
            open_params["excludeTurns"] = json!(true);
            ("thread/resume", open_params)
        } else {
            open_params["experimentalRawEvents"] = json!(false);
            ("thread/start", open_params)
        };
        let open_res = match rpc.call(open_method, open_params.clone()) {
            Ok(res) => res,
            Err(e) if open_method == "thread/resume" && recoverable_thread_resume_error(&e) => {
                let mut fresh = open_params;
                if let Some(obj) = fresh.as_object_mut() {
                    obj.remove("threadId");
                    obj.remove("excludeTurns");
                }
                fresh["experimentalRawEvents"] = json!(false);
                rpc.call("thread/start", fresh)?
            }
            Err(e) => return Err(e),
        };
        open_res
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| {
                open_res
                    .get("threadId")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .ok_or_else(|| err(format!("{open_method} returned no thread id")))
    })();
    match prepared {
        Ok(provider_thread_id) => {
            let reparked = if let Ok(mut parked_map) = PARKED.lock() {
                parked_map.insert(
                    thread_id.to_string(),
                    ParkedCodex {
                        child,
                        rpc,
                        provider_thread_id,
                        launch_key,
                    },
                );
                true
            } else {
                false
            };
            if reparked {
                crate::parked_lru::register(thread_id, "codex");
            }
            Ok(true)
        }
        Err(e) => {
            let _ = child.kill();
            let _ = child.wait();
            Err(e)
        }
    }
}

/// Compact a warm Codex thread through the app-server's native control
/// request. Unlike Pi/OpenCode there is no process-local transcript copy here:
/// the official binary summarizes its own thread state and Synara only awaits
/// the acknowledgement.
pub fn compact_thread(thread_id: &str) -> Result<bool, WsErr> {
    if has_running_turn(thread_id) {
        return Err(err("cannot compact while a turn is running"));
    }
    let mut parked = {
        let mut parked_map = PARKED.lock().map_err(|_| err("parked map"))?;
        match parked_map.remove(thread_id) {
            Some(parked) => parked,
            None => return Ok(false),
        }
    };
    let provider_thread_id = parked.provider_thread_id.clone();
    let result = parked
        .rpc
        .call(
            "thread/compact/start",
            json!({"threadId": provider_thread_id}),
        )
        .map(|_| true);
    let alive = matches!(parked.child.try_wait(), Ok(None));
    let mut reparked = false;
    if alive {
        if let Ok(mut parked_map) = PARKED.lock() {
            parked.rpc.approval_ctx = None;
            parked_map.insert(thread_id.to_string(), parked);
            reparked = true;
        }
    } else {
        drop_parked(parked);
    }
    if reparked {
        crate::parked_lru::register(thread_id, "codex");
    }
    result
}

/// Upstream `RECOVERABLE_THREAD_RESUME_ERROR_SNIPPETS`: the rollout is gone
/// or never existed in this Codex home, so the manager starts a fresh native
/// thread instead of failing the turn. The error text must name the failed
/// resume call so unrelated provider failures do not silently fork history.
fn recoverable_thread_resume_error(error: &WsErr) -> bool {
    let normalized = error.0.to_lowercase();
    if !normalized.contains("thread/resume") {
        return false;
    }
    [
        "not found",
        "no rollout found",
        "missing thread",
        "no such thread",
        "unknown thread",
        "does not exist",
    ]
    .iter()
    .any(|snippet| normalized.contains(snippet))
}

fn unsupported_codex_method(error: &WsErr, method: &str) -> bool {
    let message = error.0.to_lowercase();
    let method = method.to_lowercase();
    message.contains("-32601")
        || (message.contains(&method)
            && (message.contains("unknown method")
                || message.contains("method not found")
                || message.contains("unsupported")))
}

/// The oldest of the newest `num_turns` turns: reverting before it drops all
/// of them. Mirrors upstream Codex 0.156+ pagination, with the legacy
/// count-based rollback reserved for older app-servers.
fn find_revert_boundary_turn_id(
    rpc: &mut Rpc,
    provider_thread_id: &str,
    num_turns: i64,
) -> Result<Option<String>, WsErr> {
    let mut remaining = num_turns;
    let mut before_turn_id: Option<String> = None;
    let mut cursor: Option<String> = None;
    let mut seen_cursors = std::collections::HashSet::new();
    while remaining > 0 {
        let limit = remaining.min(100);
        let mut params = json!({
            "threadId": provider_thread_id,
            "itemsView": "notLoaded",
            "sortDirection": "desc",
            "limit": limit,
        });
        if let Some(cursor) = cursor.as_deref() {
            params["cursor"] = json!(cursor);
        }
        let response = rpc.call("thread/turns/list", params)?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| err("Codex returned an invalid history page."))?;
        for turn in data {
            let turn_id = turn
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| err("Codex returned a history turn without an id."))?;
            before_turn_id = Some(turn_id.to_string());
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }
        let next_cursor = response
            .get("nextCursor")
            .and_then(Value::as_str)
            .filter(|cursor| !cursor.is_empty())
            .map(str::to_string);
        if next_cursor.is_none() || data.is_empty() {
            break;
        }
        let next_cursor = next_cursor.unwrap();
        if !seen_cursors.insert(next_cursor.clone()) {
            return Err(err("Codex repeated a conversation history cursor."));
        }
        cursor = Some(next_cursor);
    }
    Ok(before_turn_id)
}

fn rollback_codex_provider_thread(
    rpc: &mut Rpc,
    provider_thread_id: &str,
    num_turns: i64,
) -> Result<(), WsErr> {
    let legacy_rollback = |rpc: &mut Rpc| {
        rpc.call(
            "thread/rollback",
            json!({"threadId": provider_thread_id, "numTurns": num_turns}),
        )
        .map(|_| ())
    };
    let before_turn_id = match find_revert_boundary_turn_id(rpc, provider_thread_id, num_turns) {
        Ok(boundary) => boundary,
        Err(error) if unsupported_codex_method(&error, "thread/turns/list") => {
            return legacy_rollback(rpc);
        }
        Err(error) => return Err(error),
    };
    let Some(before_turn_id) = before_turn_id else {
        return rpc
            .call(
                "thread/read",
                json!({"threadId": provider_thread_id, "includeTurns": false}),
            )
            .map(|_| ());
    };
    match rpc.call(
        "thread/revert",
        json!({"threadId": provider_thread_id, "beforeTurnId": before_turn_id}),
    ) {
        Ok(_) => Ok(()),
        Err(error) if unsupported_codex_method(&error, "thread/revert") => legacy_rollback(rpc),
        Err(error) => Err(error),
    }
}

fn take_parked_for_control(thread_id: &str) -> Option<ParkedCodex> {
    let mut parked = PARKED.lock().ok()?.remove(thread_id)?;
    crate::parked_lru::unregister(thread_id);
    match parked.child.try_wait() {
        Ok(None) => Some(parked),
        _ => {
            drop_parked(parked);
            None
        }
    }
}

/// Rewind the provider-native Codex conversation after a checkpoint revert.
/// If the warm process is absent (for example after an app restart), prewarm
/// resumes the persisted native thread first, so rollback still happens in the
/// same provider conversation instead of silently discarding only local rows.
pub fn rollback_thread(thread_id: &str, num_turns: i64) -> Result<bool, WsErr> {
    if num_turns < 1 {
        return Ok(false);
    }
    if has_running_turn(thread_id) {
        return Err(err("cannot roll back while a turn is running"));
    }
    let conn = open_state_rw()?;
    let stored_thread: Option<String> = conn
        .query_row(
            "SELECT COALESCE(provider_thread_id, provider_session_id) \
             FROM projection_thread_sessions WHERE thread_id = ?1 AND provider_name = 'codex'",
            params![thread_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .or_else(|| crate::provider_resume::imported_session_id(&conn, thread_id, "codex"));
    let Some(stored_thread) = stored_thread else {
        return Ok(false);
    };
    drop(conn);

    let mut parked = match take_parked_for_control(thread_id) {
        Some(parked) if parked.provider_thread_id == stored_thread => Some(parked),
        Some(parked) => {
            drop_parked(parked);
            None
        }
        None => None,
    };
    if parked.is_none() {
        prewarm_thread(thread_id)?;
        parked = take_parked_for_control(thread_id);
    }
    let mut parked = parked.ok_or_else(|| err("Codex provider session is unavailable"))?;
    if parked.provider_thread_id != stored_thread {
        drop_parked(parked);
        return Err(err("Codex provider session resumed the wrong native thread"));
    }

    parked.rpc.approval_ctx = None;
    let provider_thread_id = parked.provider_thread_id.clone();
    let result = rollback_codex_provider_thread(&mut parked.rpc, &provider_thread_id, num_turns);
    let alive = matches!(parked.child.try_wait(), Ok(None));
    if result.is_ok() && alive {
        let mut reparked = false;
        if let Ok(mut parked_map) = PARKED.lock() {
            parked_map.insert(thread_id.to_string(), parked);
            reparked = true;
        }
        if reparked {
            crate::parked_lru::register(thread_id, "codex");
        }
    } else {
        drop_parked(parked);
    }
    result.map(|_| true)
}

fn codex_collaboration_instructions(plan: bool) -> String {
    if plan {
        format!(
            "<collaboration_mode># Plan Mode (Conversational)\n\nYou are in **Plan Mode** until developer instructions explicitly end it. Plan execution; do not perform it. You may inspect, search, test and otherwise gather facts only when those actions do not mutate repo-tracked state. Do not edit files, apply patches, run rewriting formatters/codegen, or execute plan-implementing side effects. Explore discoverable facts before asking. Use the request_user_input tool for decisions that materially change the plan, meaningful tradeoffs, or information that cannot be discovered. Ask only questions that cannot be answered locally. Continue until the specification is decision-complete. When final, emit exactly one Markdown plan wrapped in <proposed_plan> on its own line and </proposed_plan> on its own line. The plan must include title, summary, API/interface changes, tests, assumptions, and defaults. Do not ask whether to proceed.\n</collaboration_mode>{}\n\n{}",
            crate::harness_policy::browser_routing_instructions(),
            crate::harness_policy::harness_policy(),
        )
    } else {
        format!(
            "<collaboration_mode># Collaboration Mode: Default\n\nYou are now in Default mode. Previous collaboration-mode instructions are inactive. The request_user_input tool is unavailable in Default mode. Prefer reasonable assumptions and execution over stopping to ask questions; ask directly in plain text only when local context cannot answer a high-risk question.\n</collaboration_mode>{}\n\n{}",
            crate::harness_policy::browser_routing_instructions(),
            crate::harness_policy::harness_policy(),
        )
    }
}

pub fn supports_provider(provider: &str) -> bool {
    provider == "codex"
}

pub fn start_turn(thread_id: String, message_id: String, text: String, cwd: String) {
    let text = crate::bots::provider_prompt_text(&thread_id, &message_id, &text);
    std::thread::spawn(move || {
        if let Err(e) = run_turn(&thread_id, &message_id, &text, &cwd) {
            eprintln!("codex_runner: turn failed for {thread_id}: {}", e.0);
        }
    });
}

fn run_turn(thread_id: &str, message_id: &str, text: &str, cwd: &str) -> Result<(), WsErr> {
    let conn = open_state_rw()?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| err(e.to_string()))?;

    let stored_thread: Option<String> = conn
        .query_row(
            "SELECT provider_thread_id FROM projection_thread_sessions WHERE thread_id = ?1",
            params![thread_id],
            |r| r.get(0),
        )
        .ok()
        .flatten()
        .or_else(|| crate::provider_resume::imported_session_id(&conn, thread_id, "codex"));

    let turn_id = uuid_v4();
    let assistant_msg_id = uuid_v4();
    let now = iso_now_ms();
    crate::acp_runner::adopt_or_insert_turn(
        &conn,
        thread_id,
        &turn_id,
        message_id,
        &assistant_msg_id,
        &now,
    )?;
    let turn_runtime_mode: String = conn
        .query_row(
            "SELECT runtime_mode FROM projection_thread_sessions WHERE thread_id = ?1",
            params![thread_id],
            |r| r.get(0),
        )
        .unwrap_or_else(|_| "full-access".to_string());
    conn.execute(
        "INSERT OR REPLACE INTO projection_thread_sessions \
         (thread_id, status, provider_name, provider_session_id, provider_thread_id, \
          active_turn_id, last_error, updated_at, runtime_mode, provider_instance_id) \
         VALUES (?1, 'running', 'codex', NULL, ?2, ?3, NULL, ?4, \
          COALESCE((SELECT runtime_mode FROM projection_thread_sessions WHERE thread_id = ?1), 'full-access'), \
          (SELECT provider_instance_id FROM projection_thread_sessions WHERE thread_id = ?1))",
        params![thread_id, stored_thread, turn_id, now],
    )
    .map_err(|e| err(format!("session start: {e}")))?;
    session_set_event(
        &conn,
        thread_id,
        &json!({
            "threadId": thread_id,
            "status": "running",
            "providerName": "codex",
            "activeTurnId": turn_id,
            "runtimeMode": turn_runtime_mode,
            "lastError": null,
            "updatedAt": now,
        }),
    )?;

    let cwd = cwd.to_string();
    let (model_selection_raw, interaction_mode): (Option<String>, String) = conn
        .query_row(
            "SELECT model_selection_json, interaction_mode FROM projection_threads WHERE thread_id = ?1",
            params![thread_id],
            |r| Ok((r.get(0)?, r.get::<_, Option<String>>(1)?.unwrap_or_default())),
        )
        .unwrap_or((None, "default".to_string()));
    let model_selection: Value = model_selection_raw
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .unwrap_or(Value::Null);
    let selected_model: Option<String> = model_selection
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let selected_effort: Option<String> = model_selection
        .pointer("/options/reasoningEffort")
        .and_then(Value::as_str)
        .or_else(|| {
            model_selection
                .pointer("/options/effort")
                .and_then(Value::as_str)
        })
        .map(str::to_string);
    let selected_service_tier: Option<String> = if model_selection
        .pointer("/options/serviceTier")
        .and_then(Value::as_str)
        == Some("ultrafast")
    {
        Some("ultrafast".to_string())
    } else {
        match model_selection
            .pointer("/options/fastMode")
            .and_then(Value::as_bool)
        {
            Some(true) => Some("fast".to_string()),
            Some(false) => Some("default".to_string()),
            None => None,
        }
    };

    let launch_key = format!(
        "{}|{}|{}",
        turn_runtime_mode,
        selected_model.as_deref().unwrap_or(""),
        cwd
    );
    let cancelled = Arc::new(AtomicBool::new(false));
    let approval_ctx = CodexApprovalCtx {
        thread_id: thread_id.to_string(),
        turn_id: turn_id.clone(),
        runtime_mode: turn_runtime_mode.clone(),
        cancelled: cancelled.clone(),
    };
    let (mut child, mut rpc, reused_thread) =
        if let Some(mut parked) = take_parked(thread_id, &launch_key) {
            parked.rpc.approval_ctx = Some(approval_ctx.clone());
            let provider_thread_id = parked.provider_thread_id.clone();
            (parked.child, parked.rpc, Some(provider_thread_id))
        } else {
            let mut command = Command::new(codex_binary());
            crate::provider_env::sanitize_provider_child(&mut command);
    crate::turn_idle_watchdog::configure_killable(&mut command);
            crate::provider_instances::apply_instance_environment_for(
                &mut command,
                "codex",
                model_selection.get("instanceId").and_then(Value::as_str),
            );
            command
                .arg("app-server")
                .current_dir(&cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            let child: Child = match command.spawn() {
                Ok(c) => c,
                Err(e) => {
                    let _ = crate::acp_runner::set_turn_state_without_checkpoint(
                        &conn, thread_id, &turn_id, "error", true,
                    );
                    crate::orchestration_engine::pause_goal_for_terminal_state(thread_id, "error");
                    let msg = format!("could not launch `codex app-server`: {e}");
                    let _ = set_session(&conn, thread_id, "error", Some(""), Some(&msg), None);
                    let _ = session_set_event(
                        &conn,
                        thread_id,
                        &json!({
                            "threadId": thread_id,
                            "status": "error",
                            "providerName": "codex",
                            "activeTurnId": null,
                            "runtimeMode": turn_runtime_mode,
                            "lastError": msg,
                            "updatedAt": iso_now_ms(),
                        }),
                    );
                    return Err(err(msg));
                }
            };
            let mut child = child;
            let child_stdin = child.stdin.take().ok_or_else(|| err("codex stdin"))?;
            let stdout = child.stdout.take().ok_or_else(|| err("codex stdout"))?;
            let stdin = Arc::new(Mutex::new(child_stdin));
            let rpc = Rpc {
                stdin,
                reader: BufReader::new(stdout),
                next_id: 1,
                approval_ctx: Some(approval_ctx.clone()),
            };
            (child, rpc, None)
        };
    let stdin = rpc.stdin.clone();

    let mut active_provider_thread_id: Option<String> = None;
    let mut usage_windows = json!({});
    let mut final_usage: Option<Value> = None;
    let mut usage_limit_error = false;
    let mut provider_turn_accepted = false;
    let mut native_resume_failed = false;
    let result = (|| -> Result<String, WsErr> {
        let provider_thread_id = if let Some(reused) = reused_thread.clone() {
            reused
        } else {
            rpc.call(
                "initialize",
                json!({
                    "clientInfo": {"name": "synara_desktop", "title": "Synara Desktop", "version": "0.1.0"},
                    "capabilities": {"experimentalApi": true},
                }),
            )?;
            rpc.write_raw(&json!({"jsonrpc": "2.0", "method": "initialized"}))?;

            let overrides = runtime_overrides(&turn_runtime_mode);
            let mcp_config = json!({
                "mcpServers": {
                    "synara": {
                        "url": crate::agent_gateway_mcp::agent_gateway_url(),
                        "httpHeaders": {
                            "Authorization": format!(
                                "Bearer {}",
                                crate::agent_gateway_mcp::issue_thread_token(&thread_id)
                            ),
                        },
                    },
                },
            });
            let mut open_params = json!({
                "cwd": cwd,
                "approvalPolicy": overrides["approvalPolicy"],
                "approvalsReviewer": overrides["approvalsReviewer"],
                "sandbox": overrides["sandbox"],
                "config": mcp_config,
            });
            if let Some(model) = selected_model.as_deref() {
                open_params["model"] = json!(model);
            }
            let (open_method, open_params) = if let Some(sid) = stored_thread.as_deref() {
                open_params["threadId"] = json!(sid);
                open_params["excludeTurns"] = json!(true);
                ("thread/resume", open_params)
            } else {
                open_params["experimentalRawEvents"] = json!(false);
                ("thread/start", open_params)
            };
            let open_res = match rpc.call(open_method, open_params.clone()) {
                Ok(res) => res,
                Err(e) if open_method == "thread/resume" && recoverable_thread_resume_error(&e) => {
                    // The stored rollout no longer exists in this Codex home.
                    // Upstream falls back to a fresh native thread and replays
                    // the prior Synara transcript into the first new prompt.
                    let mut fresh = open_params;
                    if let Some(obj) = fresh.as_object_mut() {
                        obj.remove("threadId");
                        obj.remove("excludeTurns");
                    }
                    fresh["experimentalRawEvents"] = json!(false);
                    native_resume_failed = true;
                    rpc.call("thread/start", fresh)?
                }
                Err(e) => return Err(e),
            };
            open_res
                .pointer("/thread/id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| {
                    open_res
                        .get("threadId")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .ok_or_else(|| err(format!("{open_method} returned no thread id")))?
        };
        active_provider_thread_id = Some(provider_thread_id.clone());

        // Fresh sessions get the host policy + browser routing rules
        // prepended to the first prompt; resumed threads already carry it.
        // A fallback after a failed resume mints a fresh native thread, so it
        // also needs the prefix — and the prior transcript bootstrap, or the
        // model loses everything before the latest message.
        let fresh_native_session = stored_thread.is_none() || native_resume_failed;
        let command_candidate = crate::transcript_bootstrap::is_native_command_candidate(text);
        let prompt_text = if native_resume_failed && !command_candidate {
            crate::transcript_bootstrap::with_prior_transcript_bootstrap(
                &conn,
                thread_id,
                Some(message_id),
                text,
            )
        } else {
            text.to_string()
        };
        // Upstream delivers the harness policy through the collaboration
        // mode's native developer_instructions on every turn, so user prompts
        // never carry it; prefixing here double-injected the policy and could
        // break slash-led command text on fresh sessions.
        let prompt_text = prompt_text;
        let attachments = crate::provider_attachments::message_attachments(thread_id, message_id)?;
        let prompt_text = crate::provider_attachments::append_file_attachments_prompt_block(
            &prompt_text,
            &attachments,
            false,
        );
        // upstream: portable skill instructions inline into the prompt for
        // skills the provider cannot load natively (foreign roots only for
        // codex — its own roots ride as structured items below).
        let prompt_text = crate::skill_inject::append_skill_instructions(
            &prompt_text,
            "codex",
            &attachments,
            24_000,
        );
        let mut input_items = Vec::new();
        if !prompt_text.is_empty() {
            input_items.push(json!({
                "type": "text",
                "text": prompt_text,
                "text_elements": [],
            }));
        }
        for attachment in &attachments {
            if attachment.get("type").and_then(Value::as_str) != Some("image") {
                continue;
            }
            let Some(path) = crate::provider_attachments::resolve_attachment_path(attachment)
            else {
                return Err(err("invalid attachment id"));
            };
            input_items.push(json!({
                "type": "localImage",
                "path": path.to_string_lossy(),
            }));
        }
        // upstream buildCodexTurnInput: workspace file mentions ride as
        // structured mention items so the app-server renders them as file
        // references instead of bare text. They arrive as mention
        // pseudo-attachments (type "mention") with workspace-relative paths.
        for attachment in &attachments {
            if attachment.get("type").and_then(Value::as_str) != Some("mention") {
                continue;
            }
            let (Some(name), Some(path)) = (
                attachment.get("name").and_then(Value::as_str),
                attachment.get("path").and_then(Value::as_str),
            ) else {
                continue;
            };
            input_items.push(json!({
                "type": "mention",
                "name": name,
                "path": path,
            }));
        }
        // upstream buildCodexTurnInput: referenced skills pass as structured
        // skill items; the app-server loads the ones in roots it scans.
        for (name, path) in crate::skill_inject::skill_references(&attachments) {
            input_items.push(json!({
                "type": "skill",
                "name": name,
                "path": path,
            }));
        }
        if input_items.is_empty() {
            return Err(err("turn input must include text or attachments"));
        }
        let mut turn_params = json!({
            "threadId": provider_thread_id,
            "input": input_items,
            "summary": "auto",
        });
        if let Some(model) = selected_model.as_deref() {
            turn_params["model"] = json!(model);
        }
        if let Some(effort) = selected_effort.as_deref() {
            turn_params["effort"] = json!(effort);
        }
        if let Some(service_tier) = selected_service_tier.as_deref() {
            turn_params["serviceTier"] = json!(service_tier);
        }
        let plan_mode = interaction_mode == "plan";
        let collaboration_model = selected_model
            .clone()
            .unwrap_or_else(|| "gpt-6.2-sol".to_string());
        turn_params["collaborationMode"] = json!({
            "mode": if plan_mode { "plan" } else { "default" },
            "settings": {
                "model": collaboration_model,
                "reasoning_effort": selected_effort.clone().unwrap_or_else(|| "medium".to_string()),
                "developer_instructions": codex_collaboration_instructions(plan_mode),
            },
        });
        // Upstream turn idle watchdog (#2518): a codex child that stays alive
        // but goes silent never settles the turn, so the turn is abandoned
        // after the configured inactivity budget. Arming before turn/start
        // also covers the acceptance wait itself — a child that never
        // acknowledges the request is exactly the wedged shape this watchdog
        // exists for. Any inbound app-server message is progress; the clock
        // pauses while approvals wait.
        let idle_budget = crate::turn_idle_watchdog::budget_ms("codex", 900_000);
        let watchdog = crate::turn_idle_watchdog::arm(
            thread_id,
            &turn_id,
            "Codex",
            idle_budget,
            child.id(),
        );
        let turn_res = rpc.call("turn/start", turn_params)?;
        provider_turn_accepted = true;
        let provider_turn_id = turn_res
            .pointer("/turn/id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        {
            let mut map = RUNNING.lock().map_err(|_| err("running map"))?;
            map.insert(
                thread_id.to_string(),
                RunningTurn {
                    stdin: stdin.clone(),
                    thread_ref: provider_thread_id.clone(),
                    turn_ref: provider_turn_id.clone(),
                    cancelled: cancelled.clone(),
                },
            );
        }
        set_session(
            &conn,
            thread_id,
            "running",
            Some(&turn_id),
            None,
            Some(&provider_thread_id),
        )?;

        let mut text_buf = String::new();
        let mut last_flush = std::time::Instant::now();
        // codex multi-agent v2: agentThreadId -> (child thread id, child message id)
        let mut subagent_threads: std::collections::HashMap<String, (String, String)> =
            std::collections::HashMap::new();
        // Streaming text of each child agent, flushed on the same cadence as
        // the main thread so child transcripts grow live instead of at exit.
        let mut child_text_bufs: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let terminal = loop {
            let v = match rpc.read_msg() {
                Ok(v) => v,
                Err(e) => {
                    if cancelled.load(Ordering::SeqCst) {
                        // upstream #2815: Codex acknowledges turn/interrupt
                        // before it sends the turn's ending, so a session
                        // teardown right after discards it. EOF with an
                        // interrupt in flight synthesizes the interrupted
                        // ending instead of failing the turn.
                        break "cancelled";
                    }
                    return Err(e);
                }
            };
            watchdog.touch();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            if !method.is_empty() {
                crate::orchestration_engine::persist_runtime_event(
                    thread_id,
                    Some(&turn_id),
                    method,
                    v.get("params").unwrap_or(&v),
                );
            }
            if method == "account/rateLimits/updated" {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                let params = v.get("params").unwrap_or(&Value::Null);
                crate::provider_usage::persist("codex", params);
                if let Some(next) =
                    crate::usage_limit::codex_usage_limit_windows(&usage_windows, params, now_ms)
                {
                    usage_windows = next;
                }
            }
            match method {
                "item/started" | "item/updated" | "item/completed" => {
                    // Codex multi-agent v2 announces spawned subagents with
                    // subAgentActivity items (upstream CodexAdapter): mirror
                    // them as native child threads named after the task.
                    let item = v.pointer("/params/item").cloned().unwrap_or(Value::Null);
                    if item.get("type").and_then(Value::as_str) == Some("subAgentActivity") {
                        let agent_tid = item
                            .get("agentThreadId")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let kind = item.get("kind").and_then(Value::as_str).unwrap_or("");
                        if !agent_tid.is_empty() && !subagent_threads.contains_key(agent_tid) {
                            let task_name = item
                                .get("agentPath")
                                .and_then(Value::as_str)
                                .and_then(|p| p.split('/').filter(|seg| !seg.is_empty()).last())
                                .unwrap_or("Subagent task");
                            if let Some(ids) =
                                crate::subagent_threads::ensure_subagent_thread_titled(
                                    thread_id, task_name,
                                )
                            {
                                crate::subagent_threads::append_subagent_text(
                                    &ids.0,
                                    &ids.1,
                                    &format!("Subagent started: {task_name}\n"),
                                    true,
                                );
                                subagent_threads.insert(agent_tid.to_string(), ids);
                            }
                        }
                        if let Some((child_tid, child_msg)) = subagent_threads.get(agent_tid) {
                            if !kind.is_empty() && kind != "started" {
                                crate::subagent_threads::append_subagent_text(
                                    child_tid,
                                    child_msg,
                                    &format!("Subagent {kind}\n"),
                                    true,
                                );
                                crate::subagent_threads::append_subagent_text(
                                    child_tid, child_msg, "", false,
                                );
                            }
                        }
                    }
                }
                "item/agentMessage/delta" => {
                    if let Some(d) = v.pointer("/params/delta").and_then(Value::as_str) {
                        // Multi-agent v2: events carry the thread they belong
                        // to; a child agent's deltas go to its own transcript.
                        let owner = event_thread_id(&v);
                        let child_owned = owner
                            .as_ref()
                            .is_some_and(|o| subagent_threads.contains_key(o));
                        if child_owned {
                            child_text_bufs
                                .entry(owner.unwrap_or_default())
                                .or_default()
                                .push_str(d);
                        } else {
                            text_buf.push_str(d);
                        }
                    }
                }
                "turn/completed" => {
                    final_usage = v.get("params").cloned();
                    break "completed";
                }
                "turn/aborted" => break "cancelled",
                "error" => {
                    let will_retry = v
                        .pointer("/params/willRetry")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if !will_retry {
                        let error_obj = v.pointer("/params/error").cloned().unwrap_or(Value::Null);
                        let code = error_obj
                            .get("codexErrorInfo")
                            .or_else(|| error_obj.get("codex_error_info"))
                            .and_then(|info| {
                                if let Some(s) = info.as_str() {
                                    Some(s.to_string())
                                } else {
                                    info.as_object().and_then(|o| {
                                        if o.len() == 1 {
                                            o.keys().next().cloned()
                                        } else {
                                            None
                                        }
                                    })
                                }
                            });
                        if crate::usage_limit::is_codex_usage_limit_error(
                            code.as_deref(),
                            &error_obj,
                        ) {
                            usage_limit_error = true;
                        }
                        let msg = error_obj
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex turn error")
                            .to_string();
                        return Err(err(msg));
                    }
                }
                "" => {
                    // Bare response frames (e.g. turn/interrupt reply).
                }
                _ => {
                    if v.get("id").is_some() {
                        rpc.answer_server_request(&v);
                    }
                }
            }
            if last_flush.elapsed().as_millis() >= 200 {
                if !text_buf.is_empty() {
                    if let Ok(c) = open_state_rw() {
                        let _ = append_assistant_text(
                            &c,
                            thread_id,
                            &assistant_msg_id,
                            &turn_id,
                            &text_buf,
                            true,
                        );
                    }
                    text_buf.clear();
                }
                for (owner, buf) in child_text_bufs.iter_mut() {
                    if buf.is_empty() {
                        continue;
                    }
                    if let Some((child_tid, child_msg)) = subagent_threads.get(owner) {
                        crate::subagent_threads::append_subagent_text(
                            child_tid, child_msg, buf, true,
                        );
                        buf.clear();
                    }
                }
                last_flush = std::time::Instant::now();
            }
        };
        for (owner, buf) in child_text_bufs.iter_mut() {
            if buf.is_empty() {
                continue;
            }
            if let Some((child_tid, child_msg)) = subagent_threads.get(owner) {
                crate::subagent_threads::append_subagent_text(child_tid, child_msg, buf, true);
                buf.clear();
            }
        }
        if let Ok(c) = open_state_rw() {
            if !text_buf.is_empty() {
                let _ = append_assistant_text(
                    &c,
                    thread_id,
                    &assistant_msg_id,
                    &turn_id,
                    &text_buf,
                    true,
                );
            }
            let _ = append_assistant_text(&c, thread_id, &assistant_msg_id, &turn_id, "", false);
        }
        Ok(terminal.to_string())
    })();

    if let Ok(mut map) = RUNNING.lock() {
        map.remove(thread_id);
    }
    let cancelled_flag = cancelled.load(Ordering::SeqCst);
    let parkable = matches!(result, Ok(ref reason) if reason == "completed")
        && !cancelled_flag
        && child.try_wait().ok().flatten().is_none();
    let mut reparked = false;
    if parkable {
        if let (Some(provider_thread_id), Ok(mut parked_map)) =
            (active_provider_thread_id.clone(), PARKED.lock())
        {
            rpc.approval_ctx = None;
            parked_map.insert(
                thread_id.to_string(),
                ParkedCodex {
                    child,
                    rpc,
                    provider_thread_id,
                    launch_key,
                },
            );
            reparked = true;
        }
    } else {
        let _ = child.kill();
        let _ = child.wait();
    }
    if reparked {
        crate::parked_lru::register(thread_id, "codex");
    }
    let conn = open_state_rw()?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| err(e.to_string()))?;
    match result {
        Ok(reason) => {
            let interrupted = cancelled_flag || reason == "cancelled";
            let state = if interrupted {
                "interrupted"
            } else {
                "completed"
            };
            let status = if interrupted { "interrupted" } else { "ready" };
            crate::claude_runner::write_turn_completed_activity(
                &conn,
                thread_id,
                &turn_id,
                state,
                "codex",
                final_usage.as_ref(),
                None,
            );
            set_turn_state(&conn, thread_id, &turn_id, state, true)?;
            crate::orchestration_engine::pause_goal_for_terminal_state(thread_id, state);
            set_session(&conn, thread_id, status, Some(""), None, None)?;
            session_set_event(
                &conn,
                thread_id,
                &json!({
                    "threadId": thread_id,
                    "status": status,
                    "providerName": "codex",
                    "activeTurnId": null,
                    "runtimeMode": turn_runtime_mode,
                    "lastError": null,
                    "updatedAt": iso_now_ms(),
                }),
            )?;
            crate::orchestration_engine::continue_queued_turn(thread_id);
            Ok(())
        }
        Err(e) => {
            // A watchdog-tripped child dies mid-read; surface the upstream
            // abandon message instead of the bare transport error.
            let idle_trip = crate::turn_idle_watchdog::take_idle_trip(thread_id);
            let error_detail = idle_trip.unwrap_or_else(|| format!("{:?}", e));
            let (state, status) = if cancelled_flag {
                ("interrupted", "interrupted")
            } else {
                ("error", "error")
            };
            crate::claude_runner::write_turn_completed_activity(
                &conn,
                thread_id,
                &turn_id,
                state,
                "codex",
                final_usage.as_ref(),
                Some(&error_detail),
            );
            if provider_turn_accepted {
                set_turn_state(&conn, thread_id, &turn_id, state, true)?;
            } else {
                crate::acp_runner::set_turn_state_without_checkpoint(
                    &conn, thread_id, &turn_id, state, true,
                )?;
            }
            if !cancelled_flag && usage_limit_error {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                if let Some(reset_at) =
                    crate::usage_limit::usage_limit_reset_at(&usage_windows, now_ms)
                {
                    let recovery_settings = crate::server_settings::current();
                    let recovery_enabled = recovery_settings
                        .get("autoResumeAfterUsageLimits")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let epoch = if recovery_enabled {
                        recovery_settings
                            .get("usageLimitRecoveryEpoch")
                            .cloned()
                            .unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    };
                    let model_sel: Value = conn
                        .query_row(
                            "SELECT model_selection_json FROM projection_threads WHERE thread_id=?1",
                            rusqlite::params![thread_id],
                            |r| r.get::<_, Option<String>>(0),
                        )
                        .ok()
                        .flatten()
                        .and_then(|j| serde_json::from_str(&j).ok())
                        .unwrap_or(Value::Null);
                    let now = iso_now_ms();
                    let mut src = serde_json::Map::new();
                    src.insert("type".into(), json!("thread.usage-limit.source"));
                    src.insert("commandId".into(), json!(format!("ul-source:{turn_id}")));
                    src.insert("threadId".into(), json!(thread_id));
                    src.insert("createdAt".into(), json!(now));
                    src.insert(
                        "source".into(),
                        json!({
                            "turnId": turn_id,
                            "bindingKey": "detection",
                            "policyEpoch": epoch,
                        }),
                    );
                    let mut sched = serde_json::Map::new();
                    sched.insert("type".into(), json!("thread.usage-limit.schedule"));
                    sched.insert("commandId".into(), json!(format!("ul-schedule:{turn_id}")));
                    sched.insert("threadId".into(), json!(thread_id));
                    sched.insert("createdAt".into(), json!(now));
                    sched.insert("recovery".into(), json!({
                        "id": format!("ul-{turn_id}"),
                        "turnId": turn_id,
                        "autoResume": true,
                        "bindingKey": "detection",
                        "policyEpoch": epoch,
                        "resetAt": reset_at,
                        "provider": model_sel.get("provider").cloned().unwrap_or(json!("codex")),
                        "providerInstanceId": model_sel.get("instanceId").or_else(|| model_sel.get("provider")).cloned().unwrap_or(json!("codex")),
                        "model": model_sel.get("model").cloned().unwrap_or(Value::Null),
                    }));
                    if recovery_enabled {
                        let _ = crate::orchestration_engine::handle(
                            "orchestration.dispatchCommand",
                            &Value::Object(src),
                        );
                        let _ = crate::orchestration_engine::handle(
                            "orchestration.dispatchCommand",
                            &Value::Object(sched),
                        );
                    }
                }
            }
            crate::orchestration_engine::pause_goal_for_terminal_state(thread_id, state);
            set_session(&conn, thread_id, status, Some(""), Some(&error_detail), None)?;
            session_set_event(
                &conn,
                thread_id,
                &json!({
                    "threadId": thread_id,
                    "status": status,
                    "providerName": "codex",
                    "activeTurnId": null,
                    "runtimeMode": turn_runtime_mode,
                    "lastError": error_detail,
                    "updatedAt": iso_now_ms(),
                }),
            )?;
            crate::orchestration_engine::continue_queued_turn(thread_id);
            Err(e)
        }
    }
}

/// Multi-agent v2 frames name the thread they belong to at several levels;
/// upstream reads the same keys (CodexAdapter). Absent means the root thread.
fn event_thread_id(v: &Value) -> Option<String> {
    let keys = ["thread_id", "threadId", "threadID", "thread"];
    for ptr in ["/params", "/params/msg", "/params/item"] {
        if let Some(obj) = v.pointer(ptr) {
            for key in keys {
                if let Some(s) = obj.get(key).and_then(Value::as_str) {
                    if !s.is_empty() {
                        return Some(s.to_string());
                    }
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    fn wait_for_session_settled(thread_id: &str, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let settled = crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_thread_sessions \
                         WHERE thread_id = ?1 AND active_turn_id IS NULL \
                           AND status NOT IN ('starting', 'running')",
                        [thread_id],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0;
            if settled {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    /// End-to-end verification of codex multi-agent mirroring: a fake `codex`
    /// app-server speaks just enough JSON-RPC to emit subAgentActivity items;
    /// the runner must mirror the subagent into a native child thread named
    /// after its task path.
    #[test]
    fn mirrors_subagent_activity_into_native_child_thread() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        let unique = format!(
            "synara-codex-subagent-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let fake = home.join("fake-codex.py");
        std::fs::write(
            &fake,
            r#"#!/usr/bin/env python3
import json, sys

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"userAgent": "fake"}})
    elif method == "model/list" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"data": []}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"thread": {"id": "codex-thread-1"}}})
    elif method == "turn/start" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"turn": {"id": "turn-1"}}})
        emit({"jsonrpc": "2.0", "method": "item/started", "params": {"item": {
            "type": "subAgentActivity", "kind": "started",
            "agentThreadId": "agent-t-1", "agentPath": "/root/map-auth-flow"}}})
        emit({"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {"delta": "root working "}})
        emit({"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {"threadId": "agent-t-1", "delta": "child mapping the auth flow "}})
        emit({"jsonrpc": "2.0", "method": "item/completed", "params": {"item": {
            "type": "subAgentActivity", "kind": "completed",
            "agentThreadId": "agent-t-1", "agentPath": "/root/map-auth-flow"}}})
        emit({"jsonrpc": "2.0", "method": "turn/completed", "params": {}})
    elif rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#,
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }

        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects              (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at)              VALUES ('proj-x', 'project', 'Test Project', '/tmp', '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [],
        )
        .unwrap();
        drop(conn);

        let mut cmd = serde_json::Map::new();
        cmd.insert("type".into(), serde_json::json!("thread.create"));
        cmd.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        cmd.insert("threadId".into(), serde_json::json!("codex-parent-1"));
        cmd.insert("projectId".into(), serde_json::json!("proj-x"));
        cmd.insert("title".into(), serde_json::json!("Codex parent"));
        cmd.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&cmd).unwrap();

        super::start_turn(
            "codex-parent-1".to_string(),
            crate::orchestration_engine::uuid_v4(),
            "spawn a subagent".to_string(),
            "/tmp".to_string(),
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut child_found = None;
        while std::time::Instant::now() < deadline {
            if let Ok(c) = crate::orchestration_engine::open_state_rw() {
                let row: Option<(String, String)> = c
                    .query_row(
                        "SELECT thread_id, title FROM projection_threads                          WHERE parent_thread_id = 'codex-parent-1'",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .ok();
                if row.is_some() {
                    child_found = row;
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        let (child_tid, child_title) = match child_found {
            Some(row) => row,
            None => panic!("codex subagent child thread never materialized"),
        };
        assert_eq!(child_title, "map-auth-flow");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut child_text = String::new();
        while std::time::Instant::now() < deadline {
            if let Ok(c) = crate::orchestration_engine::open_state_rw() {
                let text: Option<String> = c
                    .query_row(
                        "SELECT text FROM projection_thread_messages                          WHERE thread_id = ?1 AND role = 'assistant' ORDER BY created_at DESC LIMIT 1",
                        rusqlite::params![child_tid],
                        |r| r.get(0),
                    )
                    .ok();
                if let Some(t) = text {
                    if t.contains("completed") {
                        child_text = t;
                        break;
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        assert!(
            child_text.contains("Subagent started: map-auth-flow"),
            "missing start line: {child_text:?}"
        );
        assert!(
            child_text.contains("Subagent completed"),
            "missing completion line: {child_text:?}"
        );
        assert!(
            child_text.contains("child mapping the auth flow"),
            "child content not routed into child transcript: {child_text:?}"
        );
        // And the root transcript must not absorb the child's content.
        if let Ok(c) = crate::orchestration_engine::open_state_rw() {
            let root_text: String = c
                .query_row(
                    "SELECT COALESCE(text, '') FROM projection_thread_messages                      WHERE thread_id = 'codex-parent-1' AND role = 'assistant' ORDER BY created_at DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap_or_default();
            assert!(
                !root_text.contains("child mapping the auth flow"),
                "child content leaked into root transcript: {root_text:?}"
            );
        }
        assert!(
            wait_for_session_settled("codex-parent-1", std::time::Duration::from_secs(10)),
            "root Codex turn did not settle before test cleanup"
        );
        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Upstream #2518 end-to-end: a Codex child that accepts turn/start and
    /// then goes completely silent is force-abandoned after the idle budget,
    /// and the turn settles with the upstream abort message instead of
    /// hanging in "Working" forever.
    #[test]
    fn silent_codex_turn_is_abandoned_by_idle_watchdog() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|st| !st.success())
            .unwrap_or(true)
        {
            return;
        }
        let home = std::env::temp_dir().join(format!(
            "synara-codex-idle-test-{}",
            crate::orchestration_engine::uuid_v4()
        ));
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let fake = home.join("fake-codex-silent.py");
        std::fs::write(
            &fake,
            r#"#!/usr/bin/env python3
import json, sys

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"userAgent": "fake"}})
    elif method == "model/list" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"data": []}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"thread": {"id": "codex-thread-idle"}}})
    elif method == "turn/start" and rid is not None:
        # Accept the turn, then go completely silent: no deltas, no
        # completion, nothing. This is the upstream stuck-turn shape.
        emit({"jsonrpc": "2.0", "id": rid, "result": {"turn": {"id": "turn-idle-1"}}})
    elif rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#,
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
            std::env::set_var("SYNARA_CODEX_TURN_IDLE_TIMEOUT_MS", "1500");
        }

        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects              (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at)              VALUES ('proj-idle', 'project', 'Idle Project', '/tmp', '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [],
        )
        .unwrap();
        drop(conn);

        let mut cmd = serde_json::Map::new();
        cmd.insert("type".into(), serde_json::json!("thread.create"));
        cmd.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        cmd.insert("threadId".into(), serde_json::json!("codex-idle-1"));
        cmd.insert("projectId".into(), serde_json::json!("proj-idle"));
        cmd.insert("title".into(), serde_json::json!("Codex idle"));
        cmd.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&cmd).unwrap();

        super::start_turn(
            "codex-idle-1".to_string(),
            crate::orchestration_engine::uuid_v4(),
            "hang forever".to_string(),
            "/tmp".to_string(),
        );

        // The watchdog budget is 1.5s with a 1s tick; give the kill and the
        // runner unwind generous room.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut last_error = String::new();
        while std::time::Instant::now() < deadline {
            if let Ok(c) = crate::orchestration_engine::open_state_rw() {
                if let Ok(err) = c.query_row(
                    "SELECT COALESCE(last_error, '') FROM projection_thread_sessions WHERE thread_id = 'codex-idle-1'",
                    [],
                    |r| r.get::<_, String>(0),
                ) {
                    if err.contains("stopped responding") {
                        last_error = err;
                        break;
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
        assert!(
            last_error.contains("Codex stopped responding"),
            "silent Codex turn was not abandoned with the upstream message: {last_error:?}"
        );
        assert!(
            last_error.contains("the turn was aborted"),
            "abort detail missing: {last_error:?}"
        );
        // No trip marker may leak into a later turn on the same thread.
        assert!(
            crate::turn_idle_watchdog::take_idle_trip("codex-idle-1").is_none(),
            "idle trip marker was not consumed by the runner"
        );
        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
            std::env::remove_var("SYNARA_CODEX_TURN_IDLE_TIMEOUT_MS");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    /// End-to-end goal-loop proof with a fake Codex app-server: a paused goal
    /// stays out of the first prompt, resuming it starts continuation input,
    /// and a successful continuation asks for exactly one following iteration.
    #[test]
    fn goal_loop_restarts_after_successful_completion() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        let unique = format!(
            "synara-codex-goal-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let count_path = home.join("turn-count");
        let log_path = home.join("turn-starts.jsonl");
        let fake = home.join("fake-codex.py");
        std::fs::write(
            &fake,
            format!(
                r#"#!/usr/bin/env python3
import json, sys

COUNT = {count:?}
LOG = {log:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"userAgent": "fake"}}}})
    elif method == "model/list" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"data": []}}}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"thread": {{"id": "codex-thread-goal"}}}}}})
    elif method == "turn/start" and rid is not None:
        try:
            count = int(open(COUNT).read().strip() or "0")
        except FileNotFoundError:
            count = 0
        count += 1
        open(COUNT, "w").write(str(count))
        with open(LOG, "a") as log:
            log.write(json.dumps(msg) + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"turn": {{"id": "turn-" + str(count)}}}}}})
        if count <= 2:
            emit({{"jsonrpc": "2.0", "method": "turn/completed", "params": {{}}}})
    elif method == "turn/interrupt" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
        emit({{"jsonrpc": "2.0", "method": "turn/aborted", "params": {{}}}})
    elif rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
"#,
                count = count_path.display().to_string(),
                log = log_path.display().to_string(),
            ),
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }

        let workspace = home.join("goal-workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects \
             (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at) \
             VALUES ('proj-goal', 'project', 'Goal Project', ?1, '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [workspace.display().to_string()],
        )
        .unwrap();
        drop(conn);
        let mut cmd = serde_json::Map::new();
        cmd.insert("type".into(), serde_json::json!("thread.create"));
        cmd.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        cmd.insert("threadId".into(), serde_json::json!("goal-thread-1"));
        cmd.insert("projectId".into(), serde_json::json!("proj-goal"));
        cmd.insert("title".into(), serde_json::json!("Goal thread"));
        cmd.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&cmd).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        conn.execute(
            "UPDATE projection_threads SET goal = 'finish integration goal', \
             goal_started_at = '2026-01-01T00:00:02.000Z', \
             goal_paused_at = '2026-01-01T00:00:03.000Z' \
             WHERE thread_id = 'goal-thread-1'",
            [],
        )
        .unwrap();
        drop(conn);

        let turn_command = serde_json::json!({
            "type": "thread.turn.start",
            "commandId": crate::orchestration_engine::uuid_v4(),
            "threadId": "goal-thread-1",
            "createdAt": crate::orchestration_engine::iso_now_ms_pub(),
            "dispatchMode": "queue",
            "dispatchOrigin": "user",
            "message": {
                "messageId": "ordinary-1",
                "text": "ordinary user work",
                "source": "native",
            },
        });
        crate::orchestration_engine::handle(
            "orchestration.dispatchCommand",
            &turn_command,
        )
        .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0)
                >= 1
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert_eq!(
            std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0),
            1,
            "the ordinary turn never reached the fake provider"
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let settled = crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_thread_sessions                          WHERE thread_id = 'goal-thread-1' AND active_turn_id IS NULL                            AND status NOT IN ('starting', 'running')",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0;
            if settled || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        let resume_goal = serde_json::json!({
            "type": "thread.meta.update",
            "commandId": crate::orchestration_engine::uuid_v4(),
            "threadId": "goal-thread-1",
            "goalPaused": false,
            "createdAt": crate::orchestration_engine::iso_now_ms_pub(),
        });
        crate::orchestration_engine::handle(
            "orchestration.dispatchCommand",
            &resume_goal,
        )
        .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while std::time::Instant::now() < deadline {
            if std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0)
                >= 3
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(150));
        }
        let count = std::fs::read_to_string(&count_path)
            .ok()
            .and_then(|raw| raw.trim().parse::<usize>().ok())
            .unwrap_or(0);
        assert_eq!(count, 3, "goal continuation did not chain exactly once");
        crate::orchestration_engine::handle(
            "orchestration.dispatchCommand",
            &serde_json::json!({
                "type": "thread.turn.interrupt",
                "commandId": crate::orchestration_engine::uuid_v4(),
                "threadId": "goal-thread-1",
                "createdAt": crate::orchestration_engine::iso_now_ms_pub(),
            }),
        )
        .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let settled = crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_thread_sessions \
                         WHERE thread_id = 'goal-thread-1' AND active_turn_id IS NULL \
                           AND status NOT IN ('starting', 'running')",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0;
            if settled || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(
            crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_thread_sessions \
                         WHERE thread_id = 'goal-thread-1' AND active_turn_id IS NULL \
                           AND status NOT IN ('starting', 'running')",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0,
            "goal continuation provider session did not settle before test cleanup"
        );
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        let lines = log.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 3, "unexpected turn/start log: {log}");
        assert!(lines[0].contains("ordinary user work"));
        assert!(!lines[0].contains("<synara_goal>"));
        for line in &lines[1..] {
            assert!(line.contains("<synara_goal>"), "missing goal prompt: {line}");
            assert!(line.contains("finish integration goal"), "missing objective: {line}");
            assert!(
                line.contains("Continue working toward the active thread goal."),
                "missing continuation input: {line}"
            );
        }

        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    /// A crash/quit continuation is an ordinary visible automation user turn,
    /// while the provider-native Codex thread is resumed instead of restarted.
    #[test]
    fn visible_resume_preserves_transcript_shape_and_codex_thread() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        let unique = format!(
            "synara-codex-resume-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let count_path = home.join("count");
        let methods_path = home.join("methods");
        let fake = home.join("fake-codex.py");
        std::fs::write(
            &fake,
            format!(
                r#"#!/usr/bin/env python3
import json, sys

COUNT = {count:?}
METHODS = {methods:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"userAgent": "fake"}}}})
    elif method == "model/list" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"data": []}}}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        with open(METHODS, "a") as log:
            log.write(method + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"thread": {{"id": "codex-native-1"}}}}}})
    elif method == "turn/start" and rid is not None:
        try:
            count = int(open(COUNT).read().strip() or "0")
        except FileNotFoundError:
            count = 0
        count += 1
        open(COUNT, "w").write(str(count))
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"turn": {{"id": "provider-turn-1"}}}}}})
        emit({{"jsonrpc": "2.0", "method": "turn/completed", "params": {{}}}})
    elif rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
"#,
                count = count_path.display().to_string(),
                methods = methods_path.display().to_string(),
            ),
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }

        let workspace = home.join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects \
             (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at) \
             VALUES ('proj-resume', 'project', 'Resume Project', ?1, '[]', \
              '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [workspace.display().to_string()],
        )
        .unwrap();
        drop(conn);
        let mut create = serde_json::Map::new();
        create.insert("type".into(), serde_json::json!("thread.create"));
        create.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        create.insert("threadId".into(), serde_json::json!("resume-thread"));
        create.insert("projectId".into(), serde_json::json!("proj-resume"));
        create.insert("title".into(), serde_json::json!("Resume thread"));
        create.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&create).unwrap();

        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO projection_thread_sessions \
             (thread_id, status, provider_name, provider_session_id, provider_thread_id, \
              active_turn_id, last_error, updated_at, runtime_mode, provider_instance_id) \
             VALUES ('resume-thread', 'ready', 'codex', 'codex-native-1', 'codex-native-1', \
              NULL, NULL, '2026-01-01T00:00:04.000Z', 'full-access', 'codex')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, pending_message_id, assistant_message_id, state, \
              requested_at, started_at, completed_at, checkpoint_files_json) \
             VALUES ('resume-thread', 'old-turn', 'old-user', 'old-assistant', 'interrupted', \
              '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.100Z', \
              '2026-01-01T00:00:04.000Z', '[]')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO projection_thread_messages \
             (message_id, thread_id, turn_id, role, text, is_streaming, created_at, updated_at, \
              dispatch_mode, dispatch_origin, starts_new_turn) \
             VALUES ('old-user', 'resume-thread', NULL, 'user', 'original work', 0, \
              '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.000Z', \
              'now', 'user', 1)",
            [],
        )
        .unwrap();
        drop(conn);

        let resume = serde_json::json!({
            "type": "thread.turn.resume",
            "commandId": "quit-resume:crash:test:resume-thread",
            "threadId": "resume-thread",
            "continuationPrompt": "continue after the crash",
            "createdAt": crate::orchestration_engine::iso_now_ms_pub(),
            "visibleUserMessage": true,
            "resumePrecondition": {
                "recordedTurnId": "old-turn",
                "recordedAt": "2026-01-01T00:00:04.000Z",
            },
        })
        .as_object()
        .unwrap()
        .clone();
        crate::orchestration_engine::thread_turn_resume_pub(&resume).unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0)
                >= 1
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert_eq!(
            std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0),
            1,
            "resume never reached the fake provider"
        );
        let methods = std::fs::read_to_string(&methods_path).unwrap_or_default();
        assert!(methods.lines().any(|line| line == "thread/resume"));
        assert!(!methods.lines().any(|line| line == "thread/start"));

        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        let visible: (String, String, String) = conn
            .query_row(
                "SELECT role, text, COALESCE(dispatch_origin, '') \
                 FROM projection_thread_messages \
                 WHERE thread_id = 'resume-thread' \
                   AND message_id = 'quit-resume:crash:test:resume-thread'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(visible.0, "user");
        assert_eq!(visible.1, "continue after the crash");
        assert_eq!(visible.2, "automation");
        let continued: Option<String> = conn
            .query_row(
                "SELECT provider_thread_id FROM projection_thread_sessions \
                 WHERE thread_id = 'resume-thread'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(continued.as_deref(), Some("codex-native-1"));
        drop(conn);
        assert!(
            wait_for_session_settled("resume-thread", std::time::Duration::from_secs(10)),
            "visible resume turn did not settle before test cleanup"
        );

        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    /// A provider-reported Codex quota error schedules recovery, waits for the
    /// reset, restarts as a hidden continuation, and clears the episode when
    /// that continuation reaches a terminal state.
    #[test]
    fn usage_limit_recovery_resumes_hidden_continuation_end_to_end() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        struct AutoResumeGuard;
        impl Drop for AutoResumeGuard {
            fn drop(&mut self) {
                let _ = crate::server_settings::update_settings(&serde_json::json!({
                    "autoResumeAfterUsageLimits": false,
                }));
            }
        }
        let _settings_guard = AutoResumeGuard;
        let unique = format!(
            "synara-codex-usage-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let count_path = home.join("turn-count");
        let log_path = home.join("turn-starts.jsonl");
        let fake = home.join("fake-codex.py");
        let script = r#"#!/usr/bin/env python3
import json, sys, time

COUNT = "__COUNT__"
LOG = "__LOG__"
RESET = time.time() + 1.2

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"userAgent": "fake"}})
    elif method == "model/list" and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"data": []}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {"thread": {"id": "codex-usage-thread"}}})
    elif method == "turn/start" and rid is not None:
        try:
            count = int(open(COUNT).read().strip() or "0")
        except FileNotFoundError:
            count = 0
        count += 1
        open(COUNT, "w").write(str(count))
        with open(LOG, "a") as log:
            log.write(json.dumps(msg) + "\n")
        emit({"jsonrpc": "2.0", "id": rid, "result": {"turn": {"id": "turn-" + str(count)}}})
        if count == 1:
            emit({"jsonrpc": "2.0", "method": "account/rateLimits/updated", "params": {
                "rateLimits": {
                    "primary": {"usedPercent": 100, "resetsAt": RESET},
                    "credits": {"hasCredits": False, "unlimited": False},
                },
            }})
            emit({"jsonrpc": "2.0", "method": "error", "params": {
                "willRetry": False,
                "error": {"message": "usage limit", "codexErrorInfo": "usageLimitExceeded"},
            }})
        else:
            emit({"jsonrpc": "2.0", "method": "turn/completed", "params": {}})
    elif rid is not None:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#
        .replace("__COUNT__", &count_path.display().to_string())
        .replace("__LOG__", &log_path.display().to_string());
        std::fs::write(&fake, script).unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }
        crate::server_settings::update_settings(&serde_json::json!({
            "autoResumeAfterUsageLimits": true,
        }))
        .unwrap();

        let workspace = home.join("usage-workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects \
             (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at) \
             VALUES ('proj-usage', 'project', 'Usage Project', ?1, '[]', \
              '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [workspace.display().to_string()],
        )
        .unwrap();
        drop(conn);
        crate::orchestration_engine::thread_create(&serde_json::json!({
            "type": "thread.create",
            "commandId": crate::orchestration_engine::uuid_v4(),
            "threadId": "usage-thread",
            "projectId": "proj-usage",
            "title": "Usage thread",
            "createdAt": "2026-01-01T00:00:01.000Z",
        }).as_object().unwrap().clone()).unwrap();

        crate::orchestration_engine::handle(
            "orchestration.dispatchCommand",
            &serde_json::json!({
                "type": "thread.turn.start",
                "commandId": crate::orchestration_engine::uuid_v4(),
                "threadId": "usage-thread",
                "createdAt": crate::orchestration_engine::iso_now_ms_pub(),
                "dispatchMode": "queue",
                "dispatchOrigin": "user",
                "message": {
                    "messageId": "limited-user-message",
                    "text": "do the limited work",
                    "source": "native",
                },
            }),
        )
        .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let ready = crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_threads t \
                         JOIN projection_thread_sessions s ON s.thread_id = t.thread_id \
                         WHERE t.thread_id = 'usage-thread' \
                           AND json_extract(t.usage_limit_recovery_json, '$.state') = 'waiting' \
                           AND s.status = 'error' AND s.active_turn_id IS NULL",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0;
            if ready || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(
            crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_threads t \
                         JOIN projection_thread_sessions s ON s.thread_id = t.thread_id \
                         WHERE t.thread_id = 'usage-thread' \
                           AND json_extract(t.usage_limit_recovery_json, '$.state') = 'waiting' \
                           AND s.status = 'error' AND s.active_turn_id IS NULL",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0,
            "usage-limit recovery was not scheduled after the provider error"
        );

        std::thread::sleep(std::time::Duration::from_millis(1_300));
        assert_eq!(
            crate::orchestration_engine::fire_due_usage_limit_recoveries(),
            1,
            "due usage-limit recovery did not fire"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0)
                >= 2
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert_eq!(
            std::fs::read_to_string(&count_path)
                .ok()
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .unwrap_or(0),
            2,
            "usage-limit continuation never reached the fake provider"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let finished = crate::orchestration_engine::open_state_rw()
                .ok()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT COUNT(1) FROM projection_turns \
                         WHERE thread_id = 'usage-thread' \
                           AND pending_message_id LIKE 'usage-limit:%' \
                           AND state = 'completed'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .ok()
                })
                .unwrap_or(0)
                > 0;
            if finished || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        let finished_continuations: i64 = conn
            .query_row(
                "SELECT COUNT(1) FROM projection_turns \
                 WHERE thread_id = 'usage-thread' \
                   AND pending_message_id LIKE 'usage-limit:%' \
                   AND state = 'completed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(finished_continuations, 1);
        let visible_users: i64 = conn
            .query_row(
                "SELECT COUNT(1) FROM projection_thread_messages \
                 WHERE thread_id = 'usage-thread' AND role = 'user'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(visible_users, 1, "hidden recovery wrote a visible user message");
        let recovery_left: Option<String> = conn
            .query_row(
                "SELECT usage_limit_recovery_json FROM projection_threads \
                 WHERE thread_id = 'usage-thread'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            recovery_left.as_deref().is_none_or(|raw| raw == "null"),
            "usage-limit recovery remained after continuation completion: {recovery_left:?}"
        );
        drop(conn);
        assert!(
            wait_for_session_settled("usage-thread", std::time::Duration::from_secs(10)),
            "usage-limit continuation session did not settle before test cleanup"
        );

        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        let lines = log.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 2, "unexpected turn/start log: {log}");
        assert!(lines[0].contains("do the limited work"));
        assert!(
            lines[1].contains("Continue the remaining task after the provider usage limit."),
            "missing exact recovery prompt: {}",
            lines[1]
        );

        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn rollback_thread_resumes_and_reverts_native_codex_history() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        let unique = format!(
            "synara-codex-rollback-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let log_path = home.join("rollback-log");
        let fake = home.join("fake-codex.py");
        std::fs::write(
            &fake,
            format!(
                r#"#!/usr/bin/env python3
import json, sys

LOG = {log:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"userAgent": "fake"}}}})
    elif method in ("thread/start", "thread/resume") and rid is not None:
        with open(LOG, "a") as log:
            log.write(method + " " + json.dumps(msg.get("params", {{}}), sort_keys=True) + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"thread": {{"id": "codex-native-1"}}}}}})
    elif method == "thread/turns/list" and rid is not None:
        with open(LOG, "a") as log:
            log.write(method + " " + json.dumps(msg.get("params", {{}}), sort_keys=True) + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"data": [{{"id": "turn-3"}}, {{"id": "turn-2"}}]}}}})
    elif method == "thread/revert" and rid is not None:
        with open(LOG, "a") as log:
            log.write(method + " " + json.dumps(msg.get("params", {{}}), sort_keys=True) + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"thread": {{"id": "codex-native-1", "turns": []}}}}}})
    elif rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
"#,
                log = log_path.display().to_string(),
            ),
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }

        let workspace = home.join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects \
             (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at) \
             VALUES ('proj-rollback', 'project', 'Rollback Project', ?1, '[]', \
              '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [workspace.display().to_string()],
        )
        .unwrap();
        drop(conn);
        let mut create = serde_json::Map::new();
        create.insert("type".into(), serde_json::json!("thread.create"));
        create.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        create.insert("threadId".into(), serde_json::json!("rollback-thread"));
        create.insert("projectId".into(), serde_json::json!("proj-rollback"));
        create.insert("title".into(), serde_json::json!("Rollback thread"));
        create.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&create).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO projection_thread_sessions \
             (thread_id, status, provider_name, provider_session_id, provider_thread_id, \
              active_turn_id, last_error, updated_at, runtime_mode, provider_instance_id) \
             VALUES ('rollback-thread', 'ready', 'codex', 'codex-native-1', 'codex-native-1', \
              NULL, NULL, '2026-01-01T00:00:04.000Z', 'full-access', 'codex')",
            [],
        )
        .unwrap();
        drop(conn);

        assert!(super::rollback_thread("rollback-thread", 2).unwrap());
        let log = std::fs::read_to_string(&log_path).unwrap();
        assert!(log.contains("thread/resume"), "missing native resume: {log}");
        assert!(
            log.contains("thread/turns/list"),
            "missing paginated history lookup: {log}"
        );
        assert!(
            log.contains("thread/revert") && log.contains("\"beforeTurnId\": \"turn-2\""),
            "missing revert before oldest rolled-back turn: {log}"
        );

        super::drop_thread_resources("rollback-thread");
        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn recoverable_resume_failure_starts_fresh_thread_with_transcript_bootstrap() {
        if std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipping: python3 unavailable");
            return;
        }
        let _env_guard = crate::subagent_threads::INTEGRATION_ENV_LOCK
            .lock()
            .unwrap();
        let unique = format!(
            "synara-codex-resume-fallback-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let home = std::env::temp_dir().join(&unique);
        std::fs::create_dir_all(home.join("userdata")).unwrap();
        let log_path = home.join("fallback-log");
        let fake = home.join("fake-codex.py");
        std::fs::write(
            &fake,
            format!(
                r#"#!/usr/bin/env python3
import json, sys

LOG = {log:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize" and rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"userAgent": "fake"}}}})
    elif method == "thread/resume" and rid is not None:
        with open(LOG, "a") as log:
            log.write("thread/resume\n")
        emit({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32603, "message": "thread/resume failed: no rollout found for thread"}}}})
    elif method == "thread/start" and rid is not None:
        with open(LOG, "a") as log:
            log.write("thread/start\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"thread": {{"id": "codex-native-fresh"}}}}}})
    elif method == "turn/start" and rid is not None:
        text = ""
        for item in msg.get("params", {{}}).get("input", []):
            if item.get("type") == "text":
                text += item.get("text", "")
        with open(LOG, "a") as log:
            log.write("turn/start " + text + "\n")
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{"turn": {{"id": "turn-fresh-1"}}}}}})
        emit({{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {{"delta": "continued"}}}})
        emit({{"jsonrpc": "2.0", "method": "turn/completed", "params": {{}}}})
    elif rid is not None:
        emit({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
"#,
                log = log_path.display().to_string(),
            ),
        )
        .unwrap();
        let wrapper = home.join("codex");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh
exec python3 '{}' \"$@\"
",
                fake.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        unsafe {
            std::env::set_var("SYNARA_HOME", &home);
            std::env::set_var("SYNARA_CODEX_CLI", &wrapper);
        }

        let workspace = home.join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        crate::migrations::run_pending(&conn).unwrap();
        conn.execute(
            "INSERT INTO projection_projects              (project_id, kind, title, workspace_root, scripts_json, created_at, updated_at)              VALUES ('proj-fallback', 'project', 'Fallback Project', ?1, '[]',               '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            [workspace.display().to_string()],
        )
        .unwrap();
        drop(conn);
        let mut create = serde_json::Map::new();
        create.insert("type".into(), serde_json::json!("thread.create"));
        create.insert(
            "commandId".into(),
            serde_json::json!(crate::orchestration_engine::uuid_v4()),
        );
        create.insert("threadId".into(), serde_json::json!("fallback-thread"));
        create.insert("projectId".into(), serde_json::json!("proj-fallback"));
        create.insert("title".into(), serde_json::json!("Fallback thread"));
        create.insert(
            "createdAt".into(),
            serde_json::json!("2026-01-01T00:00:01.000Z"),
        );
        crate::orchestration_engine::thread_create(&create).unwrap();
        let conn = crate::orchestration_engine::open_state_rw().unwrap();
        conn.execute_batch(
            "INSERT INTO projection_thread_messages              (message_id, thread_id, turn_id, role, text, is_streaming, created_at, updated_at, source)              VALUES               ('prior-user', 'fallback-thread', NULL, 'user', 'migrate the parser', 0,                '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.000Z', 'native'),               ('prior-assistant', 'fallback-thread', NULL, 'assistant', 'parser migrated', 0,                '2026-01-01T00:00:03.000Z', '2026-01-01T00:00:03.000Z', 'native');
             INSERT OR REPLACE INTO projection_thread_sessions              (thread_id, status, provider_name, provider_session_id, provider_thread_id,               active_turn_id, last_error, updated_at, runtime_mode, provider_instance_id)              VALUES ('fallback-thread', 'ready', 'codex', 'codex-native-dead', 'codex-native-dead',               NULL, NULL, '2026-01-01T00:00:04.000Z', 'full-access', 'codex');",
        )
        .unwrap();
        drop(conn);

        super::start_turn(
            "fallback-thread".to_string(),
            "latest-user".to_string(),
            "keep going".to_string(),
            workspace.display().to_string(),
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut log = String::new();
        while std::time::Instant::now() < deadline {
            log = std::fs::read_to_string(&log_path).unwrap_or_default();
            if log.contains("turn/start") {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(log.contains("thread/resume"), "missing resume attempt: {log}");
        assert!(
            log.contains("thread/start"),
            "missing fresh-start fallback: {log}"
        );
        // The turn input is multi-line, so the log line only carries its first
        // line; assertions run against the full log tail instead.
        let turn_input = log.split("turn/start ").nth(1).unwrap_or("");
        assert!(
            turn_input.contains("<thread_context>"),
            "missing transcript bootstrap wrapper: {turn_input}"
        );
        assert!(
            turn_input.contains("migrate the parser") && turn_input.contains("parser migrated"),
            "missing prior transcript content: {turn_input}"
        );
        assert!(
            turn_input.contains("<latest_user_message>") && turn_input.contains("keep going"),
            "missing wrapped latest user message: {turn_input}"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut rebound = false;
        while std::time::Instant::now() < deadline {
            if let Ok(c) = crate::orchestration_engine::open_state_rw() {
                rebound = c
                    .query_row(
                        "SELECT provider_thread_id FROM projection_thread_sessions                          WHERE thread_id = 'fallback-thread'",
                        [],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .ok()
                    .flatten()
                    .as_deref()
                    == Some("codex-native-fresh");
                if rebound {
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(rebound, "session never rebound to the fresh native thread");

        super::drop_thread_resources("fallback-thread");
        unsafe {
            std::env::remove_var("SYNARA_CODEX_CLI");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn runtime_overrides_map_full_access() {
        let v = super::runtime_overrides("full-access");
        assert_eq!(v["approvalPolicy"], "never");
        assert_eq!(v["sandbox"], "danger-full-access");
        let g = super::runtime_overrides("approval-required");
        assert_eq!(g["approvalPolicy"], "on-request");
    }
}
