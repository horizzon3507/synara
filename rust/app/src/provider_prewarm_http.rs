//! `POST /api/provider/prewarm-draft` and `/api/provider/release-draft` —
//! upstream #2505 draft prewarming. The first typed character of a new-chat
//! draft boots the provider runtime before the thread exists, keyed by the
//! client-generated draft thread id; thread.create reuses the id and the
//! first turn adopts the warm process when its launch inputs are identical,
//! otherwise it is torn down and the turn starts cold as before. Only Claude
//! is prewarmable, matching upstream.

use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

pub async fn prewarm_draft(headers: axum::http::HeaderMap, body: axum::extract::Json<Value>) -> Response {
    // These endpoints spawn provider processes in a workspace, so unlike
    // read-only or local-loopback-tolerant routes they require an
    // authenticated session whenever one is required at all; the shell and
    // tunneled paired devices both carry it.
    if crate::auth_http::authenticate(&headers).is_none() {
        return json_response(StatusCode::UNAUTHORIZED, json!({"started": false, "error": "authentication required"}));
    }
    let body = body.0;
    let thread_id = body.get("threadId").and_then(Value::as_str).unwrap_or("");
    let project_id = body.get("projectId").and_then(Value::as_str).unwrap_or("");
    if thread_id.is_empty() || project_id.is_empty() {
        return json_response(StatusCode::BAD_REQUEST, json!({"started": false, "error": "threadId and projectId are required"}));
    }
    // A draft is prewarmed only while the server has no thread for it; a chat
    // that exists starts through its own binding, upstream wsRpc.
    let started = (|| -> Result<bool, String> {
        let conn = crate::orchestration_engine::open_state_rw().map_err(|e| e.0)?;
        let thread_exists: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM projection_threads WHERE thread_id=?1",
                rusqlite::params![thread_id],
                |r| r.get::<_, i64>(0),
            )
            .map(|n| n > 0)
            .unwrap_or(false);
        if thread_exists {
            return Ok(false);
        }
        let cwd: String = conn
            .query_row(
                "SELECT workspace_root FROM projection_projects WHERE project_id=?1",
                rusqlite::params![project_id],
                |r| r.get(0),
            )
            .map_err(|_| "unknown project".to_string())?;
        let runtime_mode = body
            .get("runtimeMode")
            .and_then(Value::as_str)
            .unwrap_or("full-access");
        let model_selection = body.get("modelSelection").cloned().unwrap_or(Value::Null);
        // Only Claude drafts are prewarmable upstream; other providers start
        // cold and this endpoint is a reported no-op for them.
        let provider = model_selection
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("claudeAgent");
        if provider != "claudeAgent" {
            return Ok(false);
        }
        let cwd = cwd.trim().to_string();
        if cwd.is_empty() || !std::path::Path::new(&cwd).is_dir() {
            return Ok(false);
        }
        let tid = thread_id.to_string();
        let rt = runtime_mode.to_string();
        // The spawn + initialize handshake can take seconds; never hold the
        // HTTP caller hostage on the CLI's boot.
        std::thread::spawn(move || {
            let _ = crate::claude_runner::prewarm_draft(&tid, &cwd, &rt, &model_selection);
        });
        Ok(true)
    })();
    match started {
        Ok(started) => json_response(StatusCode::OK, json!({"started": started})),
        Err(error) => json_response(StatusCode::OK, json!({"started": false, "error": error})),
    }
}

pub async fn release_draft(headers: axum::http::HeaderMap, body: axum::extract::Json<Value>) -> Response {
    if crate::auth_http::authenticate(&headers).is_none() {
        return json_response(StatusCode::UNAUTHORIZED, json!({"released": false, "error": "authentication required"}));
    }
    let thread_id = body
        .0
        .get("threadId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if !thread_id.is_empty() {
        crate::claude_runner::release_draft(&thread_id);
    }
    json_response(StatusCode::OK, json!({"released": true}))
}

fn json_response(status: StatusCode, value: Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(value.to_string()))
        .unwrap()
}
