//! Read-only `orchestration.*` methods served from the same byte copy of
//! `state.sqlite` used by `orchestration_snapshot`: event replay, stored
//! checkpoint diffs, and provider-delivery blocker evidence.

use rusqlite::params;
use serde_json::{Value, json};

use crate::orchestration_snapshot::open_state_copy;
use crate::todo::WsErr;

/// Shared upstream `THREAD_DETAIL_EVENT_TYPES` boundary. Thread replay and
/// thread subscription catch-up intentionally omit lifecycle/queue commands
/// that are not part of the detail projection.
const THREAD_DETAIL_EVENT_TYPES: &[&str] = &[
    "thread.message-sent",
    "thread.turn-start-requested",
    "thread.claude-cache-set",
    "thread.claude-cache-response-requested",
    "thread.session-stop-requested",
    "thread.turn-interrupt-requested",
    "thread.async-user-input-answered",
    "thread.proposed-plan-upserted",
    "thread.activity-appended",
    "thread.turn-diff-completed",
    "thread.reverted",
    "thread.conversation-rolled-back",
    "thread.session-set",
    "thread.meta-updated",
    "thread.pinned-message-added",
    "thread.pinned-message-removed",
    "thread.pinned-message-done-set",
    "thread.pinned-message-label-set",
    "thread.archived",
    "thread.unarchived",
    "thread.sidechat-activity-recorded",
    "thread.sidechat-expired",
];

fn err(msg: impl Into<String>) -> WsErr {
    WsErr(msg.into(), Some("ORCHESTRATION"))
}

pub fn handles(tag: &str) -> bool {
    matches!(
        tag,
        "orchestration.replayEvents"
            | "orchestration.getTurnDiff"
            | "orchestration.getFullThreadDiff"
            | "orchestration.listProviderDeliveryBlockers"
            | "orchestration.unsubscribeShell"
            | "orchestration.unsubscribeThread"
            | "server.readThreadDiagnostics"
            | "orchestration.getInlineVisual"
    )
}

pub fn handle(tag: &str, payload: &Value) -> Result<Value, WsErr> {
    match tag {
        "orchestration.replayEvents" => replay_events(payload),
        "orchestration.getTurnDiff" => turn_diff(payload, false),
        "orchestration.getFullThreadDiff" => turn_diff(payload, true),
        "orchestration.listProviderDeliveryBlockers" => delivery_blockers(payload),
        // Streams are ended by the client interrupting the subscribe request;
        // the unsubscribe calls only release bookkeeping upstream.
        "orchestration.unsubscribeShell" | "orchestration.unsubscribeThread" => Ok(Value::Null),
        "server.readThreadDiagnostics" => thread_diagnostics(payload),
        "orchestration.getInlineVisual" => inline_visual(payload),
        _ => Err(err("unhandled orchestration read tag")),
    }
}

/// Thread-stream events after `after_seq`: (sequence, wire event) pairs,
/// for `subscribeThread` polling. New state copy per call.
pub(crate) fn thread_events_after(
    thread_id: &str,
    after_seq: i64,
) -> Result<Vec<(i64, Value)>, WsErr> {
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    events_after(&copy.conn, Some(thread_id), after_seq)
}

/// All-domain events after `after_seq`, for `subscribeDomainEvents` polling.
pub(crate) fn domain_events_after(after_seq: i64) -> Result<Vec<(i64, Value)>, WsErr> {
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    events_after(&copy.conn, None, after_seq)
}

fn events_after(
    conn: &rusqlite::Connection,
    thread_id: Option<&str>,
    after_seq: i64,
) -> Result<Vec<(i64, Value)>, WsErr> {
    let cols = "sequence, event_id, aggregate_kind, stream_id, event_type, \
                occurred_at, command_id, causation_event_id, correlation_id, \
                payload_json, metadata_json";
    let (sql, args): (String, Vec<String>) = if let Some(tid) = thread_id {
        (
            format!(
                "SELECT {cols} FROM orchestration_events \
                 WHERE sequence > ?1 AND aggregate_kind = 'thread' AND stream_id = ?2 \
                 ORDER BY sequence"
            ),
            vec![after_seq.to_string(), tid.to_string()],
        )
    } else {
        (
            format!(
                "SELECT {cols} FROM orchestration_events WHERE sequence > ?1 ORDER BY sequence"
            ),
            vec![after_seq.to_string()],
        )
    };
    let mut stmt = conn.prepare(&sql).map_err(|e| err(e.to_string()))?;
    let mut rows = stmt
        .query(rusqlite::params_from_iter(args.iter()))
        .map_err(|e| err(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| err(e.to_string()))? {
        let seq = row.get::<_, i64>(0).unwrap_or(0);
        let event_type = row.get::<_, String>(4).unwrap_or_default();
        if thread_id.is_some() && !THREAD_DETAIL_EVENT_TYPES.contains(&event_type.as_str()) {
            continue;
        }
        out.push((
            seq,
            event_row(
                seq,
                row.get::<_, String>(1).unwrap_or_default(),
                row.get::<_, String>(2).unwrap_or_default(),
                row.get::<_, String>(3).unwrap_or_default(),
                event_type,
                row.get::<_, String>(5).unwrap_or_default(),
                row.get::<_, Option<String>>(6).unwrap_or(None),
                row.get::<_, Option<String>>(7).unwrap_or(None),
                row.get::<_, Option<String>>(8).unwrap_or(None),
                row.get::<_, String>(9).unwrap_or_default(),
                row.get::<_, String>(10).unwrap_or_default(),
            ),
        ));
    }
    Ok(out)
}

fn str_opt<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(|x| x.as_str())
}

fn i64_arg(v: &Value, k: &str) -> Result<i64, WsErr> {
    v.get(k)
        .and_then(|x| x.as_i64())
        .ok_or_else(|| err(format!("{k} is required")))
}

/// One `orchestration_events` row as an OrchestrationEvent wire object.
fn event_row(
    sequence: i64,
    event_id: String,
    aggregate_kind: String,
    stream_id: String,
    event_type: String,
    occurred_at: String,
    command_id: Option<String>,
    causation_event_id: Option<String>,
    correlation_id: Option<String>,
    payload_json: String,
    metadata_json: String,
) -> Value {
    json!({
        "sequence": sequence,
        "eventId": event_id,
        "aggregateKind": aggregate_kind,
        "aggregateId": stream_id,
        "occurredAt": occurred_at,
        "commandId": command_id,
        "causationEventId": causation_event_id,
        "correlationId": correlation_id,
        "metadata": crate::orchestration_engine::wire_metadata_json(&metadata_json),
        "type": event_type,
        "payload": normalized_payload(&event_type, &payload_json, &metadata_json),
    })
}

fn normalized_payload(event_type: &str, payload_json: &str, metadata_json: &str) -> Value {
    let parsed = serde_json::from_str::<Value>(payload_json).unwrap_or(Value::Null);
    let mut p = crate::orchestration_engine::payload_after_persisted_upcast(
        event_type,
        &parsed,
        metadata_json,
    );
    // Defense-in-depth for pre-hardening durable rows: replay must never hand
    // provider launch credentials back to renderers, exactly like upstream's
    // sanitizeOrchestrationEventProviderOptions.
    if matches!(
        event_type,
        "thread.turn-queued"
            | "thread.turn-start-requested"
            | "thread.message-edit-resend-requested"
    ) && p.get("providerOptions").is_some()
    {
        let sanitized =
            crate::orchestration_engine::sanitize_provider_options(&p["providerOptions"]);
        p["providerOptions"] = sanitized;
    }
    // Legacy gateway rows predate the contract literal set
    // (user|automation|agent); normalize so the wire decodes.
    if p.get("dispatchOrigin").and_then(Value::as_str) == Some("agentGateway") {
        p["dispatchOrigin"] = json!("agent");
    }
    p
}

/// `orchestration.replayEvents`: events after a cursor, optionally scoped to
/// one thread's stream.
fn replay_events(payload: &Value) -> Result<Value, WsErr> {
    let after = i64_arg(payload, "fromSequenceExclusive")?;
    let thread_id = str_opt(payload, "threadId");
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    let conn = &copy.conn;
    Ok(Value::Array(
        events_after(conn, thread_id, after)?
            .into_iter()
            .map(|(_, e)| e)
            .collect(),
    ))
}

fn ignore_whitespace(payload: &Value) -> bool {
    // Upstream `CheckpointDiffQuery` defaults an omitted flag to true.
    payload
        .get("ignoreWhitespace")
        .and_then(|v| v.as_bool())
        .unwrap_or(true)
}

fn live_from_checkpoint_ref(
    conn: &rusqlite::Connection,
    cwds: &[std::path::PathBuf],
    thread_id: &str,
    from_turn: i64,
    to_turn: i64,
) -> String {
    let fallback = crate::checkpointing::checkpoint_ref_for_turn(thread_id, from_turn);
    if to_turn != from_turn + 1 {
        return fallback;
    }
    let turn_id: Option<String> = conn
        .query_row(
            "SELECT turn_id FROM projection_turns \
             WHERE thread_id = ?1 AND checkpoint_turn_count = ?2 \
             ORDER BY rowid DESC LIMIT 1",
            params![thread_id, to_turn],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten();
    let Some(turn_id) = turn_id else {
        return fallback;
    };
    let turn_start_ref = crate::checkpointing::ref_for_turn_start(thread_id, &turn_id);
    if cwds.iter().any(|cwd| {
        crate::checkpointing::checkpoint_ref_exists(cwd, &turn_start_ref)
    }) {
        turn_start_ref
    } else {
        fallback
    }
}

fn push_diff_candidate(candidates: &mut Vec<std::path::PathBuf>, value: Option<String>) {
    let Some(value) = value else {
        return;
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return;
    }
    let path = std::path::PathBuf::from(trimmed);
    if !candidates.iter().any(|existing| existing == &path) {
        candidates.push(path);
    }
}

/// Checkpoint refs live in the repository's shared ref namespace. When an
/// archived linked worktree has been removed, the main project checkout can
/// still read those refs even though the thread's stored cwd no longer exists.
fn diff_cwd_candidates(
    conn: &rusqlite::Connection,
    thread_id: &str,
    resolved_cwd: &str,
) -> Vec<std::path::PathBuf> {
    let mut candidates = Vec::new();
    push_diff_candidate(&mut candidates, Some(resolved_cwd.to_string()));
    let project_root: Option<String> = conn
        .query_row(
            "SELECT p.workspace_root FROM projection_threads t \
             LEFT JOIN projection_projects p ON p.project_id = t.project_id \
             WHERE t.thread_id = ?1",
            params![thread_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten();
    push_diff_candidate(&mut candidates, project_root);
    candidates
}

fn live_diff_from_candidates(
    candidates: &[std::path::PathBuf],
    from_ref: &str,
    to_ref: &str,
    ignore_whitespace: bool,
) -> Option<String> {
    candidates.iter().find_map(|cwd| {
        crate::checkpointing::diff_refs_with_options(cwd, from_ref, to_ref, ignore_whitespace)
    })
}

fn stored_diff_blob(
    conn: &rusqlite::Connection,
    thread_id: &str,
    from_turn: i64,
    to_turn: i64,
) -> Option<String> {
    conn.query_row(
        "SELECT diff FROM checkpoint_diff_blobs \
         WHERE thread_id = ?1 AND from_turn_count = ?2 AND to_turn_count = ?3",
        params![thread_id, from_turn, to_turn],
        |r| r.get(0),
    )
    .ok()
}


fn live_read_refs_for_placeholder(
    thread_id: &str,
    from_turn: i64,
    to_turn: i64,
    checkpoint: &Option<(String, Option<String>, Option<String>)>,
) -> Option<(String, String)> {
    let (turn_id, checkpoint_ref, status) = checkpoint.as_ref()?;
    if status.as_deref() != Some("missing") || to_turn != from_turn + 1 {
        return None;
    }
    let revision = checkpoint_ref.as_deref()?.strip_prefix("provider-diff:")?;
    Some((
        crate::checkpointing::ref_for_turn_start(thread_id, turn_id),
        crate::checkpointing::ref_for_turn_live(thread_id, turn_id, revision),
    ))
}

/// `orchestration.getTurnDiff` / `getFullThreadDiff`: prefer upstream-style
/// live recomputation from immutable checkpoint refs. If the thread checkout
/// was archived away, fall back through the project checkout and finally to
/// the capture-time blob so archived transcripts remain readable.
fn turn_diff(payload: &Value, full: bool) -> Result<Value, WsErr> {
    let thread_id = str_opt(payload, "threadId").unwrap_or_default().to_string();
    if thread_id.is_empty() {
        return Err(err("threadId is required"));
    }
    let to_turn = i64_arg(payload, "toTurnCount")?;
    let from_turn = if full {
        0
    } else {
        i64_arg(payload, "fromTurnCount")?
    };
    if from_turn > to_turn {
        return Err(err(
            "fromTurnCount must be less than or equal to toTurnCount",
        ));
    }
    if from_turn == to_turn {
        return Ok(json!({
            "threadId": thread_id,
            "fromTurnCount": from_turn,
            "toTurnCount": to_turn,
            "diff": "",
        }));
    }
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    let conn = &copy.conn;
    let max_turn: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(checkpoint_turn_count), 0) FROM projection_turns WHERE thread_id = ?1",
            params![thread_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if max_turn == 0 {
        return Err(err(format!("Thread '{thread_id}' not found.")));
    }
    if to_turn > max_turn {
        return Err(err(format!(
            "Turn diff range exceeds current turn count: requested {to_turn}, current {max_turn}."
        )));
    }
    let cwd = crate::orchestration_engine::resolve_thread_workspace_cwd(conn, &thread_id);
    let Some(cwd) = cwd else {
        return Err(err(format!(
            "Workspace path missing for thread '{thread_id}' when computing turn diff."
        )));
    };
    let candidates = diff_cwd_candidates(conn, &thread_id, &cwd);
    let to_checkpoint: Option<(String, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT turn_id, checkpoint_ref, checkpoint_status FROM projection_turns \
             WHERE thread_id = ?1 AND checkpoint_turn_count = ?2 \
             ORDER BY rowid DESC LIMIT 1",
            params![thread_id, to_turn],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .ok();
    let live_refs = live_read_refs_for_placeholder(&thread_id, from_turn, to_turn, &to_checkpoint);
    let (from_ref, to_ref) = if let Some((from_ref, to_ref)) = live_refs {
        (from_ref, to_ref)
    } else {
        (
            live_from_checkpoint_ref(conn, &candidates, &thread_id, from_turn, to_turn),
            crate::checkpointing::checkpoint_ref_for_turn(&thread_id, to_turn),
        )
    };
    let ignore_ws = ignore_whitespace(payload);
    let diff = live_diff_from_candidates(&candidates, &from_ref, &to_ref, ignore_ws).or_else(|| {
        stored_diff_blob(conn, &thread_id, from_turn, to_turn)
            .and_then(|stored| crate::checkpointing::decode_diff_blob(&stored, ignore_ws))
    });
    let Some(diff) = diff else {
        return Err(err(format!(
            "Checkpoint ref is unavailable for turns {from_turn}..{to_turn}."
        )));
    };
    Ok(json!({
        "threadId": thread_id,
        "fromTurnCount": from_turn,
        "toTurnCount": to_turn,
        "diff": diff,
    }))
}

/// `orchestration.listProviderDeliveryBlockers`: deliveries stuck dead or
/// uncertain, joined with their event identity and latest reconciliation.
fn delivery_blockers(payload: &Value) -> Result<Value, WsErr> {
    let thread_id = str_opt(payload, "threadId");
    let limit = payload
        .get("limit")
        .and_then(|v| v.as_i64())
        .unwrap_or(50)
        .clamp(1, 500);
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    let conn = &copy.conn;
    let mut sql = String::from(
        "SELECT d.consumer_name, d.event_sequence, d.thread_id, d.state, \
                d.attempt_count, d.last_error, d.updated_at, \
                e.event_id, e.event_type, e.occurred_at, \
                r.outcome, r.reconciled_at, r.reconciled_by, r.note \
         FROM orchestration_event_deliveries d \
         JOIN orchestration_events e ON e.sequence = d.event_sequence \
         LEFT JOIN provider_delivery_reconciliations r \
           ON r.consumer_name = d.consumer_name AND r.event_sequence = d.event_sequence \
          AND r.reconciled_at = ( \
            SELECT MAX(reconciled_at) FROM provider_delivery_reconciliations \
            WHERE consumer_name = d.consumer_name AND event_sequence = d.event_sequence \
          ) \
         WHERE d.state IN ('dead','uncertain')",
    );
    let mut args: Vec<String> = Vec::new();
    if let Some(tid) = thread_id {
        args.push(tid.to_string());
        sql.push_str(&format!(" AND d.thread_id = ?{}", args.len()));
    }
    args.push(limit.to_string());
    sql.push_str(&format!(" ORDER BY d.event_sequence LIMIT ?{}", args.len()));
    let mut stmt = conn.prepare(&sql).map_err(|e| err(e.to_string()))?;
    let mut rows = stmt
        .query(rusqlite::params_from_iter(args.iter()))
        .map_err(|e| err(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| err(e.to_string()))? {
        out.push(json!({
            "consumerName": row.get::<_, String>(0).unwrap_or_default(),
            "eventSequence": row.get::<_, i64>(1).unwrap_or(0),
            "eventId": row.get::<_, String>(7).unwrap_or_default(),
            "eventType": row.get::<_, String>(8).unwrap_or_default(),
            "occurredAt": row.get::<_, String>(9).unwrap_or_default(),
            "threadId": row.get::<_, String>(2).unwrap_or_default(),
            "state": row.get::<_, String>(3).unwrap_or_default(),
            "attemptCount": row.get::<_, i64>(4).unwrap_or(0),
            "lastError": row.get::<_, Option<String>>(5).unwrap_or(None),
            "updatedAt": row.get::<_, String>(6).unwrap_or_default(),
            "lastReconciliationOutcome": row.get::<_, Option<String>>(10).unwrap_or(None),
            "lastReconciledAt": row.get::<_, Option<String>>(11).unwrap_or(None),
            "lastReconciledBy": row.get::<_, Option<String>>(12).unwrap_or(None),
            "lastReconciliationNote": row.get::<_, Option<String>>(13).unwrap_or(None),
        }));
    }
    Ok(Value::Array(out))
}

/// `server.readThreadDiagnostics`: backward-paged rows from
/// `orchestration_events` (source "events") or `provider_runtime_events`
/// (source "runtime") for one thread. The cursor is the exclusive sequence
/// bound below which the next page is read, encoded as a decimal string.
fn thread_diagnostics(payload: &Value) -> Result<Value, WsErr> {
    let source = str_opt(payload, "source").unwrap_or("events").to_string();
    let thread_id = str_opt(payload, "threadId")
        .ok_or_else(|| err("threadId is required"))?
        .to_string();
    let limit = i64_arg(payload, "limit").unwrap_or(200).clamp(1, 200);
    let cursor: Option<i64> = str_opt(payload, "cursor").and_then(|c| c.parse().ok());
    let event_types: Vec<String> = payload
        .get("eventTypes")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let turn_id = str_opt(payload, "turnId");
    let payload_mode = str_opt(payload, "payloadMode")
        .unwrap_or("summary")
        .to_string();
    let include_details = payload
        .get("includeDetails")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let Some(copy) = open_state_copy() else {
        return Err(err("state.sqlite is unavailable"));
    };
    let conn = &copy.conn;

    if source == "runtime" {
        let mut where_ = vec!["thread_id = ?1".to_string()];
        let mut args: Vec<String> = vec![thread_id.clone()];
        if let Some(t) = turn_id {
            args.push(t.to_string());
            where_.push(format!("turn_id = ?{}", args.len()));
        }
        if !event_types.is_empty() {
            let start = args.len() + 1;
            args.extend(event_types.iter().cloned());
            where_.push(format!(
                "event_type IN ({})",
                (start..=args.len())
                    .map(|i| format!("?{i}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ));
        }
        if let Some(c) = cursor {
            args.push(c.to_string());
            where_.push(format!("sequence < ?{}", args.len()));
        }
        args.push(limit.to_string());
        let sql = format!(
            "SELECT sequence, event_json FROM provider_runtime_events WHERE {} \
             ORDER BY sequence DESC LIMIT ?{}",
            where_.join(" AND "),
            args.len()
        );
        let mut stmt = conn.prepare(&sql).map_err(|e| err(e.to_string()))?;
        let mut rows = stmt
            .query(rusqlite::params_from_iter(args.iter()))
            .map_err(|e| err(e.to_string()))?;
        let mut page: Vec<(i64, Value)> = Vec::new();
        while let Some(row) = rows.next().map_err(|e| err(e.to_string()))? {
            let seq = row.get::<_, i64>(0).unwrap_or(0);
            let ev = row
                .get::<_, String>(1)
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or(Value::Null);
            page.push((seq, ev));
        }
        page.reverse();
        let oldest = page.first().map(|(s, _)| *s).unwrap_or(0);
        let has_older = oldest > 0
            && conn
                .query_row(
                    "SELECT COUNT(*) FROM provider_runtime_events WHERE thread_id=?1 AND sequence<?2",
                    params![thread_id, oldest],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap_or(0)
                > 0;
        let high_water = conn
            .query_row(
                "SELECT COALESCE(MAX(sequence),0) FROM provider_runtime_events WHERE thread_id=?1",
                params![thread_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0);
        let retained = conn
            .query_row(
                "SELECT COUNT(*) FROM provider_runtime_events WHERE thread_id=?1",
                params![thread_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0);
        let oldest_retained = conn
            .query_row(
                "SELECT MIN(sequence) FROM provider_runtime_events WHERE thread_id=?1",
                params![thread_id],
                |r| r.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None);
        let mut result = json!({
            "threadId": thread_id,
            "events": page.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>(),
            "coverage": {
                "source": "provider_runtime_events",
                "highWaterSequence": high_water,
                "oldestRetainedSequence": oldest_retained,
                "retainedForThread": retained,
                "globalAcceptedEventCap": 200000,
                "sourceComplete": false,
                "pageHasOlder": has_older,
            },
            "requestedLimit": limit,
            "appliedLimit": limit,
        });
        if has_older {
            result["nextCursor"] = json!(oldest.to_string());
        }
        return Ok(result);
    }

    // source "events": orchestration_events for the thread stream.
    let mut where_ = vec![
        "aggregate_kind = 'thread'".to_string(),
        "stream_id = ?1".to_string(),
    ];
    let mut args: Vec<String> = vec![thread_id.clone()];
    if !event_types.is_empty() {
        let start = args.len() + 1;
        args.extend(event_types.iter().cloned());
        where_.push(format!(
            "event_type IN ({})",
            (start..=args.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(c) = cursor {
        args.push(c.to_string());
        where_.push(format!("sequence < ?{}", args.len()));
    }
    args.push(limit.to_string());
    let sql = format!(
        "SELECT sequence, event_id, aggregate_kind, stream_id, event_type, occurred_at, \
                command_id, causation_event_id, correlation_id, payload_json, metadata_json \
         FROM orchestration_events WHERE {} ORDER BY sequence DESC LIMIT ?{}",
        where_.join(" AND "),
        args.len()
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| err(e.to_string()))?;
    let mut rows = stmt
        .query(rusqlite::params_from_iter(args.iter()))
        .map_err(|e| err(e.to_string()))?;
    let mut page: Vec<(i64, Value)> = Vec::new();
    while let Some(row) = rows.next().map_err(|e| err(e.to_string()))? {
        let seq = row.get::<_, i64>(0).unwrap_or(0);
        let mut payload_json = row.get::<_, String>(9).unwrap_or_default();
        let mut metadata_json = row.get::<_, String>(10).unwrap_or_default();
        if payload_mode == "none" {
            payload_json = "null".into();
            metadata_json = "{}".into();
        } else if payload_mode == "summary" {
            if payload_json.chars().count() > 512 {
                payload_json = serde_json::to_string(&json!({
                    "_truncated": payload_json.chars().take(512).collect::<String>()
                }))
                .unwrap_or_default();
            }
            if !include_details {
                metadata_json = "{}".into();
            }
        } else if !include_details {
            metadata_json = "{}".into();
        }
        page.push((
            seq,
            event_row(
                seq,
                row.get::<_, String>(1).unwrap_or_default(),
                row.get::<_, String>(2).unwrap_or_default(),
                row.get::<_, String>(3).unwrap_or_default(),
                row.get::<_, String>(4).unwrap_or_default(),
                row.get::<_, String>(5).unwrap_or_default(),
                row.get::<_, Option<String>>(6).unwrap_or(None),
                row.get::<_, Option<String>>(7).unwrap_or(None),
                row.get::<_, Option<String>>(8).unwrap_or(None),
                payload_json,
                metadata_json,
            ),
        ));
    }
    page.reverse();
    let oldest = page.first().map(|(s, _)| *s).unwrap_or(0);
    let has_older = oldest > 0
        && conn
            .query_row(
                "SELECT COUNT(*) FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=?1 AND sequence<?2",
                params![thread_id, oldest],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            > 0;
    let high_water = conn
        .query_row(
            "SELECT COALESCE(MAX(sequence),0) FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=?1",
            params![thread_id],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0);
    let mut result = json!({
        "threadId": thread_id,
        "events": page.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>(),
        "coverage": {
            "source": "orchestration_events",
            "highWaterSequence": high_water,
            "durableSourceComplete": true,
            "pageHasOlder": has_older,
        },
        "requestedLimit": limit,
        "appliedLimit": limit,
    });
    if has_older {
        result["nextCursor"] = json!(oldest.to_string());
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// orchestration.getInlineVisual — reads
// `<state>/attachments/visuals/sha256(threadId).hex/<visualId>.html`.
// ---------------------------------------------------------------------------

fn inline_visual(payload: &Value) -> Result<Value, WsErr> {
    let thread_id = str_opt(payload, "threadId").ok_or_else(|| err("threadId is required"))?;
    let visual_id = str_opt(payload, "visualId").ok_or_else(|| err("visualId is required"))?;
    // InlineVisualId: ^vis_[0-9a-f]{32}$
    let valid_id = visual_id.len() == 36
        && visual_id.starts_with("vis_")
        && visual_id[4..]
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase());
    if !valid_id {
        return Err(err("This visual is no longer available."));
    }
    use sha2::Digest;
    let mut hasher = sha2::Sha256::new();
    hasher.update(thread_id.as_bytes());
    let digest = format!("{:x}", hasher.finalize());
    let path = std::path::PathBuf::from(crate::todo::state_dir())
        .join("attachments/visuals")
        .join(digest)
        .join(format!("{visual_id}.html"));
    let meta = match std::fs::metadata(&path) {
        Ok(m) if m.is_file() => m,
        _ => return Err(err("This visual is no longer available.")),
    };
    if meta.len() > 256 * 1024 {
        return Err(err("This visual is no longer available."));
    }
    let html =
        std::fs::read_to_string(&path).map_err(|_| err("This visual is no longer available."))?;
    Ok(json!({"visualId": visual_id, "html": html}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE orchestration_events (
                sequence INTEGER PRIMARY KEY,
                event_id TEXT,
                aggregate_kind TEXT,
                stream_id TEXT,
                event_type TEXT,
                occurred_at TEXT,
                command_id TEXT,
                causation_event_id TEXT,
                correlation_id TEXT,
                payload_json TEXT,
                metadata_json TEXT
            );",
        )
        .unwrap();
        conn
    }

    fn insert_event(conn: &rusqlite::Connection, sequence: i64, event_type: &str, payload: &str) {
        conn.execute(
            "INSERT INTO orchestration_events (sequence, event_id, aggregate_kind, stream_id, event_type, occurred_at, command_id, causation_event_id, correlation_id, payload_json, metadata_json)
             VALUES (?1, 'event', 'thread', 'thread-1', ?2, '2026-01-01T00:00:00.000Z', NULL, NULL, NULL, ?3, '{}')",
            params![sequence, event_type, payload],
        )
        .unwrap();
    }

    #[test]
    fn ignore_whitespace_defaults_true_like_upstream() {
        assert!(ignore_whitespace(&json!({})));
        assert!(ignore_whitespace(&json!({"ignoreWhitespace": true})));
        assert!(!ignore_whitespace(&json!({"ignoreWhitespace": false})));
    }

    #[test]
    fn live_diff_falls_back_to_project_checkout_when_thread_worktree_is_missing() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "synara-diff-candidate-test-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-q"]);
        git(&["config", "user.email", "test@test"]);
        git(&["config", "user.name", "Test"]);
        std::fs::write(dir.join("a.txt"), "one").unwrap();
        git(&["add", "a.txt"]);
        git(&["commit", "-q", "-m", "one"]);
        let first = git(&["rev-parse", "HEAD"]);
        std::fs::write(dir.join("a.txt"), "two").unwrap();
        git(&["add", "a.txt"]);
        git(&["commit", "-q", "-m", "two"]);
        let second = git(&["rev-parse", "HEAD"]);
        let from_ref = crate::checkpointing::checkpoint_ref_for_turn("thread", 0);
        let to_ref = crate::checkpointing::checkpoint_ref_for_turn("thread", 1);
        git(&["update-ref", &from_ref, &first]);
        git(&["update-ref", &to_ref, &second]);

        let missing = dir.join("removed-worktree");
        let diff = live_diff_from_candidates(
            &[missing, dir.clone()],
            &from_ref,
            &to_ref,
            false,
        )
        .expect("project checkout reads shared refs");
        assert!(diff.contains("-one"));
        assert!(diff.contains("+two"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn adjacent_turn_diff_prefers_existing_turn_start_baseline() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "synara-diff-ref-test-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        for args in [
            vec!["init", "-q"],
            vec!["config", "user.email", "test@test"],
            vec!["config", "user.name", "Test"],
        ] {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
        }
        std::fs::write(dir.join("a.txt"), "one").unwrap();
        let add = std::process::Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["add", "."])
            .output()
            .unwrap();
        assert!(add.status.success());
        let commit = std::process::Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["commit", "-q", "-m", "init"])
            .output()
            .unwrap();
        assert!(commit.status.success());
        crate::checkpointing::capture_message_start(&dir, "thread", "message").unwrap();
        assert!(crate::checkpointing::copy_message_start_to_turn_start(
            &dir, "thread", "message", "turn"
        ));

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE projection_turns (
                thread_id TEXT,
                turn_id TEXT,
                checkpoint_turn_count INTEGER
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO projection_turns VALUES ('thread', 'turn', 1)",
            [],
        )
        .unwrap();
        let selected = live_from_checkpoint_ref(&conn, &[dir.clone()], "thread", 0, 1);
        assert!(selected.contains("/turn-start/"), "{selected}");
        let ranged = live_from_checkpoint_ref(&conn, &[dir.clone()], "thread", 0, 2);
        assert!(ranged.contains("/turn/0"), "{ranged}");
        let missing = live_from_checkpoint_ref(&conn, &[dir.clone()], "missing", 0, 1);
        assert!(missing.contains("/turn/0"), "{missing}");
        let _ = std::fs::remove_dir_all(&dir);
    }


    #[test]
    fn live_placeholder_read_refs_are_exact_turn_only() {
        let row = Some((
            "turn".to_string(),
            Some("provider-diff:rev".to_string()),
            Some("missing".to_string()),
        ));
        let (from_ref, to_ref) = live_read_refs_for_placeholder("thread", 0, 1, &row).unwrap();
        assert!(from_ref.contains("/turn-start/"), "{from_ref}");
        assert!(to_ref.contains("/turn-live/"), "{to_ref}");
        assert!(live_read_refs_for_placeholder("thread", 0, 2, &row).is_none());
        let ready = Some((
            "turn".to_string(),
            Some("provider-diff:rev".to_string()),
            Some("ready".to_string()),
        ));
        assert!(live_read_refs_for_placeholder("thread", 0, 1, &ready).is_none());
        let real = Some((
            "turn".to_string(),
            Some("refs/synara/checkpoints/thread/turn/1".to_string()),
            Some("missing".to_string()),
        ));
        assert!(live_read_refs_for_placeholder("thread", 0, 1, &real).is_none());
    }

    #[test]
    fn thread_replay_uses_upstream_detail_event_boundary() {
        let conn = fixture();
        insert_event(
            &conn,
            1,
            "thread.message-sent",
            r#"{"threadId":"thread-1"}"#,
        );
        insert_event(&conn, 2, "thread.turn-queued", r#"{"threadId":"thread-1"}"#);
        insert_event(
            &conn,
            3,
            "thread.turn-start-requested",
            r#"{"threadId":"thread-1"}"#,
        );

        let events = events_after(&conn, Some("thread-1"), 0).unwrap();
        let types: Vec<&str> = events
            .iter()
            .filter_map(|(_, event)| event.get("type").and_then(Value::as_str))
            .collect();
        assert_eq!(
            types,
            vec!["thread.message-sent", "thread.turn-start-requested"]
        );
    }

    #[test]
    fn replay_sanitizes_legacy_provider_credentials() {
        let payload = r#"{
            "threadId":"thread-1",
            "providerOptions":{
                "codex":{"environment":{"OPENAI_API_KEY":"secret"},"model":"gpt"},
                "opencode":{"serverPassword":"secret","baseUrl":"http://localhost"}
            }
        }"#;
        let normalized = normalized_payload("thread.turn-start-requested", payload, "{}");
        assert_eq!(
            normalized["providerOptions"]["codex"]["environment"],
            json!({})
        );
        assert_eq!(
            normalized["providerOptions"]["codex"]["model"],
            json!("gpt")
        );
        assert!(
            normalized["providerOptions"]["opencode"]
                .get("serverPassword")
                .is_none()
        );
        assert_eq!(
            normalized["providerOptions"]["opencode"]["baseUrl"],
            json!("http://localhost")
        );
    }
}
