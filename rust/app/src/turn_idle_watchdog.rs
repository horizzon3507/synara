//! Turn idle watchdog with upstream #2518 semantics.
//!
//! A provider child that stays alive but goes silent never settles its turn,
//! leaving the UI "Working" forever (upstream observed a 15+ hour stuck turn).
//! The watchdog force-abandons a turn that shows no real progress within the
//! budget: the `turnIdleTimeout` setting ("default", minutes as a string, or
//! "off") wins over the per-provider default, which the `SYNARA_*_TURN_IDLE_TIMEOUT_MS`
//! env vars can in turn override, exactly like upstream `turnIdleBudgetMs`.
//! While the turn is legitimately blocked on a human approval or question the
//! clock is paused, and heartbeat-shaped events must not count as progress.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::orchestration_engine::open_state_rw;

#[derive(Clone)]
pub struct TurnIdleWatchdog {
    last_progress: Arc<Mutex<Instant>>,
    stop: Arc<AtomicBool>,
}

impl TurnIdleWatchdog {
    /// Real turn progress resets the idle clock. Heartbeats such as usage or
    /// mode updates must not call this (upstream isAcpTurnProgressEventTag).
    pub fn touch(&self) {
        if let Ok(mut last) = self.last_progress.lock() {
            *last = Instant::now();
        }
    }

    /// Disarm when the turn settles for any reason.
    pub fn disarm(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

impl Drop for TurnIdleWatchdog {
    fn drop(&mut self) {
        self.disarm();
    }
}

/// Put a provider child in its own process group so the watchdog kill reaches
/// a wrapped install's real server, not just the launcher: a non-exec wrapper
/// can otherwise keep the app-server alive holding the stdout pipe open,
/// which leaves the runner's read loop blocked forever even after the
/// launcher itself dies.
pub fn configure_killable(command: &mut std::process::Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
}

static IDLE_TRIPS: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// The idle-timeout message recorded for a thread whose provider child was
/// force-killed, consumed once by the runner unwinding the turn.
pub fn take_idle_trip(thread_id: &str) -> Option<String> {
    IDLE_TRIPS
        .lock()
        .ok()
        .and_then(|mut trips| trips.as_mut().and_then(|m| m.remove(thread_id)))
}

/// Upstream `turnIdleBudgetMs`: the configured choice overrides the provider
/// default; "off" disables the watchdog entirely.
pub fn budget_ms(provider: &str, provider_default_ms: u64) -> u64 {
    let settings = crate::server_settings::current();
    let choice = settings
        .get("turnIdleTimeout")
        .and_then(Value::as_str)
        .unwrap_or("default");
    if choice == "off" {
        return u64::MAX;
    }
    let default_ms = if choice == "default" {
        provider_default_ms
    } else {
        match choice.parse::<u64>() {
            Ok(minutes) if minutes > 0 => minutes.saturating_mul(60_000),
            _ => provider_default_ms,
        }
    };
    if choice != "default" {
        return default_ms;
    }
    // Env override shapes only the provider default, like upstream
    // resolveAcpTurnIdleTimeoutMs.
    let env_var = match provider {
        "codex" => Some("SYNARA_CODEX_TURN_IDLE_TIMEOUT_MS"),
        "omp" => Some("SYNARA_OMP_TURN_IDLE_TIMEOUT_MS"),
        "droid" => Some("SYNARA_DROID_TURN_IDLE_TIMEOUT_MS"),
        _ => None,
    };
    if let Some(var) = env_var {
        if let Ok(raw) = std::env::var(var) {
            if let Ok(parsed) = raw.trim().parse::<u64>() {
                if parsed > 0 {
                    return parsed;
                }
            }
        }
    }
    default_ms
}

fn awaiting_human(thread_id: &str) -> bool {
    let Ok(conn) = open_state_rw() else {
        return false;
    };
    conn.query_row(
        "SELECT COUNT(*) FROM projection_pending_interactions \
         WHERE thread_id = ?1 AND status = 'pending'",
        [thread_id],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| n > 0)
    .unwrap_or(false)
}

/// A turn whose state already settled in the projection must not lose its
/// process to a timeout measured while it was still running: by then the
/// child may already be parked for reuse by the next turn, and killing it
/// would destroy healthy in-flight work. A missing row means the turn never
/// materialized, so it cannot have settled.
fn turn_already_settled(turn_id: &str) -> bool {
    let Ok(conn) = open_state_rw() else {
        return false;
    };
    conn.query_row(
        "SELECT state FROM projection_turns WHERE turn_id = ?1",
        [turn_id],
        |r| r.get::<_, String>(0),
    )
    .map(|state| matches!(state.as_str(), "completed" | "error" | "interrupted"))
    .unwrap_or(false)
}

/// Arm a watchdog for a running provider turn. `child_pid` is force-killed on
/// timeout so the runner's read loop unwinds; the runner observes the trip
/// through `take_idle_trip` and reports the upstream abandon message.
pub fn arm(thread_id: &str, turn_id: &str, provider: &str, budget_ms: u64, child_pid: u32) -> TurnIdleWatchdog {
    let last_progress = Arc::new(Mutex::new(Instant::now()));
    let stop = Arc::new(AtomicBool::new(false));
    if budget_ms == u64::MAX {
        return TurnIdleWatchdog {
            last_progress,
            stop,
        };
    }
    {
        let mut guard = IDLE_TRIPS.lock().unwrap();
        guard.get_or_insert_with(HashMap::new).remove(thread_id);
    }
    let tid = thread_id.to_string();
    let tid_turn = turn_id.to_string();
    let provider_name = provider.to_string();
    let watcher_last = last_progress.clone();
    let watcher_stop = stop.clone();
    // Tick often enough that short budgets (tests, aggressive user settings)
    // trip close to their deadline without busy-waking long-running turns.
    let tick = Duration::from_millis((budget_ms / 10).clamp(1_000, 10_000));
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(tick);
            if watcher_stop.load(Ordering::SeqCst) {
                return;
            }
            if awaiting_human(&tid) {
                // Blocked on a human, not hung: keep the clock fresh so the
                // turn cannot trip the watchdog the instant it resumes.
                if let Ok(mut last) = watcher_last.lock() {
                    *last = Instant::now();
                }
                continue;
            }
            let idle_ms = watcher_last
                .lock()
                .map(|last| last.elapsed().as_millis() as u64)
                .unwrap_or(0);
            if idle_ms >= budget_ms {
                // The clock was sampled while the turn was still running, but
                // settling disarms asynchronously: re-check right before the
                // kill so a just-finished turn does not lose a process that
                // may already be parked for reuse by the next one.
                if watcher_stop.load(Ordering::SeqCst) || turn_already_settled(&tid_turn) {
                    return;
                }
                let idle_seconds = idle_ms / 1000;
                let message = format!(
                    "{provider_name} stopped responding (no activity for {idle_seconds}s); the turn was aborted."
                );
                eprintln!(
                    "turn idle watchdog tripped for {tid}/{tid_turn} after {idle_seconds}s"
                );
                if let Ok(mut guard) = IDLE_TRIPS.lock() {
                    guard
                        .get_or_insert_with(HashMap::new)
                        .insert(tid.clone(), message);
                }
                #[cfg(unix)]
                unsafe {
                    // Provider children are spawned as process-group leaders
                    // (configure_killable): hit the whole group so a non-exec
                    // wrapper cannot keep the real server alive holding the
                    // stdout pipe open, plus the direct pid for children
                    // spawned without a group. Both are gated on the child
                    // still existing (a zombie counts: its group members may
                    // be alive) so a reaped-and-recycled pid is never hit.
                    if libc::kill(child_pid as i32, 0) == 0 {
                        libc::kill(-(child_pid as i32), libc::SIGKILL);
                        libc::kill(child_pid as i32, libc::SIGKILL);
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = std::process::Command::new("taskkill")
                        .args(["/PID", &child_pid.to_string(), "/F", "/T"])
                        .output();
                }
                return;
            }
        }
    });
    TurnIdleWatchdog {
        last_progress,
        stop,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_choice_uses_provider_default() {
        // With no setting stored, the budget is the provider default.
        assert_eq!(budget_ms("codex", 900_000), 900_000);
        assert_eq!(budget_ms("droid", 600_000), 600_000);
    }
}
