//! `server.subscribeLifecycle` and `server.subscribeKeepAwake` — the server
//! lifecycle event stream (welcome → ready, then maintenance events which this
//! native server does not emit because it runs no retention task) and the
//! keep-awake state stream driven by the `keepAwakeMode` setting.

use serde_json::{Value, json};
use std::path::{Path, PathBuf};

use crate::server_local_servers::iso_now;

/// Canonicalize the longest existing prefix of `path` and re-append the rest,
/// mirroring `realpathNearestExisting` in apps/server/src/config.ts.
fn realpath_nearest_existing(path: &Path) -> PathBuf {
    let mut existing = path.to_path_buf();
    let mut suffix: Vec<String> = Vec::new();
    loop {
        if existing.exists() {
            break;
        }
        match existing.file_name() {
            Some(name) => {
                suffix.push(name.to_string_lossy().into_owned());
                existing.pop();
            }
            None => break,
        }
    }
    let resolved = std::fs::canonicalize(&existing).unwrap_or(existing);
    suffix
        .iter()
        .rev()
        .fold(resolved, |acc, part| acc.join(part))
}

fn join3(a: &Path, b: &str, c: &str) -> PathBuf {
    a.join(b).join(c)
}

/// `ServerLifecycleWelcomePayload`: cwd, the user's home directory and the
/// canonical chat/studio/groups workspace roots derived from it.
pub fn welcome_payload() -> Value {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let cwd = realpath_nearest_existing(&cwd);
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    let home_dir = realpath_nearest_existing(Path::new(&home));
    let chat = realpath_nearest_existing(&join3(&home_dir, "Documents", "Synara"));
    let studio = realpath_nearest_existing(&chat.join("Studio"));
    let groups = realpath_nearest_existing(&chat.join("Groups"));
    let project_name = cwd
        .components()
        .next_back()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .unwrap_or_else(|| cwd.to_string_lossy().into_owned());
    json!({
        "cwd": cwd.to_string_lossy(),
        "homeDir": home_dir.to_string_lossy(),
        "chatWorkspaceRoot": chat.to_string_lossy(),
        "studioWorkspaceRoot": studio.to_string_lossy(),
        "groupsWorkspaceRoot": groups.to_string_lossy(),
        "projectName": project_name,
    })
}

/// `ServerLifecycleStreamEvent` for the initial snapshot: welcome, then ready.
/// Retention `maintenance` events never occur natively.
pub fn snapshot_events() -> Vec<Value> {
    vec![
        json!({"type": "welcome", "payload": welcome_payload()}),
        json!({"type": "ready", "payload": {"at": iso_now()}}),
    ]
}

/// `server.getConfig` — static paths, merged keybindings config (+ issues),
/// editors resolvable on this host, and provider statuses ([] until the
/// provider matrix is ported).
pub fn get_config() -> Value {
    let w = welcome_payload();
    let state = std::path::PathBuf::from(crate::todo::state_dir());
    let base = state.parent().unwrap_or(state.as_path()).to_path_buf();
    let kb = crate::server_keybindings::config_state();
    json!({
        "cwd": w.get("cwd").cloned().unwrap_or(Value::Null),
        "homeDir": w.get("homeDir").cloned().unwrap_or(Value::Null),
        "chatWorkspaceRoot": w.get("chatWorkspaceRoot").cloned().unwrap_or(Value::Null),
        "studioWorkspaceRoot": w.get("studioWorkspaceRoot").cloned().unwrap_or(Value::Null),
        "groupsWorkspaceRoot": w.get("groupsWorkspaceRoot").cloned().unwrap_or(Value::Null),
        "worktreesDir": realpath_nearest_existing(&base.join("worktrees")).to_string_lossy(),
        "keybindingsConfigPath": realpath_nearest_existing(&state.join("keybindings.json"))
            .to_string_lossy(),
        "keybindings": kb.get("keybindings").cloned().unwrap_or(Value::Array(vec![])),
        "defaultKeybindings": crate::server_keybindings::default_resolved(),
        "issues": kb.get("issues").cloned().unwrap_or(Value::Array(vec![])),
        "providers": crate::provider_cache::provider_statuses(),
        "availableEditors": crate::shell_editor::available_editors(),
    })
}

enum PowerAssertion {
    Child(std::process::Child),
    #[cfg(target_os = "linux")]
    Session(LinuxPowerAssertion),
}

struct KeepAwakeProcess {
    assertion: Option<PowerAssertion>,
    restarts: u32,
    active: bool,
    error: Option<String>,
    last_desired: bool,
}

impl Default for KeepAwakeProcess {
    fn default() -> Self {
        Self {
            assertion: None,
            restarts: 0,
            active: false,
            error: None,
            last_desired: false,
        }
    }
}

fn keep_awake_process() -> &'static std::sync::Mutex<KeepAwakeProcess> {
    static PROCESS: std::sync::OnceLock<std::sync::Mutex<KeepAwakeProcess>> =
        std::sync::OnceLock::new();
    PROCESS.get_or_init(|| std::sync::Mutex::new(KeepAwakeProcess::default()))
}

fn executable_available(name: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|dir| dir.join(name).is_file())
    })
}

#[cfg(target_os = "linux")]
struct LinuxPowerAssertion {
    connection: zbus::blocking::Connection,
    service: &'static str,
    path: &'static str,
    interface: &'static str,
    cookie: u32,
    uninhibit: &'static str,
}

#[cfg(target_os = "linux")]
impl LinuxPowerAssertion {
    fn acquire() -> Result<Self, String> {
        let connection = zbus::blocking::Connection::session()
            .map_err(|error| format!("session bus unavailable: {error}"))?;
        let reason = "Synara is keeping the computer awake";
        let mut errors = Vec::new();

        // Chromium/Electron first use the GNOME session inhibitor because one
        // cookie can block session suspend. Flag 4 is `suspend session`.
        match Self::inhibit_gnome(&connection, reason) {
            Ok(cookie) => {
                return Ok(Self {
                    connection,
                    service: "org.gnome.SessionManager",
                    path: "/org/gnome/SessionManager",
                    interface: "org.gnome.SessionManager",
                    cookie,
                    uninhibit: "Uninhibit",
                });
            }
            Err(error) => errors.push(format!("org.gnome.SessionManager: {error}")),
        }

        // KDE and several smaller desktops expose the freedesktop power
        // management service instead. This is the same fallback Chromium uses
        // for prevent-app-suspension wake locks.
        match Self::inhibit_freedesktop_power(&connection, reason) {
            Ok(cookie) => {
                return Ok(Self {
                    connection,
                    service: "org.freedesktop.PowerManagement",
                    path: "/org/freedesktop/PowerManagement/Inhibit",
                    interface: "org.freedesktop.PowerManagement.Inhibit",
                    cookie,
                    uninhibit: "UnInhibit",
                });
            }
            Err(error) => errors.push(format!("org.freedesktop.PowerManagement: {error}")),
        }

        Err(errors.join("; "))
    }

    fn inhibit_gnome(
        connection: &zbus::blocking::Connection,
        reason: &str,
    ) -> zbus::Result<u32> {
        let proxy = zbus::blocking::Proxy::new(
            connection,
            "org.gnome.SessionManager",
            "/org/gnome/SessionManager",
            "org.gnome.SessionManager",
        )?;
        proxy.call("Inhibit", &("synara", 0u32, reason, 4u32))
    }

    fn inhibit_freedesktop_power(
        connection: &zbus::blocking::Connection,
        reason: &str,
    ) -> zbus::Result<u32> {
        let proxy = zbus::blocking::Proxy::new(
            connection,
            "org.freedesktop.PowerManagement",
            "/org/freedesktop/PowerManagement/Inhibit",
            "org.freedesktop.PowerManagement.Inhibit",
        )?;
        proxy.call("Inhibit", &("synara", reason))
    }
}

#[cfg(target_os = "linux")]
impl Drop for LinuxPowerAssertion {
    fn drop(&mut self) {
        if let Ok(proxy) = zbus::blocking::Proxy::new(
            &self.connection,
            self.service,
            self.path,
            self.interface,
        ) {
            let _: zbus::Result<()> = proxy.call(self.uninhibit, &(self.cookie,));
        }
    }
}

#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Eq, PartialEq)]
struct PowerAssertionCommand {
    program: &'static str,
    args: Vec<String>,
}

fn power_assertion_command(platform: &str) -> Option<PowerAssertionCommand> {
    match platform {
        "macos" => Some(PowerAssertionCommand {
            program: "caffeinate",
            args: vec!["-dims".into(), "-w".into(), std::process::id().to_string()],
        }),
        // Fallback for minimal Linux sessions without GNOME/KDE power
        // services. Keeping a `systemd-inhibit` child alive owns the logind
        // inhibitor fd; when the backend exits or crashes the fd closes and
        // the machine can sleep again.
        "linux" => Some(PowerAssertionCommand {
            program: "systemd-inhibit",
            args: vec![
                "--what=idle:sleep".into(),
                "--who=Synara".into(),
                "--why=Synara is keeping the computer awake".into(),
                "--mode=block".into(),
                "sleep".into(),
                "infinity".into(),
            ],
        }),
        _ => None,
    }
}

fn linux_session_bus_probably_available() -> bool {
    std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some()
        || std::env::var_os("XDG_RUNTIME_DIR").is_some_and(|dir| {
            !dir.is_empty() && Path::new(&dir).join("bus").exists()
        })
        || Path::new(&format!("/run/user/{}/bus", unsafe { libc::getuid() })).exists()
}

fn power_assertion_available() -> bool {
    power_assertion_command(std::env::consts::OS).is_some_and(|command| {
        if command.program == "caffeinate" {
            Path::new("/usr/bin/caffeinate").exists() || executable_available(command.program)
        } else if command.program == "systemd-inhibit" {
            linux_session_bus_probably_available() || executable_available(command.program)
        } else {
            executable_available(command.program)
        }
    })
}

fn active_turn_count() -> usize {
    let db = std::path::PathBuf::from(crate::todo::state_dir()).join("state.sqlite");
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return 0;
    };
    conn.query_row(
        "SELECT COUNT(*) FROM projection_thread_sessions WHERE status = 'running' AND active_turn_id IS NOT NULL",
        [],
        |row| row.get::<_, i64>(0),
    ).ok().filter(|count| *count > 0).unwrap_or(0) as usize
}

fn desired_keep_awake(mode: &str) -> bool {
    mode == "always" || (mode == "agent" && active_turn_count() > 0)
}

fn stop_power_assertion(child: &mut std::process::Child) {
    #[cfg(unix)]
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(800);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(20))
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
            Err(_) => return,
        }
    }
}

fn spawn_power_assertion_command(command: PowerAssertionCommand) -> Result<PowerAssertion, String> {
    let mut process = std::process::Command::new(command.program);
    process
        .args(command.args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(target_os = "linux")]
    if command.program == "systemd-inhibit" {
        use std::os::unix::process::CommandExt;
        unsafe {
            process.pre_exec(|| {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM, 0, 0, 0) == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                }
            });
        }
    }
    process
        .spawn()
        .map(PowerAssertion::Child)
        .map_err(|error| format!("power assertion spawn failed: {error}"))
}

fn acquire_power_assertion() -> Result<PowerAssertion, String> {
    let Some(command) = power_assertion_command(std::env::consts::OS) else {
        return Err("power assertion is unavailable on this platform".into());
    };
    #[cfg(target_os = "linux")]
    if command.program == "systemd-inhibit" {
        match LinuxPowerAssertion::acquire() {
            Ok(assertion) => return Ok(PowerAssertion::Session(assertion)),
            Err(session_error) => {
                if !executable_available(command.program) {
                    return Err(format!("no desktop power inhibition service is available ({session_error})"));
                }
            }
        }
    }
    spawn_power_assertion_command(command)
}

fn assertion_exited(assertion: &mut PowerAssertion) -> Result<bool, String> {
    match assertion {
        PowerAssertion::Child(child) => child
            .try_wait()
            .map(|status| status.is_some())
            .map_err(|error| format!("power assertion wait failed: {error}")),
        #[cfg(target_os = "linux")]
        PowerAssertion::Session(_) => Ok(false),
    }
}

fn stop_power_assertion_instance(assertion: &mut PowerAssertion) {
    if let PowerAssertion::Child(child) = assertion {
        stop_power_assertion(child);
    }
}

fn reconcile_keep_awake() {
    let mode = crate::server_settings::current()
        .get("keepAwakeMode")
        .and_then(Value::as_str)
        .unwrap_or("off")
        .to_string();
    let desired = power_assertion_available() && desired_keep_awake(&mode);
    let mut process = match keep_awake_process().lock() {
        Ok(process) => process,
        Err(_) => return,
    };

    if desired && !process.last_desired {
        process.restarts = 0;
        process.error = None;
    }
    process.last_desired = desired;

    let mut exited_unexpectedly = false;
    if let Some(assertion) = process.assertion.as_mut() {
        match assertion_exited(assertion) {
            Ok(exited) => exited_unexpectedly = exited,
            Err(error) => process.error = Some(error),
        }
    }
    if exited_unexpectedly {
        process.assertion = None;
        process.active = false;
        if desired {
            process.restarts += 1;
            if process.restarts > 5 {
                process.error = Some(
                    "power assertion exited unexpectedly 6 times; giving up until the mode changes"
                        .into(),
                );
            }
        }
    }

    if !desired {
        if let Some(mut assertion) = process.assertion.take() {
            stop_power_assertion_instance(&mut assertion);
        }
        process.active = false;
        if mode == "off" {
            process.error = None;
        }
        return;
    }

    if process.error.is_some() || process.assertion.is_some() {
        return;
    }
    match acquire_power_assertion() {
        Ok(assertion) => {
            process.assertion = Some(assertion);
            process.active = true;
        }
        Err(error) => {
            process.active = false;
            process.error = Some(error);
        }
    }
}

/// Start the small power-assertion supervisor. On macOS this is
/// `caffeinate -w <server pid>`; on Linux it prefers the desktop session
/// inhibition service and falls back to a `systemd-inhibit` child. Every
/// mechanism is deliberately tied to this process so a crashed backend cannot
/// leave the computer awake forever. A dedicated thread is used because the
/// blocking D-Bus API must not run inside Tokio.
pub fn start_keep_awake() {
    let _ = std::thread::Builder::new()
        .name("synara-keep-awake".into())
        .spawn(|| loop {
            reconcile_keep_awake();
            std::thread::sleep(std::time::Duration::from_millis(500));
        });
}

/// `ServerKeepAwakeState`: the native server can keep the OS awake via the
/// platform power assertion (available on every desktop OS we ship on), is
/// driven by `keepAwakeMode`, and starts inactive because no agent turn is
/// tracked yet. `error` stays null until an assertion fails.
pub fn keep_awake_state() -> Value {
    let settings = crate::server_settings::current();
    let mode = settings
        .get("keepAwakeMode")
        .and_then(Value::as_str)
        .unwrap_or("off");
    let process = keep_awake_process().lock().ok();
    json!({
        "available": power_assertion_available(),
        "mode": mode,
        "active": process.as_ref().is_some_and(|process| process.active),
        "error": process.as_ref().and_then(|process| process.error.clone()).map(Value::String).unwrap_or(Value::Null),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_power_assertion_falls_back_to_logind_inhibit_child() {
        let command = power_assertion_command("linux").expect("linux command");
        assert_eq!(command.program, "systemd-inhibit");
        assert_eq!(
            command.args,
            vec![
                "--what=idle:sleep",
                "--who=Synara",
                "--why=Synara is keeping the computer awake",
                "--mode=block",
                "sleep",
                "infinity",
            ]
        );
    }

    #[test]
    fn macos_power_assertion_stays_caffeinate() {
        let command = power_assertion_command("macos").expect("macos command");
        assert_eq!(command.program, "caffeinate");
        assert_eq!(command.args[0], "-dims");
        assert_eq!(command.args[1], "-w");
        assert_eq!(command.args[2], std::process::id().to_string());
    }

    #[test]
    fn unsupported_platforms_have_no_power_assertion() {
        assert_eq!(power_assertion_command("windows"), None);
    }
}
