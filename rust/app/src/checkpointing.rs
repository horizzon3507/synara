//! Hidden git-ref checkpoint capture, ported from upstream `checkpointing/`.
//!
//! Upstream captures the workspace into hidden git refs
//! (`refs/synara/checkpoints/<thread>/<kind>/<token>`) at turn boundaries so
//! turn diffs and checkpoint revert never touch the user's own refs. The Rust
//! port precomputes diff blobs into `checkpoint_diff_blobs` at capture time
//! instead of recomputing them per RPC.
//!
//! Capture pipeline (mirrors `CheckpointStore.captureCheckpoint`): seed a
//! throwaway index from the working index (or `read-tree HEAD`), `add -A`,
//! `write-tree`, `commit-tree` with the current HEAD as parent, `update-ref`.
//! Nothing touches the user's index, worktree, or visible refs.

use base64::Engine;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{LazyLock, Mutex};

use crate::orchestration_engine::open_state_rw;
use crate::todo::WsErr;

fn err(message: impl Into<String>) -> WsErr {
    WsErr(message.into(), None)
}

const REFS_PREFIX: &str = "refs/synara/checkpoints";
const DIFF_MAX_OUTPUT_BYTES: usize = 10_000_000;
// Upstream throttles item-completion live captures to a 3s trailing window.
// This port polls because provider item completion is not normalized across
// runners yet; keep the same cadence instead of scanning large worktrees faster.
const LIVE_TURN_DIFF_POLL: std::time::Duration = std::time::Duration::from_millis(3000);

// Terminal captures are synchronous so they are ordered before queued work.
// Live snapshots use the same process-wide mutex and re-check turn state after
// acquiring it; a late live placeholder can never overwrite the terminal ref.
static CHECKPOINT_CAPTURE_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
static LIVE_REACTOR_ONCE: std::sync::Once = std::sync::Once::new();

pub(crate) fn thread_token(thread_id: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(thread_id.as_bytes())
}

fn ref_for_turn(thread_id: &str, turn_count: i64) -> String {
    format!(
        "{REFS_PREFIX}/{}/turn/{turn_count}",
        thread_token(thread_id)
    )
}

pub(crate) fn ref_for_message_start(thread_id: &str, message_id: &str) -> String {
    format!(
        "{REFS_PREFIX}/{}/message-start/{}",
        thread_token(thread_id),
        thread_token(message_id)
    )
}

pub(crate) fn ref_for_turn_start(thread_id: &str, turn_id: &str) -> String {
    format!(
        "{REFS_PREFIX}/{}/turn-start/{}",
        thread_token(thread_id),
        thread_token(turn_id)
    )
}

pub(crate) fn ref_for_turn_live(thread_id: &str, turn_id: &str, revision: &str) -> String {
    let revision_hash = format!("{:x}", Sha256::digest(revision.as_bytes()));
    format!(
        "{REFS_PREFIX}/{}/turn-live/{}_{revision_hash}",
        thread_token(thread_id),
        thread_token(turn_id)
    )
}

/// Rescue refs are only ever deleted for the thread they were captured for.
/// The internal revert-complete command is reachable through the authenticated
/// dispatch channel, so the ref must be tied to the command's thread instead
/// of trusting caller input.
pub(crate) fn is_thread_scoped_rescue_ref(reference: &str, thread_id: &str) -> bool {
    let prefix = format!("{REFS_PREFIX}/{}/revert-rescue/", thread_token(thread_id));
    reference.strip_prefix(&prefix).is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
    })
}

pub(crate) fn delete_checkpoint_ref(cwd: &Path, reference: &str) {
    let _ = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["update-ref", "-d", reference])
        .output();
}

fn git(cwd: &Path, args: &[&str], env_index: Option<&Path>) -> Result<std::process::Output, WsErr> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(cwd).args(args);
    if let Some(index) = env_index {
        cmd.env("GIT_INDEX_FILE", index);
        cmd.env("GIT_AUTHOR_NAME", "Synara");
        cmd.env("GIT_AUTHOR_EMAIL", "synara@users.noreply.github.com");
        cmd.env("GIT_COMMITTER_NAME", "Synara");
        cmd.env("GIT_COMMITTER_EMAIL", "synara@users.noreply.github.com");
    }
    cmd.output().map_err(|e| err(format!("git spawn: {e}")))
}

fn git_stdout(cwd: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub(crate) fn is_git_repo(cwd: &Path) -> bool {
    git_stdout(cwd, &["rev-parse", "--is-inside-work-tree"])
        .map(|v| v == "true")
        .unwrap_or(false)
}

fn head_commit(cwd: &Path) -> Option<String> {
    git_stdout(cwd, &["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
        .filter(|v| !v.is_empty())
}

fn ref_commit(cwd: &Path, reference: &str) -> Option<String> {
    git_stdout(
        cwd,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{reference}^{{commit}}"),
        ],
    )
    .filter(|v| !v.is_empty())
}

/// Random instance marker stored in the worktree's private git admin dir.
/// Unlike a path or worktree name it disappears with `git worktree remove`, so
/// a replacement worktree that reuses the same basename cannot inherit the
/// removed worktree's checkpoint authority. Moving the checkout preserves it.
const WORKTREE_INSTANCE_FILE: &str = "synara-worktree-instance-id";
const WORKTREE_INSTANCE_CREATING_FILE: &str = "synara-worktree-instance-id.creating";
const WORKTREE_INSTANCE_LOCK_FILE: &str = "synara-worktree-instance-id.lock";
static WORKTREE_INSTANCE_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn git_dir_path(cwd: &Path) -> Option<PathBuf> {
    let git_dir = git_stdout(cwd, &["rev-parse", "--absolute-git-dir"])?;
    Some(canonical_path(&PathBuf::from(git_dir)))
}

fn new_worktree_instance_id() -> String {
    let mut bytes = [0u8; 16];
    rand_core::RngCore::fill_bytes(&mut rand_core::OsRng, &mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn valid_worktree_instance_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 36
        && bytes
            .iter()
            .enumerate()
            .all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => *byte == b'-',
                _ => byte.is_ascii_hexdigit(),
            })
}

fn read_worktree_instance_id(marker: &Path) -> Option<String> {
    if std::fs::symlink_metadata(marker)
        .map(|metadata| metadata.file_type().is_symlink())
        .unwrap_or(false)
    {
        return None;
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let mut contents = String::new();
    options
        .open(marker)
        .ok()?
        .read_to_string(&mut contents)
        .ok()?;
    let existing = contents.trim();
    valid_worktree_instance_id(existing).then(|| existing.to_string())
}

fn open_worktree_instance_lock(path: &Path) -> Option<std::fs::File> {
    let metadata = std::fs::symlink_metadata(path).ok();
    if metadata
        .as_ref()
        .is_some_and(|metadata| metadata.file_type().is_symlink())
    {
        return None;
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    if metadata.is_none() {
        options.write(true).create(true);
        return options.open(path).ok();
    }
    // Prefer a writable existing lock: NFS implementations can require a
    // write handle for an exclusive lock. Shared checkouts fall back to the
    // read-only handle, which is enough on local filesystems because the
    // lock contents are never written.
    let mut writable = options.clone();
    writable.write(true);
    if let Ok(file) = writable.open(path) {
        return Some(file);
    }
    options.open(path).ok()
}

fn worktree_instance_id(cwd: &Path) -> Option<String> {
    let git_dir = git_dir_path(cwd)?;
    let marker = git_dir.join(WORKTREE_INSTANCE_FILE);
    let lock_path = git_dir.join(WORKTREE_INSTANCE_LOCK_FILE);
    // An already published identity must remain readable even when this user
    // cannot write the creation lock (for example in a shared checkout).
    if let Some(existing) = read_worktree_instance_id(&marker) {
        return Some(existing);
    }
    // OS file locks are released by the kernel when a backend dies, so a
    // crash cannot strand creation behind a stale lock. The final marker is
    // still published by rename only after the complete UUID is staged to a
    // fresh unpredictable path. A crash before that rename leaves behind
    // neither a visible partial identity nor a held lock; the next backend
    // simply creates the identity. Incomplete final files are foreign/corrupt
    // and are never deleted or overwritten. `fs2` maps the lock to the native
    // Unix/Windows primitive.
    let lock_file = open_worktree_instance_lock(&lock_path)?;
    let _in_process = WORKTREE_INSTANCE_MUTEX
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    fs2::FileExt::lock_exclusive(&lock_file).ok()?;

    if let Some(existing) = read_worktree_instance_id(&marker) {
        return Some(existing);
    }
    if std::fs::symlink_metadata(&marker).is_ok() {
        return None;
    }

    let id = new_worktree_instance_id();
    let creating = git_dir.join(format!("{WORKTREE_INSTANCE_CREATING_FILE}-{id}"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&creating)
        .ok()?;
    if file.write_all(format!("{id}\n").as_bytes()).is_err() {
        drop(file);
        let _ = std::fs::remove_file(&creating);
        return None;
    }
    // Durability is best-effort; the rename is what publishes the already
    // complete contents. Never delete the final marker after publication.
    let _ = file.sync_data();
    drop(file);
    if std::fs::rename(&creating, &marker).is_err() {
        if let Some(existing) = read_worktree_instance_id(&marker) {
            return Some(existing);
        }
        let _ = std::fs::remove_file(&creating);
        return None;
    }
    // Read the published value instead of trusting the local copy so the
    // authoritative marker is the identity this backend reports.
    read_worktree_instance_id(&marker)
}

fn checkout_instance_hash(cwd: &Path) -> Option<String> {
    worktree_instance_id(cwd).map(|identity| format!("{:x}", Sha256::digest(identity.as_bytes())))
}

fn git_common_dir_path(cwd: &Path) -> Option<PathBuf> {
    // --git-common-dir predates --path-format by years. Its output is either
    // absolute or relative to the invocation cwd, so resolve it ourselves to
    // keep linked-worktree provenance working on older supported Git versions.
    let raw = git_stdout(cwd, &["rev-parse", "--git-common-dir"])?;
    let path = PathBuf::from(raw);
    let path = if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    };
    Some(canonical_path(&path))
}

/// Transitional location-independent identity used before instance markers.
/// Retained only to validate checkpoints written by the immediately preceding
/// provenance format; it is not strong enough for new captures.
fn legacy_relative_checkout_identity(cwd: &Path) -> Option<String> {
    let git_dir = git_dir_path(cwd)?;
    let common = git_common_dir_path(cwd)?;
    if git_dir == common {
        return Some(".".to_string());
    }
    let relative = git_dir.strip_prefix(&common).ok()?;
    Some(relative.to_string_lossy().replace('\\', "/"))
}

fn legacy_relative_checkout_hash(cwd: &Path) -> Option<String> {
    legacy_relative_checkout_identity(cwd)
        .map(|identity| format!("{:x}", Sha256::digest(identity.as_bytes())))
}

fn legacy_absolute_checkout_hash(cwd: &Path) -> Option<String> {
    let top = git_stdout(cwd, &["rev-parse", "--show-toplevel"])?;
    let canonical = canonical_path(&PathBuf::from(top));
    Some(format!(
        "{:x}",
        Sha256::digest(canonical.to_string_lossy().as_bytes())
    ))
}

fn legacy_workspace_matches(cwd: &Path, recorded: &str) -> bool {
    legacy_absolute_checkout_hash(cwd).as_deref() == Some(recorded)
        || legacy_relative_checkout_hash(cwd).as_deref() == Some(recorded)
}

fn canonical_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Scoped cwd relative to its checkout root. This is the part checkpoint
/// capture/restore pathspecs depend on, and unlike an absolute path it stays
/// stable when the whole project checkout is moved.
fn scoped_cwd_identity(cwd: &Path) -> Option<String> {
    let top = git_stdout(cwd, &["rev-parse", "--show-toplevel"])?;
    let top = canonical_path(&PathBuf::from(top));
    let cwd = canonical_path(cwd);
    let relative = cwd.strip_prefix(&top).ok()?;
    if relative.as_os_str().is_empty() {
        return Some(".".to_string());
    }
    Some(relative.to_string_lossy().replace('\\', "/"))
}

fn scoped_cwd_hash(cwd: &Path) -> Option<String> {
    scoped_cwd_identity(cwd).map(|identity| format!("{:x}", Sha256::digest(identity.as_bytes())))
}

fn legacy_absolute_cwd_hash(cwd: &Path) -> String {
    let canonical = canonical_path(cwd);
    format!(
        "{:x}",
        Sha256::digest(canonical.to_string_lossy().as_bytes())
    )
}

fn legacy_cwd_matches(cwd: &Path, recorded: &str) -> bool {
    legacy_absolute_cwd_hash(cwd) == recorded
        || scoped_cwd_hash(cwd).as_deref() == Some(recorded)
}

/// HEAD's reflog is worktree-local; read it in the exact byte format upstream
/// anchors captures with, so a later branch switch cannot rewrite provenance.
fn read_head_reflog(cwd: &Path, limit: usize) -> Option<String> {
    git_stdout(
        cwd,
        &[
            "reflog",
            "show",
            "--date=raw",
            "--no-color",
            "--no-decorate",
            "--no-show-signature",
            "--format=%H%x09%gD%x09%gs",
            "-z",
            "-n",
            &limit.to_string(),
            "HEAD",
        ],
    )
}

/// sha256 of one raw reflog record — the anchor a checkpoint diff later uses
/// to slice exactly the transitions between two captures, upstream #2130.
fn checkpoint_reflog_anchor(entry: &str) -> String {
    format!("{:x}", Sha256::digest(entry.as_bytes()))
}

fn checkpoint_message(cwd: &Path, subject: &str, head: &str) -> Result<String, WsErr> {
    let instance_hash = checkout_instance_hash(cwd)
        .ok_or_else(|| err("checkpoint workspace provenance could not be recorded"))?;
    let cwd_hash = scoped_cwd_hash(cwd)
        .ok_or_else(|| err("checkpoint scoped cwd provenance could not be recorded"))?;
    // Anchor the recorded HEAD without trusting commit timestamps: only the
    // newest reflog record matching the captured head proves the position.
    let reflog_trailer = if head.is_empty() {
        String::new()
    } else {
        read_head_reflog(cwd, 1)
            .filter(|out| out.starts_with(&format!("{head}\t")))
            .and_then(|out| out.split('\0').next().map(str::to_string))
            .filter(|record| !record.is_empty())
            .map(|record| format!("\nSynara-Head-Reflog: {}", checkpoint_reflog_anchor(&record)))
            .unwrap_or_default()
    };
    Ok(format!(
        "{subject}\n\nSynara-Head: {head}{reflog_trailer}\nSynara-Workspace-Instance-Sha256: {instance_hash}\nSynara-Scoped-Cwd-Sha256: {cwd_hash}"
    ))
}

fn worktree_count(cwd: &Path) -> Option<usize> {
    git_stdout(cwd, &["worktree", "list", "--porcelain"]).map(|listing| {
        listing
            .lines()
            .filter(|line| line.starts_with("worktree "))
            .count()
    })
}

/// Git shares hidden refs across every linked worktree, so ref existence is
/// not enough to prove a snapshot belongs to this checkout. Current
/// checkpoints carry hashes of a random per-worktree instance marker and the
/// checkout-relative scoped cwd. Older provenance formats cannot distinguish
/// replacement worktrees, but their workspace/cwd hashes still identify a live
/// concurrent worktree and are honored as best-effort upgrade compatibility.
/// Truly legacy refs without provenance remain ambiguous in multi-worktree
/// repositories and fail closed.
fn validate_checkpoint_workspace(cwd: &Path, reference: &str) -> Result<(), WsErr> {
    let Some(message) = git_stdout(cwd, &["show", "-s", "--format=%B", reference]) else {
        return Err(err("checkpoint workspace provenance could not be verified"));
    };
    let instance = message
        .lines()
        .find_map(|line| line.strip_prefix("Synara-Workspace-Instance-Sha256: "));
    if let Some(recorded) = instance {
        if checkout_instance_hash(cwd).as_deref() != Some(recorded) {
            return Err(err(
                "checkpoint belongs to a different git worktree; refusing to restore it here",
            ));
        }
        let recorded_cwd = message
            .lines()
            .find_map(|line| line.strip_prefix("Synara-Scoped-Cwd-Sha256: "));
        let Some(cwd_hash) = scoped_cwd_hash(cwd) else {
            return Err(err("checkpoint workspace provenance could not be verified"));
        };
        if recorded_cwd != Some(cwd_hash.as_str()) {
            return Err(err(
                "checkpoint belongs to a different working directory; refusing to restore it here",
            ));
        }
        return Ok(());
    }

    let legacy_workspace = message
        .lines()
        .find_map(|line| line.strip_prefix("Synara-Workspace-Sha256: "));
    if let Some(recorded) = legacy_workspace {
        if !legacy_workspace_matches(cwd, recorded) {
            return Err(err(
                "checkpoint belongs to a different git worktree; refusing to restore it here",
            ));
        }
        let legacy_cwd = message
            .lines()
            .find_map(|line| line.strip_prefix("Synara-Cwd-Sha256: "));
        let Some(recorded_cwd) = legacy_cwd else {
            return Err(err("checkpoint workspace provenance could not be verified"));
        };
        if !legacy_cwd_matches(cwd, recorded_cwd) {
            return Err(err(
                "checkpoint belongs to a different working directory; refusing to restore it here",
            ));
        }
        return Ok(());
    }

    let Some(worktree_count) = worktree_count(cwd) else {
        return Err(err("checkpoint workspace provenance could not be verified"));
    };
    if worktree_count > 1 {
        return Err(err(
            "checkpoint predates workspace provenance metadata and this repository has multiple worktrees; refusing ambiguous restore",
        ));
    }
    let legacy_cwd = message
        .lines()
        .find_map(|line| line.strip_prefix("Synara-Cwd-Sha256: "));
    if let Some(recorded) = legacy_cwd {
        if !legacy_cwd_matches(cwd, recorded) {
            return Err(err(
                "checkpoint belongs to a different working directory; refusing to restore it here",
            ));
        }
    }
    Ok(())
}

/// Write the full worktree state (tracked + untracked, honoring ignore rules)
/// into a throwaway index and return its tree id. Nothing touches the user's
/// index, worktree, or refs.
fn write_worktree_tree(cwd: &Path) -> Result<Option<String>, WsErr> {
    if !is_git_repo(cwd) {
        return Ok(None);
    }
    let temp_dir = std::env::temp_dir().join(format!("synara-checkpoint-{}", uuid_v4()));
    std::fs::create_dir_all(&temp_dir).map_err(|e| err(format!("temp dir: {e}")))?;
    let temp_index = temp_dir.join("index");

    let result = (|| -> Result<String, WsErr> {
        // Seed the throwaway index from the working index to preserve Git's
        // stat cache; fall back to read-tree HEAD when there is no index yet.
        let working_index = git_stdout(cwd, &["rev-parse", "--git-path", "index"])
            .filter(|v| !v.is_empty())
            .map(|v| {
                let p = PathBuf::from(&v);
                if p.is_absolute() { p } else { cwd.join(p) }
            });
        let mut seeded = false;
        if let Some(index_path) = &working_index {
            if index_path.exists() && std::fs::copy(index_path, &temp_index).is_ok() {
                seeded = true;
                // Verify racily-clean entries without discarding the cache.
                let _ = git(
                    cwd,
                    &["update-index", "--really-refresh"],
                    Some(&temp_index),
                );
            }
        }
        if !seeded && head_commit(cwd).is_some() {
            git(cwd, &["read-tree", "HEAD"], Some(&temp_index))?;
        }

        let add = git(cwd, &["add", "-A", "--", "."], Some(&temp_index))?;
        if !add.status.success() {
            return Err(err(format!(
                "git add failed: {}",
                String::from_utf8_lossy(&add.stderr).trim()
            )));
        }
        let tree = git(cwd, &["write-tree"], Some(&temp_index))?;
        if !tree.status.success() {
            return Err(err("git write-tree failed"));
        }
        Ok(String::from_utf8_lossy(&tree.stdout).trim().to_string())
    })();

    let _ = std::fs::remove_dir_all(&temp_dir);
    result.map(Some)
}

fn commit_worktree_tree(cwd: &Path, tree_id: &str, reference: &str) -> Result<Option<String>, WsErr> {
    if let Some(existing) = ref_commit(cwd, reference) {
        return Ok(Some(existing));
    }
    commit_worktree_tree_force(cwd, tree_id, reference)
}

/// Variant of commit_worktree_tree that always writes a fresh commit and
/// overwrites the ref. Used by File Undo, which must recapture the target
/// checkpoint on the post-undo state even though the ref already exists.
fn commit_worktree_tree_force(
    cwd: &Path,
    tree_id: &str,
    reference: &str,
) -> Result<Option<String>, WsErr> {
    let mut commit_args: Vec<String> = vec![tree_id.to_string()];
    let head = head_commit(cwd);
    if let Some(head) = &head {
        commit_args.push("-p".into());
        commit_args.push(head.clone());
    }
    let message = checkpoint_message(cwd, "synara checkpoint", head.as_deref().unwrap_or_default())?;
    let commit = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .arg("commit-tree")
        .args(&commit_args)
        .arg("-m")
        .arg(&message)
        .env("GIT_AUTHOR_NAME", "Synara")
        .env("GIT_AUTHOR_EMAIL", "synara@users.noreply.github.com")
        .env("GIT_COMMITTER_NAME", "Synara")
        .env("GIT_COMMITTER_EMAIL", "synara@users.noreply.github.com")
        .output()
        .map_err(|e| err(format!("commit-tree spawn: {e}")))?;
    if !commit.status.success() {
        return Err(err(format!(
            "commit-tree failed: {}",
            String::from_utf8_lossy(&commit.stderr).trim()
        )));
    }
    let commit_id = String::from_utf8_lossy(&commit.stdout).trim().to_string();

    let update = git(cwd, &["update-ref", reference, &commit_id], None)?;
    if !update.status.success() {
        return Err(err(format!(
            "update-ref failed: {}",
            String::from_utf8_lossy(&update.stderr).trim()
        )));
    }
    Ok(Some(commit_id))
}

/// Capture the full worktree state into `reference`. No-op when the ref
/// already exists. Returns the commit id.
fn capture(cwd: &Path, reference: &str) -> Result<Option<String>, WsErr> {
    if let Some(existing) = ref_commit(cwd, reference) {
        return Ok(Some(existing));
    }
    let Some(tree_id) = write_worktree_tree(cwd)? else {
        return Ok(None);
    };
    commit_worktree_tree(cwd, &tree_id, reference)
}

pub(crate) fn checkpoint_ref_for_turn(thread_id: &str, turn_count: i64) -> String {
    ref_for_turn(thread_id, turn_count)
}

/// Capture the immutable pre-dispatch baseline for a user message. This is
/// synchronous by design: upstream explicitly waits for it before provider
/// execution so early provider edits cannot enter the baseline.
pub(crate) fn capture_message_start(
    cwd: &Path,
    thread_id: &str,
    message_id: &str,
) -> Result<Option<String>, WsErr> {
    capture(cwd, &ref_for_message_start(thread_id, message_id))
}

/// Alias an already captured baseline ref. Never snapshots the working tree:
/// once provider execution has started, a missing baseline must stay missing.
pub(crate) fn copy_checkpoint_ref(cwd: &Path, from_ref: &str, to_ref: &str) -> bool {
    if ref_commit(cwd, to_ref).is_some() {
        return true;
    }
    if ref_commit(cwd, from_ref).is_none() {
        return false;
    }
    Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["update-ref", to_ref, from_ref])
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false)
}

pub(crate) fn copy_message_start_to_turn_start(
    cwd: &Path,
    thread_id: &str,
    message_id: &str,
    turn_id: &str,
) -> bool {
    copy_checkpoint_ref(
        cwd,
        &ref_for_message_start(thread_id, message_id),
        &ref_for_turn_start(thread_id, turn_id),
    )
}

pub(crate) fn checkpoint_ref_exists(cwd: &Path, reference: &str) -> bool {
    ref_commit(cwd, reference).is_some()
}

// ---------------------------------------------------------------------------
// Upstream #2130: authored-diff resolution. Checkpoints record the workspace
// HEAD plus a sha256 anchor of its newest reflog record; when two checkpoint
// commits span a history integration (merge/pull/rebase/checkout/reset), the
// raw checkpoint diff would attribute externally authored changes to the
// turn. These helpers reproduce upstream historyIntegration.ts and the
// CheckpointStore resolution so reads show only what the workspace authored.
// ---------------------------------------------------------------------------

const REFLOG_MAX_ENTRIES: usize = 1000;
const HISTORY_INTEGRATION_MAX_TIPS: usize = 8;

/// (head, reflog anchor) trailers of a checkpoint commit.
fn checkpoint_head_metadata(cwd: &Path, commit: &str) -> (Option<String>, Option<String>) {
    let body = match git_stdout(cwd, &["show", "-s", "--format=%B", commit]) {
        Some(body) => body,
        None => return (None, None),
    };
    let mut head = None;
    let mut anchor = None;
    for line in body.lines() {
        if let Some(value) = line.strip_prefix("Synara-Head: ") {
            let value = value.trim();
            if value.len() >= 40 && value.chars().all(|c| c.is_ascii_hexdigit()) {
                head = Some(value.to_string());
            }
        } else if let Some(value) = line.strip_prefix("Synara-Head-Reflog: ") {
            let value = value.trim();
            if value.len() == 64 && value.chars().all(|c| c.is_ascii_hexdigit()) {
                anchor = Some(value.to_string());
            }
        }
    }
    (head, anchor)
}

struct ReflogTransition {
    head: String,
    action: String,
}

/// Port of upstream `checkpointHeadTransitions`: slice the reflog window
/// between the two anchors, oldest first. None when the slice is ambiguous.
fn checkpoint_head_transitions(
    raw: &[u8],
    from: (&str, &str),
    to: (&str, &str),
) -> Option<Vec<ReflogTransition>> {
    let text = String::from_utf8_lossy(raw);
    let mut entries: Vec<(String, String, String)> = Vec::new(); // head, action, anchor
    for record in text.split('\0') {
        if record.is_empty() {
            continue;
        }
        let mut parts = record.splitn(3, '\t');
        let head = parts.next()?;
        let selector = parts.next()?;
        let action = parts.next()?;
        if head.len() < 40
            || !head.chars().all(|c| c.is_ascii_hexdigit())
            || !selector.starts_with("HEAD@{")
        {
            return None;
        }
        entries.push((
            head.to_string(),
            action.to_string(),
            checkpoint_reflog_anchor(record),
        ));
    }
    let starts: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, (h, _, a))| h == from.0 && a == from.1)
        .map(|(i, _)| i)
        .collect();
    let ends: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, (h, _, a))| h == to.0 && a == to.1)
        .map(|(i, _)| i)
        .collect();
    if starts.len() != 1 || ends.len() != 1 {
        return None;
    }
    let (start, end) = (starts[0], ends[0]);
    if start <= end {
        return None;
    }
    // entries are newest-first: slice end..=start and reverse to oldest-first
    Some(
        entries[end..=start]
            .iter()
            .rev()
            .map(|(h, a, _)| ReflogTransition {
                head: h.clone(),
                action: a.clone(),
            })
            .collect(),
    )
}

struct RawDiffEntry {
    path: String,
    source_mode: String,
    source_object: String,
    status: char,
}

/// Port of upstream `parseRawDiff` for `git diff --raw -z --no-renames --no-abbrev`.
fn parse_raw_diff(stdout: &[u8]) -> Vec<RawDiffEntry> {
    let text = String::from_utf8_lossy(stdout);
    let fields: Vec<&str> = text.split('\0').collect();
    let mut entries = Vec::new();
    let mut index = 0;
    while index + 1 < fields.len() {
        let meta = fields[index];
        let path = fields[index + 1];
        index += 2;
        if !meta.starts_with(':') || path.is_empty() {
            continue;
        }
        let parts: Vec<&str> = meta[1..].split(' ').collect();
        if parts.len() < 5 {
            continue;
        }
        let status = match parts[4].chars().next() {
            Some(c) => c,
            None => continue,
        };
        entries.push(RawDiffEntry {
            path: path.to_string(),
            source_mode: parts[0].to_string(),
            source_object: parts[2].to_string(),
            status,
        });
    }
    entries
}

fn list_changed_paths(cwd: &Path, from: &str, to: &str) -> std::collections::HashSet<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args([
            "diff",
            "--name-only",
            "-z",
            "--no-renames",
            "--no-relative",
            from,
            to,
        ])
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .split('\0')
            .filter(|p| !p.is_empty())
            .map(str::to_string)
            .collect(),
        _ => std::collections::HashSet::new(),
    }
}

struct IntegratedTip {
    commit: String,
    incoming: bool,
}

/// Port of upstream `resolveIntegratedHistoryTips`: the reflog state machine
/// classifying each transition as authored work or external integration.
/// None means the window cannot be classified (rewritten/expired/unexpected).
fn resolve_integrated_history_tips(
    cwd: &Path,
    from: (&str, &str),
    to: (&str, &str),
) -> Option<Vec<IntegratedTip>> {
    let raw = read_head_reflog_raw(cwd, REFLOG_MAX_ENTRIES + 1)?;
    let entries = checkpoint_head_transitions(&raw, from, to)?;
    if entries.len() > REFLOG_MAX_ENTRIES || entries.len() < 2 {
        return None;
    }

    // Batch-read parents of every commit produced by an authoring or
    // integrating action so a partially expired reflog cannot pass.
    let re_action = |action: &str| -> bool {
        action.starts_with("commit")
            || action.starts_with("cherry-pick: ")
            || action.starts_with("revert: ")
            || action.starts_with("merge ")
            || action.starts_with("pull:")
            || action.starts_with("pull ")
            || action.starts_with("rebase (")
    };
    let commits: Vec<&str> = entries[1..]
        .iter()
        .filter(|e| re_action(&e.action))
        .map(|e| e.head.as_str())
        .collect();
    let mut parents_by_commit: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    if !commits.is_empty() {
        let mut args: Vec<&str> = vec![
            "show",
            "--no-patch",
            "--no-show-signature",
            "--no-notes",
            "--no-decorate",
            "--no-color",
            "--format=%H%x09%P",
        ];
        args.extend(commits.iter().copied());
        let out = git_stdout(cwd, &args)?;
        for line in out.lines() {
            let mut parts = line.splitn(2, '\t');
            if let (Some(commit), Some(parents)) = (parts.next(), parts.next()) {
                parents_by_commit.insert(
                    commit.to_string(),
                    parents.split(' ').map(str::to_string).collect(),
                );
            }
        }
    }

    let mut previous = entries[0].head.clone();
    let mut rebasing = false;
    let mut integration_found = false;
    let mut authored: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut tips: Vec<IntegratedTip> = Vec::new();
    for entry in &entries[1..] {
        let head = entry.head.as_str();
        let action = entry.action.as_str();
        let parents = parents_by_commit.get(head);
        // "<cmd> (step):" shapes for rebase/pull variants.
        let rebase_step: Option<String> = (|| {
            if !(action.starts_with("rebase") || action.starts_with("pull")) {
                return None;
            }
            let open = action.find('(')?;
            let close = action.find("):")?;
            if close > open + 1 {
                Some(action[open + 1..close].to_string())
            } else {
                None
            }
        })();
        if rebasing {
            if rebase_step.as_deref() == Some("finish") && head == previous {
                rebasing = false;
            } else if !(rebase_step.as_deref() == Some("pick")
                || rebase_step.as_deref() == Some("continue"))
                || parents
                    .and_then(|p| p.first())
                    .map(|p| p.as_str())
                    != Some(previous.as_str())
            {
                return None;
            } else {
                authored.insert(head.to_string());
            }
        } else if rebase_step.as_deref() == Some("start") {
            if integration_found || authored.contains(head) {
                return None;
            }
            integration_found = true;
            rebasing = true;
            tips.push(IntegratedTip {
                commit: head.to_string(),
                incoming: true,
            });
        } else if head != previous {
            let direct = action.starts_with("checkout: moving from ")
                || action.starts_with("reset: moving to ")
                || ((action.starts_with("merge ")
                    || action.starts_with("pull:")
                    || action.starts_with("pull "))
                    && action.ends_with(": Fast-forward"));
            let authored_action = action.starts_with("commit:")
                || action.starts_with("commit (merge):")
                || action.starts_with("cherry-pick: ")
                || action.starts_with("revert: ")
                || action.starts_with("merge ")
                || action.starts_with("pull:")
                || action.starts_with("pull ");
            if direct {
                // Resetting or checking out an edit made in this range does
                // not import it; a previous integration must explain it.
                if !authored.contains(head) && head != from.0 {
                    if integration_found {
                        return None;
                    }
                    integration_found = true;
                    tips.push(IntegratedTip {
                        commit: head.to_string(),
                        incoming: false,
                    });
                }
            } else if authored_action {
                if parents
                    .and_then(|p| p.first())
                    .map(|p| p.as_str())
                    != Some(previous.as_str())
                {
                    return None;
                }
                authored.insert(head.to_string());
                let incoming: Vec<String> = parents
                    .map(|p| {
                        p[1..]
                            .iter()
                            .filter(|c| !authored.contains(*c))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
                if !incoming.is_empty() {
                    if integration_found || incoming.len() > HISTORY_INTEGRATION_MAX_TIPS {
                        return None;
                    }
                    integration_found = true;
                    for commit in incoming {
                        tips.push(IntegratedTip {
                            commit,
                            incoming: true,
                        });
                    }
                }
            } else {
                return None;
            }
        }
        previous = head.to_string();
    }
    if rebasing {
        return None;
    }
    Some(tips)
}

/// Port of upstream `listIntegratedPaths`: for merge/rebase tips only paths
/// changed since the common ancestor count; a direct checkout/reset replaces
/// the starting tree instead. Paths still differing in the final head are
/// excluded (they were authored afterwards).
fn list_integrated_paths(
    cwd: &Path,
    from_head: &str,
    to_head: &str,
    tip: &IntegratedTip,
) -> Option<std::collections::HashSet<String>> {
    let mut baseline = from_head.to_string();
    if tip.incoming {
        let bases = git_stdout(cwd, &["merge-base", "--all", from_head, &tip.commit])?;
        let bases = bases.trim();
        if bases.is_empty() || bases.contains('\n') {
            return None;
        }
        baseline = bases.to_string();
    }
    let mut incoming_paths = list_changed_paths(cwd, &baseline, &tip.commit);
    if tip.commit != to_head {
        let final_differences = list_changed_paths(cwd, &tip.commit, to_head);
        for path in final_differences {
            incoming_paths.remove(&path);
        }
    }
    Some(incoming_paths)
}

/// Port of upstream `resolveAuthoredDiffTarget` for reads: returns the
/// tree-ish the checkpoint diff should use instead of `to_commit` — the
/// to-commit itself when unfiltered, the from-commit when every change was
/// integrated externally (an empty diff), or a synthetic tree with the
/// integrated paths restored to their source content.
fn authored_diff_target(cwd: &Path, from_commit: &str, to_commit: &str) -> String {
    authored_diff_target_impl(cwd, from_commit, to_commit, false)
        .unwrap_or_else(|_| to_commit.to_string())
}

/// Undo variant: when the reflog window cannot be classified, undo is only
/// permitted while the checkpoint diff is independent of the recorded HEAD
/// movement — otherwise upstream raises the invariant error instead of
/// reverse-patching content the workspace no longer owns.
fn authored_diff_target_for_undo(
    cwd: &Path,
    from_commit: &str,
    to_commit: &str,
) -> Result<String, WsErr> {
    authored_diff_target_impl(cwd, from_commit, to_commit, true)
}

fn authored_diff_target_impl(
    cwd: &Path,
    from_commit: &str,
    to_commit: &str,
    for_undo: bool,
) -> Result<String, WsErr> {
    let unclassifiable = |from_head: &str, to_head: &str| -> Result<String, WsErr> {
        if for_undo {
            let head_paths = list_changed_paths(cwd, from_head, to_head);
            let checkpoint_paths = list_changed_paths(cwd, from_commit, to_commit);
            if checkpoint_paths.iter().any(|p| head_paths.contains(p)) {
                return Err(err(
                    "Undo could not be applied because the workspace changed since this checkpoint.",
                ));
            }
        }
        Ok(to_commit.to_string())
    };
    let unfiltered = || Ok(to_commit.to_string());
    let (from_head, from_anchor) = match checkpoint_head_metadata(cwd, from_commit) {
        (Some(h), Some(a)) => (h, a),
        _ => return unfiltered(),
    };
    let (to_head, to_anchor) = match checkpoint_head_metadata(cwd, to_commit) {
        (Some(h), Some(a)) => (h, a),
        _ => return unfiltered(),
    };
    if from_head == to_head {
        return unfiltered();
    }
    let tips = match resolve_integrated_history_tips(
        cwd,
        (&from_head, &from_anchor),
        (&to_head, &to_anchor),
    ) {
        Some(tips) => tips,
        None => return unclassifiable(&from_head, &to_head),
    };
    if tips.is_empty() {
        return unfiltered();
    }

    let raw = match git_stdout(
        cwd,
        &[
            "diff",
            "--raw",
            "-z",
            "--no-renames",
            "--no-abbrev",
            "--no-relative",
            from_commit,
            to_commit,
        ],
    ) {
        Some(raw) => raw,
        None => return unfiltered(),
    };
    let changes = parse_raw_diff(raw.as_bytes());
    if changes.is_empty() {
        return unfiltered();
    }

    let dirty_at_start = list_changed_paths(cwd, &from_head, from_commit);
    let dirty_at_end = list_changed_paths(cwd, &to_head, to_commit);
    let mut integrated_sets: Vec<std::collections::HashSet<String>> = Vec::new();
    for tip in &tips {
        match list_integrated_paths(cwd, &from_head, &to_head, tip) {
            Some(paths) => integrated_sets.push(paths),
            None => return unclassifiable(&from_head, &to_head),
        }
    }
    let integrated: Vec<&RawDiffEntry> = changes
        .iter()
        .filter(|change| {
            !dirty_at_start.contains(&change.path)
                && !dirty_at_end.contains(&change.path)
                && integrated_sets.iter().any(|paths| paths.contains(&change.path))
        })
        .collect();
    if integrated.is_empty() {
        return unfiltered();
    }
    if integrated.len() == changes.len() {
        return Ok(from_commit.to_string());
    }

    // Partial filtering: build a synthetic tree in a temporary index with the
    // integrated entries restored to their source content.
    let top_level = match git_stdout(cwd, &["rev-parse", "--show-toplevel"]) {
        Some(t) => PathBuf::from(t.trim()),
        None => return unfiltered(),
    };
    let temp_dir = match std::env::temp_dir().canonicalize() {
        Ok(base) => {
            let dir = base.join(format!("synara-authored-{}", uuid_v4()));
            if std::fs::create_dir_all(&dir).is_err() {
                return unfiltered();
            }
            dir
        }
        Err(_) => return unfiltered(),
    };
    let index_file = temp_dir.join("index");
    let result = (|| -> Option<String> {
        let run = |args: &[&str]| -> Option<()> {
            let status = Command::new("git")
                .arg("-C")
                .arg(&top_level)
                .args(args)
                .env("GIT_INDEX_FILE", &index_file)
                .output()
                .ok()?;
            status.status.success().then_some(())
        };
        run(&["read-tree", to_commit])?;
        for change in integrated.iter().filter(|c| c.status == 'A') {
            run(&["update-index", "--force-remove", "--", &change.path])?;
        }
        for change in integrated.iter().filter(|c| c.status != 'A') {
            run(&[
                "update-index",
                "--add",
                "--cacheinfo",
                &change.source_mode,
                &change.source_object,
                &change.path,
            ])?;
        }
        let out = Command::new("git")
            .arg("-C")
            .arg(&top_level)
            .args(["write-tree"])
            .env("GIT_INDEX_FILE", &index_file)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let tree = String::from_utf8_lossy(&out.stdout).trim().to_string();
        (!tree.is_empty()).then_some(tree)
    })();
    let _ = std::fs::remove_dir_all(&temp_dir);
    match result {
        Some(tree) => Ok(tree),
        None => unfiltered(),
    }
}

/// Port of upstream `reverseCheckpointDiff`: reverse-patch a turn's authored
/// diff onto the current worktree, keeping unrelated newer content. Returns
/// Ok(false) when either checkpoint ref is missing, Ok(true) when the undo
/// was applied (or the diff was empty), Err on workspace drift or git
/// failure. Never touches the repository index except through the final
/// scoped reset, exactly like upstream.
pub(crate) fn reverse_checkpoint_diff(
    cwd: &Path,
    from_ref: &str,
    to_ref: &str,
) -> Result<bool, WsErr> {
    let (from_commit, to_commit) = match (ref_commit(cwd, from_ref), ref_commit(cwd, to_ref)) {
        (Some(from), Some(to)) => (from, to),
        _ => return Ok(false),
    };
    // Undo reverses the same changes the turn diff shows, never checked-out
    // history.
    let target = authored_diff_target_for_undo(cwd, &from_commit, &to_commit)?;

    let diff_out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args([
            "diff",
            "--patch",
            "--binary",
            "--full-index",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--no-relative",
            &from_commit,
            &target,
        ])
        .output()
        .map_err(|e| err(format!("checkpoint undo diff: {e}")))?;
    if !diff_out.status.success() {
        return Err(err(format!(
            "checkpoint undo diff failed: {}",
            String::from_utf8_lossy(&diff_out.stderr).trim()
        )));
    }
    if diff_out.stdout.is_empty() {
        return Ok(true);
    }

    // Git applies repo-relative patches within cwd; reset and rollback take
    // project-relative pathspecs and must touch the same files.
    let affected_paths: Vec<String> =
        list_changed_paths_project_relative(cwd, &from_commit, &target)
            .into_iter()
            .collect();

    let temp_dir = std::env::temp_dir().join(format!("synara-checkpoint-undo-{}", uuid_v4()));
    std::fs::create_dir_all(&temp_dir).map_err(|e| err(format!("undo tempdir: {e}")))?;
    let result = reverse_apply_in_tempdir(cwd, &temp_dir, &diff_out.stdout, &affected_paths, &from_commit);
    let _ = std::fs::remove_dir_all(&temp_dir);
    result.map(|_| true)
}

fn list_changed_paths_project_relative(
    cwd: &Path,
    from: &str,
    to: &str,
) -> std::collections::HashSet<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["diff", "--name-only", "--no-renames", "-z", "--relative", from, to])
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .split('\0')
            .filter(|p| !p.is_empty())
            .map(str::to_string)
            .collect(),
        _ => std::collections::HashSet::new(),
    }
}

/// Restore the given project-relative paths from a tree: tracked paths are
/// checked out, paths absent from the tree are deleted — upstream
/// restoreWorktreePathsFromTree.
fn restore_worktree_paths_from_tree(cwd: &Path, tree_oid: &str, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    // Upstream restoreWorktreePathsFromTree: ls-tree must run with `-z` —
    // without it git quotes non-ASCII or whitespace-carrying filenames and
    // the tracked comparison mismatches, deleting the file instead of
    // restoring it. The restore itself is `--worktree` only: touching the
    // index would clobber versions of the affected files the user staged
    // independently, even though the undo reports failure.
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(cwd)
        .args(["ls-tree", "-r", "--name-only", "-z", tree_oid, "--"]);
    // `:(literal)` here too: a leading colon is pathspec magic syntax, so a
    // file literally named `:notes.txt` would otherwise match nothing and be
    // deleted as "untracked" instead of restored.
    for path in paths {
        cmd.arg(format!(":(literal){path}"));
    }
    let listed = cmd.output();
    let tracked: std::collections::HashSet<String> = match listed {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .split('\0')
            .filter(|entry| !entry.is_empty())
            .map(str::to_string)
            .collect(),
        _ => return,
    };
    if !tracked.is_empty() {
        // `:(literal)` keeps glob characters in filenames from matching
        // files the undo never touched.
        let mut cmd = Command::new("git");
        cmd.arg("-C").arg(cwd).args(["restore", "--source", tree_oid, "--worktree", "--"]);
        for path in &tracked {
            cmd.arg(format!(":(literal){path}"));
        }
        let _ = cmd.output();
    }
    for path in paths {
        if !tracked.contains(path) {
            let _ = std::fs::remove_file(cwd.join(path));
        }
    }
}

fn reverse_apply_in_tempdir(
    cwd: &Path,
    temp_dir: &Path,
    patch: &[u8],
    affected_paths: &[String],
    from_commit: &str,
) -> Result<(), WsErr> {
    let patch_path = temp_dir.join("turn.patch");
    std::fs::write(&patch_path, patch).map_err(|e| err(format!("undo patch write: {e}")))?;
    let patch_arg = patch_path.to_string_lossy().to_string();

    let strict = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["apply", "--reverse", "--whitespace=nowarn", "--", &patch_arg])
        .output()
        .map_err(|e| err(format!("git apply: {e}")))?;
    if !strict.status.success() {
        // Fallback when the working tree drifted after the checkpoint: a
        // plain reverse apply is all-or-nothing, so any unrelated edit in a
        // touched hunk aborts the whole undo. `git apply --3way` implies
        // --index and refuses a dirty real index, so point it at a throwaway
        // index mirroring the worktree; the repository index stays untouched.
        let merge_index = temp_dir.join(format!("undo-index-{}", uuid_v4()));
        let run_index = |args: &[&str]| -> Option<std::process::Output> {
            Command::new("git")
                .arg("-C")
                .arg(cwd)
                .args(args)
                .env("GIT_INDEX_FILE", &merge_index)
                .output()
                .ok()
        };
        let head_exists = ref_commit(cwd, "HEAD").is_some();
        if head_exists {
            run_index(&["read-tree", "HEAD"]);
        }
        run_index(&["add", "-A", "--", "."]);
        // Snapshot of the pre-attempt working tree, used to undo a conflicted
        // 3-way apply (which writes conflict markers before failing).
        let pre_attempt_tree = run_index(&["write-tree"])
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default();

        let applied = run_index(&[
            "apply",
            "--reverse",
            "--3way",
            "--whitespace=nowarn",
            "--",
            &patch_arg,
        ]);
        let applied_ok = applied.as_ref().map(|o| o.status.success()).unwrap_or(false);
        if !applied_ok {
            if !pre_attempt_tree.is_empty() {
                restore_worktree_paths_from_tree(cwd, &pre_attempt_tree, affected_paths);
            }
            let detail = [
                "Undo could not be applied because the workspace changed since this checkpoint."
                    .to_string(),
                String::from_utf8_lossy(&strict.stderr).trim().to_string(),
                applied
                    .as_ref()
                    .map(|o| String::from_utf8_lossy(&o.stderr).trim().to_string())
                    .unwrap_or_default(),
            ]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
            return Err(err(detail));
        }
    }

    if !affected_paths.is_empty() {
        let mut cmd = Command::new("git");
        cmd.arg("-C")
            .arg(cwd)
            .args(["reset", "--quiet", from_commit, "--"]);
        // `:(literal)` keeps filenames containing glob characters from being
        // treated as pathspec patterns, which would reset staged content of
        // files the turn never touched.
        for path in affected_paths {
            cmd.arg(format!(":(literal){path}"));
        }
        let reset = cmd
            .output()
            .map_err(|e| err(format!("git reset: {e}")))?;
        if !reset.status.success() {
            // Roll back: re-apply the patch forward so the undo leaves no
            // half-reversed worktree behind.
            let _ = Command::new("git")
                .arg("-C")
                .arg(cwd)
                .args(["apply", "--whitespace=nowarn", "--", &patch_arg])
                .output();
            return Err(err(format!(
                "checkpoint undo index reset failed: {}",
                String::from_utf8_lossy(&reset.stderr).trim()
            )));
        }
    }
    Ok(())
}

fn read_head_reflog_raw(cwd: &Path, limit: usize) -> Option<Vec<u8>> {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args([
            "reflog",
            "show",
            "--date=raw",
            "--no-color",
            "--no-decorate",
            "--no-show-signature",
            "--format=%H%x09%gD%x09%gs",
            "-z",
            "-n",
            &limit.to_string(),
            "HEAD",
        ])
        .output()
        .ok()?;
    out.status.success().then_some(out.stdout)
}

/// `git diff` between two refs, bounded like upstream
/// (`CHECKPOINT_DIFF_MAX_OUTPUT_BYTES`); empty-string diff when the refs
/// resolve to the same tree. None when either ref is missing.
pub(crate) fn diff_refs_with_options(
    cwd: &Path,
    from_ref: &str,
    to_ref: &str,
    ignore_whitespace: bool,
) -> Option<String> {
    let from_commit = ref_commit(cwd, from_ref)?;
    let to_commit = ref_commit(cwd, to_ref)?;
    // Upstream #2130: when both endpoints are checkpoint commits whose HEAD
    // metadata spans a history integration, diff against the authored-only
    // target (a synthetic tree, or the from-commit itself for a fully
    // integrated range, which naturally yields an empty patch).
    let effective_to = authored_diff_target(cwd, &from_commit, &to_commit);
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(cwd).args([
        "diff",
        "--patch",
        "--minimal",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
    ]);
    if ignore_whitespace {
        cmd.arg("--ignore-all-space");
    }
    let out = cmd.args([&from_commit, &effective_to]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let bytes = if out.stdout.len() > DIFF_MAX_OUTPUT_BYTES {
        out.stdout[..DIFF_MAX_OUTPUT_BYTES].to_vec()
    } else {
        out.stdout
    };
    Some(String::from_utf8_lossy(&bytes).to_string())
}

fn diff_refs(cwd: &Path, from_ref: &str, to_ref: &str) -> Option<String> {
    diff_refs_with_options(cwd, from_ref, to_ref, false)
}

/// Encode both whitespace semantics in the capture-time fallback blob without
/// changing the SQLite schema. Legacy plain blobs are only valid for
/// whitespace-sensitive reads because their capture mode is ambiguous.
pub(crate) fn encode_diff_blob(diff: &str, diff_ignore_whitespace: &str) -> String {
    json!({
        "synaraCheckpointDiffBlob": 1,
        "diff": diff,
        "diffIgnoreWhitespace": diff_ignore_whitespace,
    })
    .to_string()
}

pub(crate) fn decode_diff_blob(stored: &str, ignore_whitespace: bool) -> Option<String> {
    if let Ok(value) = serde_json::from_str::<Value>(stored) {
        if value.get("synaraCheckpointDiffBlob").and_then(Value::as_i64) == Some(1) {
            let key = if ignore_whitespace {
                "diffIgnoreWhitespace"
            } else {
                "diff"
            };
            return value.get(key).and_then(Value::as_str).map(str::to_string);
        }
    }
    (!ignore_whitespace).then(|| stored.to_string())
}

/// Names of files differing between two refs, newline-free `-z` parsing.
/// Upstream turnSummary files carry per-file stats; capture them at write
/// time via --numstat + --name-status so readers never re-parse the diff.
fn changed_files(cwd: &Path, from_ref: &str, to_ref: &str) -> Vec<Value> {
    // Upstream #2130: file lists must agree with the authored-only patch.
    let (from_commit, effective_to) = match (ref_commit(cwd, from_ref), ref_commit(cwd, to_ref)) {
        (Some(from), Some(to)) => (from.clone(), authored_diff_target(cwd, &from, &to)),
        _ => (from_ref.to_string(), to_ref.to_string()),
    };
    let (from_ref, to_ref) = (from_commit.as_str(), effective_to.as_str());
    let stats = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["diff", "--numstat", "-z", "--no-ext-diff", "--no-textconv", from_ref, to_ref])
        .output();
    let names = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["diff", "--name-status", "-z", "--no-ext-diff", "--no-textconv", from_ref, to_ref])
        .output();

    fn zparts(output: &[u8]) -> Vec<&[u8]> {
        output
            .split(|byte| *byte == 0)
            .filter(|part| !part.is_empty())
            .collect()
    }
    fn lossy(part: &[u8]) -> String {
        String::from_utf8_lossy(part).into_owned()
    }

    let mut kinds: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    if let Ok(o) = names {
        if o.status.success() {
            let parts = zparts(&o.stdout);
            let mut index = 0;
            while index < parts.len() {
                let status = lossy(parts[index]);
                let mut chars = status.chars();
                let kind = match chars.next() {
                    Some('A') => "added",
                    Some('D') => "deleted",
                    Some('R') => "renamed",
                    Some('C') => "added",
                    _ => "modified",
                };
                if matches!(chars.next(), Some('R') | Some('C')) || status.starts_with('R') || status.starts_with('C') {
                    // `-z` rename/copy records are `R100\0old\0new\0`.
                    if index + 2 >= parts.len() {
                        break;
                    }
                    let path = lossy(parts[index + 2]);
                    kinds.insert(path, kind.to_string());
                    index += 3;
                } else {
                    if index + 1 >= parts.len() {
                        break;
                    }
                    let path = lossy(parts[index + 1]);
                    kinds.insert(path, kind.to_string());
                    index += 2;
                }
            }
        }
    }

    match stats {
        Ok(o) if o.status.success() => {
            let parts = zparts(&o.stdout);
            let mut rows: Vec<(String, i64, i64)> = Vec::new();
            let mut index = 0;
            while index < parts.len() {
                let header = lossy(parts[index]);
                let mut cols = header.splitn(3, '\t');
                let (Some(adds), Some(dels), Some(path)) = (cols.next(), cols.next(), cols.next())
                else {
                    index += 1;
                    continue;
                };
                let additions = adds.parse::<i64>().unwrap_or(0);
                let deletions = dels.parse::<i64>().unwrap_or(0);
                if !path.is_empty() {
                    rows.push((path.to_string(), additions, deletions));
                    index += 1;
                } else {
                    // `-z` rename/copy numstat records have an empty path in
                    // the header, followed by the old and new path fields.
                    if index + 2 >= parts.len() {
                        break;
                    }
                    let path = lossy(parts[index + 2]);
                    rows.push((path, additions, deletions));
                    index += 3;
                }
            }
            rows.into_iter()
                .map(|(path, additions, deletions)| {
                    json!({
                        "path": path,
                        "additions": additions,
                        "deletions": deletions,
                        "kind": kinds.get(&path).cloned().unwrap_or_else(|| "modified".to_string()),
                    })
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

fn uuid_v4() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id() as u128;
    // macOS clocks are coarse enough that two threads can read the same
    // timestamp; fold in a process-wide counter so ids never collide.
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as u128;
    let mut v = nanos ^ (pid << 64) ^ (nanos.rotate_left(37) << 13) ^ (seq << 96);
    let mut bytes = v.to_le_bytes();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    v = u128::from_le_bytes(bytes);
    let hex = format!("{v:032x}");
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Latest checkpoint turn count recorded for the thread, 0 when none.
fn latest_turn_count(conn: &Connection, thread_id: &str) -> i64 {
    conn.query_row(
        "SELECT COALESCE(MAX(checkpoint_turn_count), 0) FROM projection_turns \
         WHERE thread_id = ?1 AND checkpoint_turn_count IS NOT NULL",
        params![thread_id],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
}

/// Capture the post-turn checkpoint for `thread_id` in `root` and record it:
/// the hidden ref on `projection_turns`, the changed-file list, and the
/// precomputed diff blobs for `checkpoint_diff_blobs` (turn range and full
/// thread range). Runs synchronously so queued provider work cannot mutate the
/// workspace before the terminal snapshot is durable.
pub(crate) fn status_for_terminal_turn_state(state: &str) -> &'static str {
    match state {
        "interrupted" | "cancelled" => "missing",
        "error" | "failed" => "error",
        _ => "ready",
    }
}

pub(crate) fn capture_turn_checkpoint_with_status(
    thread_id: &str,
    turn_id: &str,
    root: PathBuf,
    checkpoint_status: &str,
) {
    let _guard = CHECKPOINT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _ = capture_turn_checkpoint_inner(thread_id, turn_id, &root, checkpoint_status);
}

fn first_turn_start_checkpoint(conn: &Connection, thread_id: &str, root: &Path) -> Option<String> {
    let first_turn_id: Option<String> = conn
        .query_row(
            "SELECT turn_id FROM projection_turns \
             WHERE thread_id = ?1 AND turn_id IS NOT NULL AND turn_id != '' \
             ORDER BY rowid LIMIT 1",
            params![thread_id],
            |row| row.get::<_, String>(0),
        )
        .ok();
    let first_turn_id = first_turn_id?;
    let reference = ref_for_turn_start(thread_id, &first_turn_id);
    checkpoint_ref_exists(root, &reference).then_some(reference)
}

fn ensure_thread_base_checkpoint(
    conn: &Connection,
    root: &Path,
    thread_id: &str,
    turn_id: &str,
    turn_count: i64,
) {
    let base_ref = ref_for_turn(thread_id, 0);
    if checkpoint_ref_exists(root, &base_ref) {
        return;
    }
    if let Some(first_baseline) = first_turn_start_checkpoint(conn, thread_id, root) {
        let _ = copy_checkpoint_ref(root, &first_baseline, &base_ref);
        return;
    }

    // Legacy threads from before immutable submit baselines have no turn-start
    // ref to copy. Only the first captured checkpoint may use the historical
    // HEAD-tree fallback; copying a later baseline would erase earlier turns
    // from the full-thread diff.
    if turn_count != 1 {
        return;
    }
    let turn_start_ref = ref_for_turn_start(thread_id, turn_id);
    if checkpoint_ref_exists(root, &turn_start_ref) {
        let _ = copy_checkpoint_ref(root, &turn_start_ref, &base_ref);
    } else if head_commit(root).is_some() {
        let _ = capture_tree_at_head(root, &base_ref);
    }
}

fn capture_turn_checkpoint_inner(
    thread_id: &str,
    turn_id: &str,
    root: &Path,
    checkpoint_status: &str,
) -> Result<(), WsErr> {
    if !is_git_repo(root) {
        return Ok(());
    }
    let conn = open_state_rw()?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| err(e.to_string()))?;

    // Turns with no recorded row (or an existing real checkpoint) are not
    // recaptured. A `provider-diff:` row is only a live placeholder: terminal
    // capture reuses its turn count and retires its throwaway ref below.
    let existing: Option<(Option<i64>, Option<String>)> = conn
        .query_row(
            "SELECT checkpoint_turn_count, checkpoint_ref FROM projection_turns \
             WHERE thread_id = ?1 AND turn_id = ?2",
            params![thread_id, turn_id],
            |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .ok();
    let existing_ref = existing
        .as_ref()
        .and_then(|(_, reference)| reference.as_deref())
        .filter(|reference| !reference.is_empty());
    if existing_ref.is_some_and(|reference| !reference.starts_with("provider-diff:")) {
        return Ok(());
    }
    let live_revision = existing_ref.and_then(|reference| reference.strip_prefix("provider-diff:"));

    let prev_count = latest_turn_count(&conn, thread_id);
    let turn_count = existing
        .as_ref()
        .and_then(|(count, _)| *count)
        .unwrap_or(prev_count + 1);
    let reference = ref_for_turn(thread_id, turn_count);
    let commit = capture(root, &reference)?;
    let Some(_commit) = commit else {
        return Ok(());
    };

    // The first turn's immutable submit-time baseline is the canonical
    // full-thread anchor. A crash can leave that first turn orphaned after it
    // already allocated a live checkpoint count, so the anchor lookup must use
    // the thread's first baseline rather than only the current capture.
    let turn_start_ref = ref_for_turn_start(thread_id, turn_id);
    let turn_start_exists = checkpoint_ref_exists(root, &turn_start_ref);
    ensure_thread_base_checkpoint(&conn, root, thread_id, turn_id, turn_count);

    let prev_ref = ref_for_turn(thread_id, turn_count - 1);
    let from_ref = if turn_start_exists {
        turn_start_ref
    } else {
        prev_ref
    };
    let baseline_exists = checkpoint_ref_exists(root, &from_ref);
    let effective_checkpoint_status = if baseline_exists {
        checkpoint_status
    } else {
        "missing"
    };
    let diff = diff_refs(root, &from_ref, &reference).unwrap_or_default();
    let diff_ignore_whitespace =
        diff_refs_with_options(root, &from_ref, &reference, true).unwrap_or_default();
    let files = json!(changed_files(root, &from_ref, &reference));
    let now = crate::todo::iso_now_ms();
    let turn_diff_blob = encode_diff_blob(&diff, &diff_ignore_whitespace);
    let full_diff_blob = if turn_count > 1 {
        // Refresh the full-thread range cheaply: previous full diff plus this
        // turn's diff concatenated is not valid unified-diff arithmetic, so
        // recompute against the base ref when it exists.
        let base_ref = ref_for_turn(thread_id, 0);
        diff_refs(root, &base_ref, &reference).map(|full| {
            let full_ignore = diff_refs_with_options(root, &base_ref, &reference, true)
                .unwrap_or_default();
            encode_diff_blob(&full, &full_ignore)
        })
    } else {
        Some(turn_diff_blob.clone())
    };
    publish_terminal_checkpoint_projection(
        &conn,
        thread_id,
        turn_id,
        turn_count,
        &reference,
        effective_checkpoint_status,
        &files,
        &turn_diff_blob,
        full_diff_blob.as_deref(),
        &now,
    )?;
    if let Some(revision) = live_revision {
        delete_checkpoint_ref(root, &ref_for_turn_live(thread_id, turn_id, revision));
    }
    Ok(())
}


fn stamp_projection_hot(conn: &Connection, sequence: i64) -> Result<(), WsErr> {
    conn.execute(
        "INSERT INTO projection_state \
         (projector, last_applied_sequence, updated_at) \
         VALUES ('projection.hot', ?1, ?2) \
         ON CONFLICT(projector) DO UPDATE SET \
           last_applied_sequence = MAX(projection_state.last_applied_sequence, excluded.last_applied_sequence), \
           updated_at = excluded.updated_at",
        params![sequence, crate::todo::iso_now_ms()],
    )
    .map_err(|e| err(format!("stamp live checkpoint projection cursor: {e}")))?;
    Ok(())
}

/// Persist one checkpoint diff as a real event before advancing the hot
/// projection cursor. Thread subscriptions use that cursor as an event-log
/// offset, so the cursor must always point at an actual journaled event.
fn append_turn_diff_event_in_transaction(
    conn: &Connection,
    thread_id: &str,
    turn_id: &str,
    turn_count: i64,
    checkpoint_ref: &str,
    status: &str,
    files: &Value,
    assistant_message_id: Option<&str>,
) -> Result<i64, WsErr> {
    let occurred_at = crate::todo::iso_now_ms();
    crate::acp_runner::append_event_in_transaction(
        conn,
        thread_id,
        "thread.turn-diff-completed",
        &occurred_at,
        json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "checkpointTurnCount": turn_count,
            "checkpointRef": checkpoint_ref,
            "status": status,
            "files": files,
            "assistantMessageId": assistant_message_id,
            "completedAt": occurred_at,
        }),
    )?;
    conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map_err(|e| err(format!("read checkpoint event sequence: {e}")))
}

fn insert_checkpoint_diff_blob(
    conn: &Connection,
    thread_id: &str,
    from: i64,
    to: i64,
    diff_text: &str,
    now: &str,
) -> Result<(), WsErr> {
    conn.execute(
        "INSERT OR REPLACE INTO checkpoint_diff_blobs \
         (thread_id, from_turn_count, to_turn_count, diff, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![thread_id, from, to, diff_text, now],
    )
    .map_err(|e| err(format!("diff blob: {e}")))?;
    Ok(())
}

/// Publish the terminal checkpoint projection, fallback blobs, journal event
/// and snapshot cursor as one durable commit, mirroring the upstream
/// `thread.turn.diff.complete` command boundary.
fn publish_terminal_checkpoint_projection(
    conn: &Connection,
    thread_id: &str,
    turn_id: &str,
    turn_count: i64,
    reference: &str,
    checkpoint_status: &str,
    files: &Value,
    turn_diff_blob: &str,
    full_diff_blob: Option<&str>,
    now: &str,
) -> Result<(), WsErr> {
    let _ = conn.execute_batch("PRAGMA busy_timeout = 5000;");
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| err(format!("begin terminal checkpoint publication: {e}")))?;
    let publication = (|| {
        let updated = conn
            .execute(
                "UPDATE projection_turns SET checkpoint_turn_count = ?3, checkpoint_ref = ?4, \
                 checkpoint_status = ?6, checkpoint_files_json = ?5 \
                 WHERE thread_id = ?1 AND turn_id = ?2",
                params![
                    thread_id,
                    turn_id,
                    turn_count,
                    reference,
                    files.to_string(),
                    checkpoint_status
                ],
            )
            .map_err(|e| err(format!("checkpoint projection: {e}")))?;
        if updated == 0 {
            return Err(err("checkpoint projection missing turn row"));
        }
        insert_checkpoint_diff_blob(
            conn,
            thread_id,
            turn_count - 1,
            turn_count,
            turn_diff_blob,
            now,
        )?;
        if let Some(full_diff_blob) = full_diff_blob {
            insert_checkpoint_diff_blob(conn, thread_id, 0, turn_count, full_diff_blob, now)?;
        }
        let assistant_message_id: Option<String> = conn
            .query_row(
                "SELECT assistant_message_id FROM projection_turns \
                 WHERE thread_id = ?1 AND turn_id = ?2",
                params![thread_id, turn_id],
                |row| row.get(0),
            )
            .ok()
            .flatten();
        let event_sequence = append_turn_diff_event_in_transaction(
            conn,
            thread_id,
            turn_id,
            turn_count,
            reference,
            checkpoint_status,
            files,
            assistant_message_id.as_deref(),
        )?;
        stamp_projection_hot(conn, event_sequence)?;
        Ok(())
    })();
    match publication {
        Ok(()) => match conn.execute_batch("COMMIT") {
            Ok(()) => Ok(()),
            Err(error) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(err(format!("commit terminal checkpoint publication: {error}")))
            }
        },
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

/// Publish one immutable live snapshot for a running turn. The projection ref
/// stays a `provider-diff:` placeholder: the UI can count files and exact-turn
/// reads can resolve the hidden live ref, while the terminal capture remains
/// authoritative and reuses this placeholder's turn count.
fn publish_live_turn_snapshot(
    conn: &Connection,
    root: &Path,
    thread_id: &str,
    turn_id: &str,
    revision: &str,
) -> Result<bool, WsErr> {
    let row: Option<(String, Option<i64>, Option<String>)> = conn
        .query_row(
            "SELECT state, checkpoint_turn_count, checkpoint_ref FROM projection_turns \
             WHERE thread_id = ?1 AND turn_id = ?2",
            params![thread_id, turn_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .ok();
    let Some((state, existing_count, existing_ref)) = row else {
        return Ok(false);
    };
    if state != "running" {
        return Ok(false);
    }
    let existing_ref = existing_ref.filter(|reference| !reference.is_empty());
    if existing_ref
        .as_deref()
        .is_some_and(|reference| !reference.starts_with("provider-diff:"))
    {
        return Ok(false);
    }
    let turn_start_ref = ref_for_turn_start(thread_id, turn_id);
    if !checkpoint_ref_exists(root, &turn_start_ref) {
        return Ok(false);
    }

    let live_ref = ref_for_turn_live(thread_id, turn_id, revision);
    let previous_revision = existing_ref
        .as_deref()
        .and_then(|reference| reference.strip_prefix("provider-diff:"));
    let Some(current_tree) = write_worktree_tree(root)? else {
        return Ok(false);
    };
    if let Some(previous) = previous_revision {
        let previous_ref = ref_for_turn_live(thread_id, turn_id, previous);
        let previous_tree = git_stdout(
            root,
            [
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{previous_ref}^{{tree}}"),
            ]
            .as_slice(),
        );
        if previous_tree.as_deref() == Some(current_tree.as_str()) {
            // Polling is only the trigger, not a reason to emit a new event:
            // an unchanged tree would otherwise spam subscribers and allocate
            // fresh immutable refs for the same snapshot every interval.
            return Ok(false);
        }
    }
    let baseline_tree = git_stdout(
        root,
        [
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{turn_start_ref}^{{tree}}"),
        ]
        .as_slice(),
    );
    if baseline_tree.as_deref() == Some(current_tree.as_str()) {
        // Polling must not accrete one unreachable checkpoint commit per
        // second while the tree is unchanged. When a previous live snapshot
        // existed, point the new immutable live ref at the already-captured
        // baseline commit so the UI can observe that the edits were reverted.
        if previous_revision.is_none() {
            return Ok(false);
        }
        let Some(baseline_commit) = ref_commit(root, &turn_start_ref) else {
            return Ok(false);
        };
        let update = git(root, &["update-ref", &live_ref, &baseline_commit], None)?;
        if !update.status.success() {
            return Err(err(format!(
                "live update-ref failed: {}",
                String::from_utf8_lossy(&update.stderr).trim()
            )));
        }
    } else if commit_worktree_tree(root, &current_tree, &live_ref)?.is_none() {
        return Ok(false);
    }
    let files = changed_files(root, &turn_start_ref, &live_ref);
    if files.is_empty() && previous_revision.is_none() {
        delete_checkpoint_ref(root, &live_ref);
        return Ok(false);
    }

    let turn_count = existing_count.unwrap_or_else(|| latest_turn_count(conn, thread_id) + 1);
    let files_value = json!(files);
    let files_json = files_value.to_string();
    // The projection row, journal event, and snapshot cursor are one durable
    // publication. If journaling fails, rolling back the row lets a later poll
    // retry; otherwise the unchanged-tree fast path would suppress that retry
    // forever and subscribers would never learn about the snapshot.
    let _ = conn.execute_batch("PRAGMA busy_timeout = 5000;");
    if let Err(error) = conn.execute_batch("BEGIN IMMEDIATE") {
        delete_checkpoint_ref(root, &live_ref);
        return Err(err(format!("begin live checkpoint publication: {error}")));
    }
    let publication: Result<bool, WsErr> = (|| {
        let updated = conn
            .execute(
                "UPDATE projection_turns SET checkpoint_turn_count = ?3, checkpoint_ref = ?4, \
                 checkpoint_status = 'missing', checkpoint_files_json = ?5 \
                 WHERE thread_id = ?1 AND turn_id = ?2 AND state = 'running' \
                   AND (checkpoint_ref IS NULL OR checkpoint_ref = '' OR checkpoint_ref LIKE 'provider-diff:%')",
                params![
                    thread_id,
                    turn_id,
                    turn_count,
                    format!("provider-diff:{revision}"),
                    files_json
                ],
            )
            .map_err(|error| err(format!("live checkpoint projection: {error}")))?;
        if updated == 0 {
            return Ok(false);
        }
        let live_checkpoint_ref = format!("provider-diff:{revision}");
        let event_sequence = append_turn_diff_event_in_transaction(
            conn,
            thread_id,
            turn_id,
            turn_count,
            &live_checkpoint_ref,
            "missing",
            &files_value,
            None,
        )?;
        stamp_projection_hot(conn, event_sequence)?;
        Ok(true)
    })();
    match publication {
        Ok(true) => {
            if let Err(error) = conn.execute_batch("COMMIT") {
                let _ = conn.execute_batch("ROLLBACK");
                delete_checkpoint_ref(root, &live_ref);
                return Err(err(format!("commit live checkpoint publication: {error}")));
            }
        }
        Ok(false) => {
            let _ = conn.execute_batch("ROLLBACK");
            delete_checkpoint_ref(root, &live_ref);
            return Ok(false);
        }
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK");
            delete_checkpoint_ref(root, &live_ref);
            return Err(error);
        }
    }
    if let Some(previous) = previous_revision {
        if previous != revision {
            delete_checkpoint_ref(root, &ref_for_turn_live(thread_id, turn_id, previous));
        }
    }
    Ok(true)
}

fn capture_live_running_turns_once() {
    let Ok(conn) = open_state_rw() else {
        return;
    };
    let _ = conn.execute_batch("PRAGMA busy_timeout = 5000;");
    let rows: Vec<(String, String)> = conn
        .prepare(
            "SELECT thread_id, turn_id FROM projection_turns \
             WHERE state = 'running' AND turn_id IS NOT NULL",
        )
        .and_then(|mut stmt| {
            let rows = stmt
                .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .unwrap_or_default();
    for (thread_id, turn_id) in rows {
        let Some(cwd) = crate::orchestration_engine::resolve_thread_workspace_cwd(&conn, &thread_id)
        else {
            continue;
        };
        let root = PathBuf::from(cwd);
        let revision = crate::orchestration_engine::uuid_v4();
        let _guard = CHECKPOINT_CAPTURE_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(error) = publish_live_turn_snapshot(
            &conn,
            &root,
            &thread_id,
            &turn_id,
            &revision,
        ) {
            eprintln!("live checkpoint capture failed for {thread_id}/{turn_id}: {}", error.0);
        }
    }
}

/// Start the provider-independent live checkpoint reactor. It polls running
/// turns rather than trusting provider-specific item events, matching the
/// user-visible upstream behavior for providers that do not stream their own
/// unified diffs. Terminal captures stay synchronous and authoritative.
pub(crate) fn ensure_live_reactor() {
    LIVE_REACTOR_ONCE.call_once(|| {
        std::thread::spawn(|| loop {
            std::thread::sleep(LIVE_TURN_DIFF_POLL);
            capture_live_running_turns_once();
        });
    });
}

/// Capture a ref whose tree is exactly HEAD's tree (the pre-turn base state).
fn capture_tree_at_head(cwd: &Path, reference: &str) -> Result<Option<String>, WsErr> {
    if ref_commit(cwd, reference).is_some() {
        return Ok(ref_commit(cwd, reference));
    }
    let Some(head) = head_commit(cwd) else {
        return Ok(None);
    };
    let tree = git_stdout(cwd, &["rev-parse", "--verify", "--quiet", "HEAD^{tree}"])
        .filter(|v| !v.is_empty());
    let Some(tree_id) = tree else {
        return Ok(None);
    };
    let message = checkpoint_message(cwd, "synara checkpoint base", &head)?;
    let commit = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["commit-tree", &tree_id, "-p", &head, "-m", &message])
        .env("GIT_AUTHOR_NAME", "Synara")
        .env("GIT_AUTHOR_EMAIL", "synara@users.noreply.github.com")
        .env("GIT_COMMITTER_NAME", "Synara")
        .env("GIT_COMMITTER_EMAIL", "synara@users.noreply.github.com")
        .output()
        .map_err(|e| err(format!("commit-tree spawn: {e}")))?;
    if !commit.status.success() {
        return Ok(None);
    }
    let commit_id = String::from_utf8_lossy(&commit.stdout).trim().to_string();
    let update = git(cwd, &["update-ref", reference, &commit_id], None)?;
    if !update.status.success() {
        return Ok(None);
    }
    Ok(Some(commit_id))
}

/// Restore the worktree to the checkpoint recorded for `turn_count`, then
/// report completion through the internal command channel so the projection
/// lifecycle matches upstream (`checkpoint.revert.succeeded` /
/// `.failed` activities). Runs off the caller thread.
/// Upstream File Undo: reverse-patch the turn's authored diff onto the
/// current worktree without touching the conversation, then recapture the
/// checkpoint so later diffs reflect the undo.
fn undo_files_inner(thread_id: &str, turn_count: i64, root: &Path) -> Result<(), WsErr> {
    let reference = ref_for_turn(thread_id, turn_count);
    if ref_commit(root, &reference).is_none() {
        return Err(err(format!(
            "Filesystem checkpoints for turn {turn_count} are unavailable."
        )));
    }
    validate_checkpoint_workspace(root, &reference)?;

    // Same baseline selection as capture: the immutable turn-start checkpoint
    // when resolvable, otherwise the previous turn's terminal checkpoint.
    let conn = open_state_rw()?;
    let turn_id: Option<String> = conn
        .query_row(
            "SELECT turn_id FROM projection_turns              WHERE thread_id = ?1 AND checkpoint_turn_count = ?2 AND turn_id IS NOT NULL              ORDER BY requested_at LIMIT 1",
            params![thread_id, turn_count],
            |r| r.get(0),
        )
        .ok();
    drop(conn);
    let turn_start_ref = turn_id
        .as_deref()
        .map(|tid| ref_for_turn_start(thread_id, tid));
    let from_ref = match turn_start_ref {
        Some(reference) if checkpoint_ref_exists(root, &reference) => reference,
        _ => ref_for_turn(thread_id, turn_count - 1),
    };
    if ref_commit(root, &from_ref).is_none() {
        return Err(err(format!(
            "Starting checkpoint for turn {turn_count} is unavailable."
        )));
    }

    let reversed = reverse_checkpoint_diff(root, &from_ref, &reference)?;
    if !reversed {
        return Err(err(format!(
            "Filesystem checkpoints for turn {turn_count} are unavailable."
        )));
    }
    // Upstream recaptures the target checkpoint after the undo so subsequent
    // turn diffs build on the reversed state. Plain `capture`/`commit_worktree_tree`
    // no-op when the ref already exists, so this must use the force variant —
    // otherwise the checkpoint keeps the pre-undo state, the turn diff never
    // clears and the change card stays pending forever.
    let Some(tree_id) = write_worktree_tree(root)? else {
        return Err(err("File undo completed but the workspace could not be snapshotted."));
    };
    let _ = commit_worktree_tree_force(root, &tree_id, &reference)?
        .ok_or_else(|| err("File undo completed but the checkpoint recapture failed."))?;

    // Publish the recomputed diff/files exactly like a terminal capture:
    // without the projection update and journaled turn-diff-completed event
    // subscribers never learn the undo finished.
    if let Some(turn_id) = &turn_id {
        let conn = open_state_rw()?;
        let diff = diff_refs(root, &from_ref, &reference).unwrap_or_default();
        let diff_ignore_whitespace =
            diff_refs_with_options(root, &from_ref, &reference, true).unwrap_or_default();
        let files = json!(changed_files(root, &from_ref, &reference));
        let now = crate::todo::iso_now_ms();
        let turn_diff_blob = encode_diff_blob(&diff, &diff_ignore_whitespace);
        let full_diff_blob = if turn_count > 1 {
            let base_ref = ref_for_turn(thread_id, 0);
            diff_refs(root, &base_ref, &reference).map(|full| {
                let full_ignore = diff_refs_with_options(root, &base_ref, &reference, true)
                    .unwrap_or_default();
                encode_diff_blob(&full, &full_ignore)
            })
        } else {
            Some(turn_diff_blob.clone())
        };
        publish_terminal_checkpoint_projection(
            &conn,
            thread_id,
            turn_id,
            turn_count,
            &reference,
            "ready",
            &files,
            &turn_diff_blob,
            full_diff_blob.as_deref(),
            &now,
        )?;
    }
    Ok(())
}

/// Reverse-patching mutates the worktree and the shared checkpoint refs, so
/// concurrent file undos must never overlap — and because undo diffs are
/// computed against contiguous checkpoint states, they must run in submission
/// order (the change card submits newest-first). The upstream reactor gets
/// both guarantees for free from per-thread command serialization; the Rust
/// runtime spawns work off-thread instead, hence this FIFO queue drained by a
/// single worker.
static UNDO_FILES_QUEUE: std::sync::Mutex<std::collections::VecDeque<(String, i64, PathBuf)>> =
    std::sync::Mutex::new(std::collections::VecDeque::new());
static UNDO_FILES_WORKER_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn spawn_undo_files(
    thread_id: String,
    turn_count: i64,
    root: PathBuf,
) {
    UNDO_FILES_QUEUE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push_back((thread_id, turn_count, root));
    if UNDO_FILES_WORKER_ACTIVE.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    std::thread::spawn(|| loop {
        let job = UNDO_FILES_QUEUE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pop_front();
        let Some((thread_id, turn_count, root)) = job else {
            let empty = {
                let queue = UNDO_FILES_QUEUE
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let empty = queue.is_empty();
                if empty {
                    UNDO_FILES_WORKER_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);
                }
                empty
            };
            if empty {
                return;
            }
            continue;
        };
        run_undo_files_job(thread_id, turn_count, root);
    });
}

fn run_undo_files_job(thread_id: String, turn_count: i64, root: PathBuf) {
    {
        let outcome = undo_files_inner(&thread_id, turn_count, &root);
        let mut command = serde_json::Map::new();
        command.insert(
            "commandId".into(),
            json!(format!("undo-files:{thread_id}:{turn_count}:{}", uuid_v4())),
        );
        command.insert("threadId".into(), json!(thread_id.clone()));
        command.insert("createdAt".into(), json!(crate::todo::iso_now_ms()));
        match outcome {
            Ok(()) => {
                command.insert("type".into(), json!("thread.activity.append"));
                command.insert(
                    "activity".into(),
                    json!({
                        "id": uuid_v4(),
                        "tone": "info",
                        "kind": "checkpoint.revert.succeeded",
                        "summary": "File undo completed",
                        "payload": {"turnCount": turn_count, "scope": "files"},
                        "turnId": null,
                        "createdAt": crate::todo::iso_now_ms(),
                    }),
                );
            }
            Err(e) => {
                command.insert("type".into(), json!("thread.activity.append"));
                command.insert(
                    "activity".into(),
                    json!({
                        "id": uuid_v4(),
                        "tone": "error",
                        "kind": "checkpoint.revert.failed",
                        "summary": format!("File undo failed: {}", e.0),
                        "payload": {"turnCount": turn_count, "scope": "files", "error": e.0},
                        "turnId": null,
                        "createdAt": crate::todo::iso_now_ms(),
                    }),
                );
            }
        }
        let _ = crate::orchestration_engine::handle(
            "orchestration.dispatchCommand",
            &serde_json::Value::Object(command),
        );
    }
}

pub(crate) fn spawn_revert(
    thread_id: String,
    turn_count: i64,
    root: PathBuf,
    revert_event_id: &str,
) {
    let revert_event_id = revert_event_id.to_string();
    std::thread::spawn(move || {
        let outcome = revert_inner(&thread_id, turn_count, &root);
        let now = crate::todo::iso_now_ms();
        let mut command = serde_json::Map::new();
        command.insert("type".into(), json!("thread.revert.complete"));
        command.insert(
            "commandId".into(),
            json!(format!(
            "server:checkpoint-revert-complete:{revert_event_id}"
        )),
        );
        command.insert("threadId".into(), json!(thread_id));
        command.insert("createdAt".into(), json!(now));
        command.insert("turnCount".into(), json!(turn_count));
        match outcome {
            Ok(rescue_ref) => {
                if let Some(rescue_ref) = rescue_ref {
                    command.insert("rescueRef".into(), json!(rescue_ref));
                }
                let _ = crate::orchestration_engine::handle(
                    "orchestration.dispatchCommand",
                    &serde_json::Value::Object(command),
                );
            }
            Err(e) => {
                let mut fail = serde_json::Map::new();
                fail.insert("type".into(), json!("thread.activity.append"));
                fail.insert(
                    "commandId".into(),
                    json!(format!("revert-failed:{thread_id}:{turn_count}")),
                );
                fail.insert("threadId".into(), json!(thread_id.clone()));
                fail.insert("createdAt".into(), json!(crate::todo::iso_now_ms()));
                fail.insert(
                    "activity".into(),
                    json!({
                        "id": uuid_v4(),
                        "tone": "error",
                        "kind": "checkpoint.revert.failed",
                        "summary": "Checkpoint revert failed",
                        "payload": {"turnCount": turn_count, "error": e.0},
                        "turnId": null,
                        "createdAt": crate::todo::iso_now_ms(),
                    }),
                );
                let _ = crate::orchestration_engine::handle(
                    "orchestration.dispatchCommand",
                    &serde_json::Value::Object(fail),
                );
            }
        }
    });
}

fn restore_scoped_worktree(root: &Path, reference: &str) -> Result<(), WsErr> {
    // Upstream `restoreCheckpoint` is intentionally pathspec-scoped to the
    // thread cwd. A monorepo package thread must not rewrite sibling packages
    // merely because its checkpoint tree does not track their live edits.
    let restore = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "restore",
            "--source",
            reference,
            "--worktree",
            "--staged",
            "--",
            ".",
        ])
        .output()
        .map_err(|e| err(format!("restore spawn: {e}")))?;
    if !restore.status.success() {
        let stderr = String::from_utf8_lossy(&restore.stderr);
        // An empty package scope has no tracked paths for Git to restore, but
        // the checkpoint is still meaningful: files created after it must be
        // cleaned below. Treat only Git's unmatched-pathspec case as empty.
        let unmatched_pathspec = stderr.contains("did not match any file(s) known to git");
        if !unmatched_pathspec {
            return Err(err(format!("git restore failed: {}", stderr.trim())));
        }
    }
    let clean = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["clean", "-fd", "--", "."])
        .output()
        .map_err(|e| err(format!("clean spawn: {e}")))?;
    if !clean.status.success() {
        let stderr = String::from_utf8_lossy(&clean.stderr);
        // In a package scope whose only matching paths are untracked, Git can
        // remove them all and then fail while trying to remove the scoped cwd
        // itself. That final "./" warning is benign; real removal failures
        // carry other output and still abort the revert.
        let only_scoped_root_warning = stderr
            .lines()
            .filter(|line| !line.trim().is_empty())
            .all(|line| line.trim() == "warning: failed to remove ./: Invalid argument");
        if !only_scoped_root_warning {
            return Err(err(format!("git clean failed: {}", stderr.trim())));
        }
    }
    if head_commit(root).is_some() {
        let reset = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(["reset", "--quiet", "--", "."])
            .output()
            .map_err(|e| err(format!("reset spawn: {e}")))?;
        if !reset.status.success() {
            return Err(err(format!(
                "git reset failed: {}",
                String::from_utf8_lossy(&reset.stderr).trim()
            )));
        }
    }
    Ok(())
}

fn restore_with_rescue_compensation(
    root: &Path,
    reference: &str,
    rescue: &str,
) -> Result<(), WsErr> {
    if let Err(restore_error) = restore_scoped_worktree(root, reference) {
        return match restore_scoped_worktree(root, rescue) {
            Ok(()) => {
                delete_checkpoint_ref(root, rescue);
                Err(err(format!(
                    "Filesystem restore failed and the workspace was put back: {}",
                    restore_error.0
                )))
            }
            Err(compensation_error) => Err(err(format!(
                "Filesystem restore failed and the workspace could not be put back ({}). The pre-revert snapshot is kept at {}. Restore error: {}",
                compensation_error.0, rescue, restore_error.0
            ))),
        };
    }
    Ok(())
}

fn rollback_provider_conversation_after_revert(
    thread_id: &str,
    num_turns: i64,
) -> Result<bool, WsErr> {
    if num_turns < 1 {
        return Ok(false);
    }
    let conn = open_state_rw()?;
    let provider: Option<String> = conn
        .query_row(
            "SELECT provider_name FROM projection_thread_sessions WHERE thread_id = ?1",
            params![thread_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten();
    drop(conn);
    match provider.as_deref() {
        Some("codex") => crate::codex_runner::rollback_thread(thread_id, num_turns),
        Some("opencode") => crate::opencode_runner::rollback_thread(thread_id, num_turns),
        _ => Ok(false),
    }
}

fn revert_inner(thread_id: &str, turn_count: i64, root: &Path) -> Result<Option<String>, WsErr> {
    let reference = ref_for_turn(thread_id, turn_count);
    if ref_commit(root, &reference).is_none() {
        return Err(err(format!("checkpoint ref {reference} not found")));
    }
    validate_checkpoint_workspace(root, &reference)?;
    // Rescue snapshot of the pre-revert worktree, mirroring upstream
    // revert-rescue refs: if the restore itself fails midway, the user's
    // pre-revert state is recoverable from the hidden ref.
    let rescue = format!(
        "{REFS_PREFIX}/{}/revert-rescue/{}",
        thread_token(thread_id),
        uuid_v4()
    );
    match capture(root, &rescue) {
        Ok(Some(_)) => {}
        Ok(None) => {
            return Err(err(
                "The pre-revert workspace snapshot could not be captured, so the revert was refused",
            ));
        }
        Err(e) => {
            return Err(err(format!(
                "The pre-revert workspace snapshot could not be captured, so the revert was refused: {}",
                e.0
            )));
        }
    }

    restore_with_rescue_compensation(root, &reference, &rescue)?;

    let current_turn_count = open_state_rw()
        .map(|conn| latest_turn_count(&conn, thread_id))
        .unwrap_or(turn_count);
    let rolled_back_turns = (current_turn_count - turn_count).max(0);
    let provider: Option<String> = open_state_rw()
        .ok()
        .and_then(|conn| {
            conn.query_row(
                "SELECT provider_name FROM projection_thread_sessions WHERE thread_id = ?1",
                params![thread_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .ok()
            .flatten()
        });
    let rollback_result = rollback_provider_conversation_after_revert(thread_id, rolled_back_turns);
    if let Err(rollback_error) = rollback_result {
        return match restore_scoped_worktree(root, &rescue) {
            Ok(()) => {
                delete_checkpoint_ref(root, &rescue);
                Err(err(format!(
                    "Conversation rollback failed and the workspace was put back: {}",
                    rollback_error.0
                )))
            }
            Err(compensation_error) => Err(err(format!(
                "Conversation rollback failed and the workspace could not be put back ({}). The pre-revert snapshot is kept at {}. Provider error: {}",
                compensation_error.0, rescue, rollback_error.0
            ))),
        };
    }

    // Restart-session providers (claude, omp, droid) cannot rewind natively:
    // their cursor clearing and bootstrap marking commit atomically with the
    // transcript pruning in `thread.revert.complete` rather than here, so a
    // crash mid-revert cannot split durable state.
    let restart_session = matches!(
        provider.as_deref(),
        Some("claudeAgent") | Some("claude") | Some("omp") | Some("droid")
    );

    // Domain state is authoritative, so the rescue ref is dropped only once
    // the completion command has committed (see `thread.revert.complete`).
    // Providers without rollback coverage in the Rust port keep the hidden
    // rescue as a safety copy.
    if rolled_back_turns == 0 || provider.as_deref() == Some("codex") || restart_session {
        Ok(Some(rescue))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn temp_repo() -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir =
            std::env::temp_dir().join(format!("synara-ckpt-test-{}-{unique}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?}: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "test@test"]);
        run(&["config", "user.name", "Test"]);
        std::fs::write(dir.join("a.txt"), "one").unwrap();
        run(&["add", "."]);
        run(&["commit", "-q", "-m", "init"]);
        dir
    }

    fn add_linked_worktree(dir: &Path, linked: &Path) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["worktree", "add", "-q", "--detach"])
            .arg(linked)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git worktree add: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn replace_checkpoint_message(cwd: &Path, reference: &str, message: String) {
        let tree = git_stdout(cwd, &["show", "-s", "--format=%T", reference]).unwrap();
        let parent = git_stdout(cwd, &["show", "-s", "--format=%P", reference]).unwrap_or_default();
        let mut command = Command::new("git");
        command
            .arg("-C")
            .arg(cwd)
            .args(["commit-tree", &tree])
            .env("GIT_AUTHOR_NAME", "Synara")
            .env("GIT_AUTHOR_EMAIL", "synara@users.noreply.github.com")
            .env("GIT_COMMITTER_NAME", "Synara")
            .env("GIT_COMMITTER_EMAIL", "synara@users.noreply.github.com");
        if !parent.is_empty() {
            command.args(["-p", parent.trim()]);
        }
        let output = command.args(["-m", &message]).output().unwrap();
        assert!(
            output.status.success(),
            "git commit-tree: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let commit = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let update = Command::new("git")
            .arg("-C")
            .arg(cwd)
            .args(["update-ref", reference, &commit])
            .output()
            .unwrap();
        assert!(
            update.status.success(),
            "git update-ref: {}",
            String::from_utf8_lossy(&update.stderr)
        );
    }

    #[test]
    fn concurrent_worktree_instance_creation_returns_one_identity() {
        let dir = temp_repo();
        let mut handles = Vec::new();
        for _ in 0..12 {
            let cwd = dir.clone();
            handles.push(std::thread::spawn(move || {
                worktree_instance_id(&cwd).expect("instance id")
            }));
        }
        let ids: std::collections::HashSet<String> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(ids.len(), 1, "competing writers published different ids");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_marker_creation_does_not_block_identity() {
        let dir = temp_repo();
        let creating = dir
            .join(".git")
            .join(WORKTREE_INSTANCE_CREATING_FILE);
        std::fs::write(&creating, "partial").unwrap();
        let id = worktree_instance_id(&dir).expect("replacement instance id");

        assert!(valid_worktree_instance_id(&id), "{id}");
        assert_eq!(
            read_worktree_instance_id(&dir.join(".git").join(WORKTREE_INSTANCE_FILE)),
            Some(id)
        );
        assert_eq!(std::fs::read_to_string(&creating).unwrap(), "partial");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn creating_symlink_is_not_followed() {
        use std::os::unix::fs::symlink;

        let dir = temp_repo();
        let victim = std::env::temp_dir().join(format!(
            "synara-instance-victim-{}",
            std::process::id()
        ));
        std::fs::write(&victim, "keep").unwrap();
        symlink(
            &victim,
            dir.join(".git").join(WORKTREE_INSTANCE_CREATING_FILE),
        )
        .unwrap();

        let id = worktree_instance_id(&dir).expect("instance id");

        assert!(valid_worktree_instance_id(&id), "{id}");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "keep");
        assert!(
            read_worktree_instance_id(&dir.join(".git").join(WORKTREE_INSTANCE_FILE)).is_some()
        );
        let _ = std::fs::remove_file(&victim);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn published_identity_is_readable_when_lock_is_not_writable() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_repo();
        let id = "01234567-89ab-cdef-0123-456789abcdef";
        std::fs::write(
            dir.join(".git").join(WORKTREE_INSTANCE_FILE),
            format!("{id}\n"),
        )
        .unwrap();
        let lock = dir.join(".git").join(WORKTREE_INSTANCE_LOCK_FILE);
        std::fs::write(&lock, "").unwrap();
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o444)).unwrap();

        assert_eq!(worktree_instance_id(&dir), Some(id.to_string()));

        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600)).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn identity_can_be_created_through_read_only_shared_lock() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_repo();
        let lock = dir.join(".git").join(WORKTREE_INSTANCE_LOCK_FILE);
        std::fs::write(&lock, "").unwrap();
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o444)).unwrap();

        let id = worktree_instance_id(&dir).expect("instance id");

        assert!(valid_worktree_instance_id(&id), "{id}");
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600)).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn final_marker_symlink_is_not_followed() {
        use std::os::unix::fs::symlink;

        let dir = temp_repo();
        let victim = std::env::temp_dir().join(format!(
            "synara-instance-marker-victim-{}",
            std::process::id()
        ));
        std::fs::write(
            &victim,
            "01234567-89ab-cdef-0123-456789abcdef\n",
        )
        .unwrap();
        symlink(
            &victim,
            dir.join(".git").join(WORKTREE_INSTANCE_FILE),
        )
        .unwrap();

        assert!(worktree_instance_id(&dir).is_none());

        let _ = std::fs::remove_file(&victim);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_final_marker_is_preserved() {
        let dir = temp_repo();
        let marker = dir.join(".git").join(WORKTREE_INSTANCE_FILE);
        std::fs::write(&marker, "partial").unwrap();

        assert!(worktree_instance_id(&dir).is_none());
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "partial");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn capture_fails_closed_when_workspace_provenance_is_unwritable() {
        let dir = temp_repo();
        std::fs::create_dir(dir.join(".git").join(WORKTREE_INSTANCE_FILE)).unwrap();
        std::fs::write(dir.join("a.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);

        let error = capture(&dir, &reference).expect_err("capture without provenance refused");

        assert!(error.0.contains("provenance"), "{}", error.0);
        assert!(
            ref_commit(&dir, &reference).is_none(),
            "unscoped checkpoint ref must not be published"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn revert_refuses_checkpoint_captured_in_another_worktree() {
        let dir = temp_repo();
        let linked = PathBuf::from(format!("{}-linked", dir.display()));
        let _ = std::fs::remove_dir_all(&linked);
        add_linked_worktree(&dir, &linked);
        std::fs::write(dir.join("a.txt"), "main capture").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&dir, &reference).unwrap();
        std::fs::write(linked.join("a.txt"), "linked live").unwrap();

        let error = revert_inner("t", 1, &linked).expect_err("cross-worktree revert refused");

        assert!(error.0.contains("different git worktree"), "{}", error.0);
        assert_eq!(
            std::fs::read_to_string(linked.join("a.txt")).unwrap(),
            "linked live"
        );
        let _ = std::fs::remove_dir_all(&linked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn revert_refuses_checkpoint_after_worktree_replacement() {
        let dir = temp_repo();
        let linked = PathBuf::from(format!("{}-linked", dir.display()));
        let _ = std::fs::remove_dir_all(&linked);
        add_linked_worktree(&dir, &linked);
        std::fs::write(linked.join("a.txt"), "removed worktree capture").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&linked, &reference).unwrap();
        let remove = Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["worktree", "remove", "--force"])
            .arg(&linked)
            .output()
            .unwrap();
        assert!(
            remove.status.success(),
            "git worktree remove: {}",
            String::from_utf8_lossy(&remove.stderr)
        );
        add_linked_worktree(&dir, &linked);
        std::fs::write(linked.join("a.txt"), "replacement live").unwrap();

        let error = revert_inner("t", 1, &linked).expect_err("replacement worktree refused");

        assert!(error.0.contains("different git worktree"), "{}", error.0);
        assert_eq!(
            std::fs::read_to_string(linked.join("a.txt")).unwrap(),
            "replacement live"
        );
        let _ = std::fs::remove_dir_all(&linked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn revert_allows_checkpoint_captured_in_same_linked_worktree() {
        let dir = temp_repo();
        let linked = PathBuf::from(format!("{}-linked", dir.display()));
        let _ = std::fs::remove_dir_all(&linked);
        add_linked_worktree(&dir, &linked);
        std::fs::write(linked.join("a.txt"), "linked capture").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&linked, &reference).unwrap();
        std::fs::write(linked.join("a.txt"), "after capture").unwrap();

        revert_inner("t", 1, &linked).unwrap();

        assert_eq!(
            std::fs::read_to_string(linked.join("a.txt")).unwrap(),
            "linked capture"
        );
        let _ = std::fs::remove_dir_all(&linked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn checkpoint_restore_survives_project_relocation() {
        let dir = temp_repo();
        let moved = PathBuf::from(format!("{}-moved", dir.display()));
        let _ = std::fs::remove_dir_all(&moved);
        std::fs::write(dir.join("a.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&dir, &reference).unwrap();
        std::fs::write(dir.join("a.txt"), "after capture").unwrap();
        std::fs::rename(&dir, &moved).unwrap();

        revert_inner("t", 1, &moved).unwrap();

        assert_eq!(
            std::fs::read_to_string(moved.join("a.txt")).unwrap(),
            "captured"
        );
        let _ = std::fs::remove_dir_all(&moved);
    }

    #[test]
    fn revert_refuses_checkpoint_captured_in_another_scoped_cwd() {
        let dir = temp_repo();
        std::fs::create_dir_all(dir.join("pkg/a")).unwrap();
        std::fs::create_dir_all(dir.join("pkg/b")).unwrap();
        std::fs::write(dir.join("pkg/a/file.txt"), "base").unwrap();
        std::fs::write(dir.join("pkg/b/file.txt"), "sibling base").unwrap();
        for args in [
            vec!["add", "pkg/a/file.txt", "pkg/b/file.txt"],
            vec!["commit", "-q", "-m", "packages"],
        ] {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        }
        let package_a = dir.join("pkg/a");
        let package_b = dir.join("pkg/b");
        std::fs::write(package_a.join("file.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&package_a, &reference).unwrap();
        std::fs::write(package_b.join("file.txt"), "sibling dirty").unwrap();

        let error = revert_inner("t", 1, &package_b).expect_err("cross-cwd revert refused");

        assert!(error.0.contains("different working directory"), "{}", error.0);
        assert_eq!(
            std::fs::read_to_string(package_b.join("file.txt")).unwrap(),
            "sibling dirty"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_absolute_checkpoint_restores_after_upgrade() {
        let dir = temp_repo();
        std::fs::write(dir.join("a.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&dir, &reference).unwrap();
        let head = head_commit(&dir).unwrap_or_default();
        let message = format!(
            "synara checkpoint\n\nSynara-Head: {head}\nSynara-Workspace-Sha256: {}\nSynara-Cwd-Sha256: {}",
            legacy_absolute_checkout_hash(&dir).unwrap(),
            legacy_absolute_cwd_hash(&dir)
        );
        replace_checkpoint_message(&dir, &reference, message);
        let linked = PathBuf::from(format!("{}-linked", dir.display()));
        let _ = std::fs::remove_dir_all(&linked);
        add_linked_worktree(&dir, &linked);
        std::fs::write(dir.join("a.txt"), "after capture").unwrap();

        revert_inner("t", 1, &dir).unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.join("a.txt")).unwrap(),
            "captured"
        );
        let _ = std::fs::remove_dir_all(&linked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn transitional_relative_checkpoint_restores_after_upgrade() {
        let dir = temp_repo();
        std::fs::write(dir.join("a.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&dir, &reference).unwrap();
        let head = head_commit(&dir).unwrap_or_default();
        let message = format!(
            "synara checkpoint\n\nSynara-Head: {head}\nSynara-Workspace-Sha256: {}\nSynara-Cwd-Sha256: {}",
            legacy_relative_checkout_hash(&dir).unwrap(),
            scoped_cwd_hash(&dir).unwrap()
        );
        replace_checkpoint_message(&dir, &reference, message);
        std::fs::write(dir.join("a.txt"), "after capture").unwrap();

        revert_inner("t", 1, &dir).unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.join("a.txt")).unwrap(),
            "captured"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_checkpoint_is_ambiguous_when_multiple_worktrees_exist() {
        let dir = temp_repo();
        let linked = PathBuf::from(format!("{}-linked", dir.display()));
        let _ = std::fs::remove_dir_all(&linked);
        let tree = git_stdout(&dir, &["rev-parse", "--verify", "HEAD^{tree}"]).unwrap();
        let commit = Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["commit-tree", &tree, "-m", "legacy checkpoint"])
            .env("GIT_AUTHOR_NAME", "Synara")
            .env("GIT_AUTHOR_EMAIL", "synara@users.noreply.github.com")
            .env("GIT_COMMITTER_NAME", "Synara")
            .env("GIT_COMMITTER_EMAIL", "synara@users.noreply.github.com")
            .output()
            .unwrap();
        assert!(commit.status.success());
        let commit = String::from_utf8_lossy(&commit.stdout).trim().to_string();
        let reference = ref_for_turn("t", 1);
        let update = Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["update-ref", &reference, &commit])
            .output()
            .unwrap();
        assert!(update.status.success());
        add_linked_worktree(&dir, &linked);

        let error = revert_inner("t", 1, &dir).expect_err("ambiguous legacy revert refused");

        assert!(error.0.contains("multiple worktrees"), "{}", error.0);
        let _ = std::fs::remove_dir_all(&linked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn capture_records_hidden_ref_with_worktree_state() {
        let dir = temp_repo();
        std::fs::write(dir.join("a.txt"), "modified").unwrap();
        std::fs::write(dir.join("new.txt"), "untracked").unwrap();
        let reference = "refs/synara/checkpoints/test/turn/1";
        let commit = capture(&dir, reference).unwrap().expect("captured");
        assert_eq!(
            ref_commit(&dir, reference).as_deref(),
            Some(commit.as_str())
        );
        // The checkpoint tree carries the edit and the untracked file.
        let tree_listing = git_stdout(&dir, &["ls-tree", "-r", "--name-only", reference]).unwrap();
        assert!(tree_listing.contains("a.txt"));
        assert!(tree_listing.contains("new.txt"));
        let content = git_stdout(&dir, &["show", &format!("{reference}:a.txt")]).unwrap();
        assert_eq!(content, "modified");
        // Capture is idempotent.
        let again = capture(&dir, reference).unwrap().unwrap();
        assert_eq!(again, commit);
        // The user's index and HEAD are untouched.
        assert!(head_commit(&dir).as_deref() != Some(commit.as_str()));
        let status = git_stdout(&dir, &["status", "--porcelain"]).unwrap();
        assert!(status.contains("new.txt") || status.contains("a.txt"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn revert_inside_monorepo_package_preserves_sibling_worktree_edits() {
        let dir = temp_repo();
        std::fs::create_dir_all(dir.join("pkg/a")).unwrap();
        std::fs::create_dir_all(dir.join("pkg/b")).unwrap();
        std::fs::write(dir.join("pkg/a/file.txt"), "base").unwrap();
        std::fs::write(dir.join("pkg/b/file.txt"), "sibling base").unwrap();
        for args in [
            vec!["add", "pkg/a/file.txt", "pkg/b/file.txt"],
            vec!["commit", "-q", "-m", "packages"],
        ] {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        }
        let package = dir.join("pkg/a");
        std::fs::write(package.join("file.txt"), "captured").unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&package, &reference).unwrap();
        std::fs::write(package.join("file.txt"), "after capture").unwrap();
        std::fs::write(package.join("new-after-capture.txt"), "new").unwrap();
        std::fs::write(dir.join("pkg/b/file.txt"), "sibling dirty").unwrap();

        revert_inner("t", 1, &package).unwrap();

        assert_eq!(
            std::fs::read_to_string(package.join("file.txt")).unwrap(),
            "captured"
        );
        assert!(!package.join("new-after-capture.txt").exists());
        assert_eq!(
            std::fs::read_to_string(dir.join("pkg/b/file.txt")).unwrap(),
            "sibling dirty"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }


    #[test]
    fn revert_empty_package_scope_still_cleans_post_checkpoint_files() {
        let dir = temp_repo();
        let package = dir.join("pkg/empty");
        std::fs::create_dir_all(&package).unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&package, &reference).unwrap();
        std::fs::write(package.join("created-after.txt"), "new").unwrap();

        revert_inner("t", 1, &package).unwrap();

        assert!(!package.join("created-after.txt").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }


    #[cfg(unix)]
    #[test]
    fn restore_failure_compensates_from_rescue_ref() {
        let dir = temp_repo();
        std::fs::write(dir.join("a.txt"), "original").unwrap();
        let rescue = "refs/synara/test/rescue-compensation";
        capture(&dir, rescue).unwrap().unwrap();
        std::fs::write(dir.join("a.txt"), "post-checkpoint").unwrap();

        let failure = restore_with_rescue_compensation(
            &dir,
            "refs/synara/test/missing-target",
            rescue,
        )
        .unwrap_err();
        assert!(failure.0.contains("workspace was put back"));
        assert_eq!(
            std::fs::read_to_string(dir.join("a.txt")).unwrap(),
            "original"
        );
        assert!(ref_commit(&dir, rescue).is_none());
    }

    #[test]
    fn revert_refuses_cleanup_when_rescue_capture_fails() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_repo();
        let package = dir.join("pkg/empty");
        std::fs::create_dir_all(&package).unwrap();
        let reference = ref_for_turn("t", 1);
        capture(&package, &reference).unwrap();
        std::fs::write(package.join("created-after.txt"), "new").unwrap();
        let unreadable = package.join("unreadable.txt");
        std::fs::write(&unreadable, "secret").unwrap();
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0)).unwrap();

        let error = revert_inner("t", 1, &package).expect_err("revert refused");

        assert!(error.0.contains("pre-revert workspace snapshot"));
        assert_eq!(
            std::fs::read_to_string(package.join("created-after.txt")).unwrap(),
            "new"
        );
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o600)).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn message_start_aliases_to_turn_start_without_resnapshotting() {
        let dir = temp_repo();
        let baseline = capture_message_start(&dir, "thread", "message")
            .unwrap()
            .expect("baseline captured");
        std::fs::write(dir.join("a.txt"), "provider edit").unwrap();
        assert!(copy_message_start_to_turn_start(
            &dir, "thread", "message", "turn"
        ));
        let turn_start = ref_for_turn_start("thread", "turn");
        assert_eq!(ref_commit(&dir, &turn_start).as_deref(), Some(baseline.as_str()));
        let content = git_stdout(&dir, &["show", &format!("{turn_start}:a.txt")]).unwrap();
        assert_eq!(content, "one");
        let _ = std::fs::remove_dir_all(&dir);
    }




    #[test]
    fn checkpoint_diffs_never_invoke_external_diff_tools() {
        let dir = temp_repo();
        let marker = dir.join("external-diff-invoked");
        let script = dir.join("external-diff.sh");
        std::fs::write(
            &script,
            format!("#!/bin/sh
touch '{}'
exit 0
", marker.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let config = Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["config", "diff.external", script.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(config.status.success());
        std::fs::write(dir.join("a.txt"), "two").unwrap();
        let from = ref_for_turn("t", 1);
        let to = ref_for_turn("t", 2);
        capture(&dir, &from).unwrap();
        std::fs::write(dir.join("a.txt"), "three").unwrap();
        capture(&dir, &to).unwrap();

        let diff = diff_refs(&dir, &from, &to).unwrap();
        let _files = changed_files(&dir, &from, &to);

        assert!(diff.contains("three"));
        assert!(!marker.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }


    fn live_projection_conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE projection_turns (
              thread_id TEXT,
              turn_id TEXT,
              state TEXT,
              checkpoint_turn_count INTEGER,
              checkpoint_ref TEXT,
              checkpoint_status TEXT,
              checkpoint_files_json TEXT NOT NULL DEFAULT '[]'
            );
            CREATE TABLE projection_state (
              projector TEXT PRIMARY KEY,
              last_applied_sequence INTEGER NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE orchestration_events (
              sequence INTEGER PRIMARY KEY AUTOINCREMENT,
              event_id TEXT NOT NULL UNIQUE,
              aggregate_kind TEXT NOT NULL,
              stream_id TEXT NOT NULL,
              stream_version INTEGER NOT NULL,
              event_type TEXT NOT NULL,
              occurred_at TEXT NOT NULL,
              command_id TEXT,
              causation_event_id TEXT,
              correlation_id TEXT,
              actor_kind TEXT NOT NULL,
              payload_json TEXT NOT NULL,
              metadata_json TEXT NOT NULL
            )",
        )
        .unwrap();
        conn
    }

    fn terminal_projection_conn(include_events: bool) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE projection_turns (
              thread_id TEXT,
              turn_id TEXT,
              state TEXT,
              checkpoint_turn_count INTEGER,
              checkpoint_ref TEXT,
              checkpoint_status TEXT,
              checkpoint_files_json TEXT NOT NULL DEFAULT '[]',
              assistant_message_id TEXT
            );
            CREATE TABLE projection_state (
              projector TEXT PRIMARY KEY,
              last_applied_sequence INTEGER NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE checkpoint_diff_blobs (
              thread_id TEXT NOT NULL,
              from_turn_count INTEGER NOT NULL,
              to_turn_count INTEGER NOT NULL,
              diff TEXT NOT NULL,
              created_at TEXT NOT NULL,
              UNIQUE (thread_id, from_turn_count, to_turn_count)
            )",
        )
        .unwrap();
        if include_events {
            conn.execute_batch(
                "CREATE TABLE orchestration_events (
                  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                  event_id TEXT NOT NULL UNIQUE,
                  aggregate_kind TEXT NOT NULL,
                  stream_id TEXT NOT NULL,
                  stream_version INTEGER NOT NULL,
                  event_type TEXT NOT NULL,
                  occurred_at TEXT NOT NULL,
                  command_id TEXT,
                  causation_event_id TEXT,
                  correlation_id TEXT,
                  actor_kind TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  metadata_json TEXT NOT NULL
                )",
            )
            .unwrap();
        }
        conn
    }

    #[test]
    fn terminal_checkpoint_publication_journals_event_and_blobs_atomically() {
        let conn = terminal_projection_conn(true);
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, assistant_message_id, checkpoint_files_json) \
             VALUES ('t', 'turn', 'completed', 'assistant-1', '[]')",
            [],
        )
        .unwrap();
        let files = json!([{ "path": "a.txt", "kind": "modified" }]);

        publish_terminal_checkpoint_projection(
            &conn,
            "t",
            "turn",
            2,
            "refs/synara/checkpoints/t/turn/2",
            "ready",
            &files,
            "turn-diff",
            Some("full-diff"),
            "now",
        )
        .unwrap();

        let (count, reference, status, stored_files): (i64, String, String, String) = conn
            .query_row(
                "SELECT checkpoint_turn_count, checkpoint_ref, checkpoint_status, checkpoint_files_json \
                 FROM projection_turns WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!((count, reference.as_str(), status.as_str()), (2, "refs/synara/checkpoints/t/turn/2", "ready"));
        assert!(stored_files.contains("a.txt"));
        let blob_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM checkpoint_diff_blobs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(blob_count, 2);
        let payload_json: String = conn
            .query_row(
                "SELECT payload_json FROM orchestration_events WHERE event_type = 'thread.turn-diff-completed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let payload: Value = serde_json::from_str(&payload_json).unwrap();
        assert_eq!(payload.get("checkpointRef").and_then(Value::as_str), Some("refs/synara/checkpoints/t/turn/2"));
        assert_eq!(payload.get("status").and_then(Value::as_str), Some("ready"));
        assert_eq!(payload.get("assistantMessageId").and_then(Value::as_str), Some("assistant-1"));
        assert!(payload.get("files").and_then(Value::as_array).is_some_and(|entries| !entries.is_empty()));
        let cursor: i64 = conn
            .query_row(
                "SELECT last_applied_sequence FROM projection_state WHERE projector = 'projection.hot'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let event_sequence: i64 = conn
            .query_row("SELECT MAX(sequence) FROM orchestration_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cursor, event_sequence);
    }

    #[test]
    fn failed_terminal_checkpoint_journal_rolls_back_projection_and_blobs() {
        let conn = terminal_projection_conn(false);
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, assistant_message_id, checkpoint_files_json) \
             VALUES ('t', 'turn', 'completed', 'assistant-1', '[]')",
            [],
        )
        .unwrap();

        assert!(publish_terminal_checkpoint_projection(
            &conn,
            "t",
            "turn",
            1,
            "refs/synara/checkpoints/t/turn/1",
            "ready",
            &json!([]),
            "turn-diff",
            Some("full-diff"),
            "now",
        )
        .is_err());

        let (reference, blob_count): (Option<String>, i64) = conn
            .query_row(
                "SELECT checkpoint_ref, (SELECT COUNT(*) FROM checkpoint_diff_blobs) \
                 FROM projection_turns WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(reference, None);
        assert_eq!(blob_count, 0);
    }

    #[test]
    fn live_snapshot_publishes_provider_diff_placeholder_and_files() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::write(dir.join("a.txt"), "live edit").unwrap();
        std::fs::write(dir.join("created.txt"), "new").unwrap();

        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-1").unwrap());

        let (count, reference, status, files): (i64, String, String, String) = conn
            .query_row(
                "SELECT checkpoint_turn_count, checkpoint_ref, checkpoint_status, checkpoint_files_json \
                 FROM projection_turns WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(reference, "provider-diff:rev-1");
        assert_eq!(status, "missing");
        assert!(files.contains("created.txt"));
        let (event_count, event_type): (i64, String) = conn
            .query_row(
                "SELECT COUNT(*), COALESCE(MAX(event_type), '') FROM orchestration_events",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(event_count, 1);
        assert_eq!(event_type, "thread.turn-diff-completed");
        let cursor: i64 = conn
            .query_row(
                "SELECT last_applied_sequence FROM projection_state WHERE projector = 'projection.hot'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let event_sequence: i64 = conn
            .query_row("SELECT MAX(sequence) FROM orchestration_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cursor, event_sequence);
        assert!(checkpoint_ref_exists(
            &dir,
            &ref_for_turn_live("t", "turn", "rev-1")
        ));
        let diff = diff_refs(
            &dir,
            &baseline,
            &ref_for_turn_live("t", "turn", "rev-1"),
        )
        .unwrap();
        assert!(diff.contains("live edit"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_live_event_journal_rolls_back_projection_for_retry() {
        let dir = temp_repo();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE projection_turns (
              thread_id TEXT,
              turn_id TEXT,
              state TEXT,
              checkpoint_turn_count INTEGER,
              checkpoint_ref TEXT,
              checkpoint_status TEXT,
              checkpoint_files_json TEXT NOT NULL DEFAULT '[]'
            );
            CREATE TABLE projection_state (
              projector TEXT PRIMARY KEY,
              last_applied_sequence INTEGER NOT NULL,
              updated_at TEXT NOT NULL
            )",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::write(dir.join("a.txt"), "live edit").unwrap();

        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-err").is_err());

        let checkpoint_ref: Option<String> = conn
            .query_row(
                "SELECT checkpoint_ref FROM projection_turns WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(checkpoint_ref, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_file_names_are_lossy_but_not_dropped() {
        use std::os::unix::ffi::OsStringExt;

        let dir = temp_repo();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        let name = std::ffi::OsString::from_vec(vec![b'b', b'a', b'd', 0xff, b'.', b't', b'x', b't']);
        std::fs::write(dir.join(name), "non utf8").unwrap();
        let target = ref_for_turn("t", 1);
        capture(&dir, &target).unwrap();

        let files = changed_files(&dir, &baseline, &target);

        assert_eq!(files.len(), 1, "{files:?}");
        let path = files[0]["path"].as_str().unwrap();
        assert!(path.contains('\u{fffd}'), "{path}");
        assert_eq!(files[0]["kind"], "added");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unchanged_live_tree_does_not_publish_duplicate_events() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::write(dir.join("a.txt"), "live edit").unwrap();
        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-1").unwrap());

        assert!(!publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-2").unwrap());

        assert!(!checkpoint_ref_exists(
            &dir,
            &ref_for_turn_live("t", "turn", "rev-2")
        ));
        let events: i64 = conn
            .query_row("SELECT COUNT(*) FROM orchestration_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(events, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn superseded_live_snapshot_is_deleted_and_turn_count_reused() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::write(dir.join("a.txt"), "first").unwrap();
        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-1").unwrap());
        std::fs::write(dir.join("a.txt"), "second").unwrap();

        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-2").unwrap());

        assert!(!checkpoint_ref_exists(
            &dir,
            &ref_for_turn_live("t", "turn", "rev-1")
        ));
        assert!(checkpoint_ref_exists(
            &dir,
            &ref_for_turn_live("t", "turn", "rev-2")
        ));
        let count: i64 = conn
            .query_row(
                "SELECT checkpoint_turn_count FROM projection_turns \
                 WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }



    #[test]
    fn rename_only_live_snapshot_is_published_as_renamed() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::rename(dir.join("a.txt"), dir.join("renamed.txt")).unwrap();

        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-rename").unwrap());

        let files: String = conn
            .query_row(
                "SELECT checkpoint_files_json FROM projection_turns \
                 WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(files.contains("renamed.txt"), "{files}");
        assert!(files.contains("renamed"), "{files}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reverted_live_snapshot_publishes_empty_diff_without_new_checkpoint_commit() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();
        std::fs::write(dir.join("a.txt"), "temporary edit").unwrap();
        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-1").unwrap());
        std::fs::write(dir.join("a.txt"), "one").unwrap();

        assert!(publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-2").unwrap());

        let files: String = conn
            .query_row(
                "SELECT checkpoint_files_json FROM projection_turns \
                 WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(files, "[]");
        let live_commit = ref_commit(&dir, &ref_for_turn_live("t", "turn", "rev-2")).unwrap();
        assert_eq!(live_commit, ref_commit(&dir, &baseline).unwrap());
        assert!(diff_refs(&dir, &baseline, &ref_for_turn_live("t", "turn", "rev-2"))
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn empty_first_live_snapshot_is_not_published() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'turn', 'running', '[]')",
            [],
        )
        .unwrap();
        let baseline = ref_for_turn_start("t", "turn");
        capture(&dir, &baseline).unwrap();

        assert!(!publish_live_turn_snapshot(&conn, &dir, "t", "turn", "rev-empty").unwrap());

        assert!(!checkpoint_ref_exists(
            &dir,
            &ref_for_turn_live("t", "turn", "rev-empty")
        ));
        let reference: Option<String> = conn
            .query_row(
                "SELECT checkpoint_ref FROM projection_turns \
                 WHERE thread_id = 't' AND turn_id = 'turn'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(reference, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn terminal_turn_states_map_to_upstream_checkpoint_statuses() {
        assert_eq!(status_for_terminal_turn_state("completed"), "ready");
        assert_eq!(status_for_terminal_turn_state("interrupted"), "missing");
        assert_eq!(status_for_terminal_turn_state("cancelled"), "missing");
        assert_eq!(status_for_terminal_turn_state("error"), "error");
        assert_eq!(status_for_terminal_turn_state("failed"), "error");
    }

    #[test]
    fn diff_blob_encoding_preserves_both_whitespace_modes() {
        let encoded = encode_diff_blob("diff --git sensitive", "");
        assert_eq!(
            decode_diff_blob(&encoded, false).as_deref(),
            Some("diff --git sensitive")
        );
        assert_eq!(decode_diff_blob(&encoded, true).as_deref(), Some(""));
        assert_eq!(
            decode_diff_blob("diff --git legacy", false).as_deref(),
            Some("diff --git legacy")
        );
        assert_eq!(decode_diff_blob("diff --git legacy", true), None);
        let identical = encode_diff_blob("same", "same");
        assert_eq!(decode_diff_blob(&identical, false).as_deref(), Some("same"));
        assert_eq!(decode_diff_blob(&identical, true).as_deref(), Some("same"));
    }

    #[test]
    fn diff_refs_reports_changes_between_captures() {
        let dir = temp_repo();
        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        std::fs::write(dir.join("a.txt"), "two").unwrap();
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();
        let diff = diff_refs(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        )
        .unwrap();
        assert!(diff.contains("a.txt"), "diff missing a.txt: {diff}");
        assert!(diff.contains("+two"));
        let files = changed_files(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        );
        assert_eq!(files[0].get("path").and_then(Value::as_str), Some("a.txt"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn diff_refs_filters_externally_integrated_history() {
        // Upstream #2130: a merge that lands between two checkpoints must not
        // attribute the merged-in files to the turn; only the paths the
        // workspace itself authored may appear in the checkpoint diff.
        let dir = temp_repo();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        // A side branch committed *before* the first checkpoint: its content
        // is external to the window the two checkpoints span.
        run(&["checkout", "-b", "side"]);
        std::fs::write(dir.join("external.txt"), "external").unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "side"]);
        run(&["checkout", "-"]); // back to the starting branch, pre-checkpoint

        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        run(&["merge", "--no-ff", "--no-edit", "side"]);
        std::fs::write(dir.join("own.txt"), "authored").unwrap();
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();

        let diff = diff_refs(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        )
        .unwrap();
        assert!(
            diff.contains("own.txt"),
            "authored file missing from diff: {diff}"
        );
        assert!(
            !diff.contains("external.txt"),
            "integrated file leaked into authored diff: {diff}"
        );
        let files = changed_files(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        );
        let paths: Vec<&str> = files
            .iter()
            .filter_map(|f| f.get("path").and_then(Value::as_str))
            .collect();
        assert_eq!(paths, vec!["own.txt"], "files: {files:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn diff_refs_keeps_authored_commits_visible() {
        // The counterpart: a commit authored on HEAD between the checkpoints
        // is the turn's own work and must stay in the diff.
        let dir = temp_repo();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        std::fs::write(dir.join("committed.txt"), "mine").unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "authored in window"]);
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();
        let diff = diff_refs(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        )
        .unwrap();
        assert!(
            diff.contains("committed.txt"),
            "authored commit content missing: {diff}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reverse_checkpoint_diff_undoes_turn_edits_and_keeps_drift() {
        let dir = temp_repo();
        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        std::fs::write(dir.join("turn-work.txt"), "turn output").unwrap();
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();
        // Unrelated drift after the checkpoint: a different file the turn
        // never touched must survive the undo.
        std::fs::write(dir.join("unrelated.txt"), "newer work").unwrap();
        let reversed = reverse_checkpoint_diff(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        )
        .unwrap();
        assert!(reversed, "undo should apply");
        assert!(
            !dir.join("turn-work.txt").exists(),
            "turn-authored file should be reversed away"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("unrelated.txt")).unwrap(),
            "newer work",
            "unrelated drift must survive"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reverse_checkpoint_diff_merges_overlapping_drift_three_way() {
        let dir = temp_repo();
        let base = "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n";
        std::fs::write(dir.join("code.txt"), base).unwrap();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run(&["add", "code.txt"]);
        run(&["commit", "-m", "base content"]);
        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        // The turn edits the top of the file.
        std::fs::write(
            dir.join("code.txt"),
            base.replace("l2\n", "turn edit\n"),
        )
        .unwrap();
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();
        // The user then edits the bottom of the same file, far enough away
        // that the 3-way fallback can merge: strict reverse apply cannot
        // apply cleanly across the drifted hunks, but the fallback must undo
        // only the turn's edit. (Adjacent-line drift genuinely conflicts in
        // git and fails with the upstream invariant error instead.)
        std::fs::write(
            dir.join("code.txt"),
            base.replace("l2\n", "turn edit\n").replace("l9\n", "user edit\n"),
        )
        .unwrap();
        let reversed = reverse_checkpoint_diff(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
        )
        .unwrap();
        assert!(reversed, "3way undo should apply");
        let content = std::fs::read_to_string(dir.join("code.txt")).unwrap();
        assert!(
            !content.contains("turn edit"),
            "turn edit should be reversed: {content}"
        );
        assert!(
            content.contains("user edit"),
            "user edit must survive: {content}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn diff_refs_can_ignore_whitespace_like_upstream() {
        let dir = temp_repo();
        capture(&dir, "refs/synara/checkpoints/t/turn/0").unwrap();
        std::fs::write(dir.join("a.txt"), "  one  ").unwrap();
        capture(&dir, "refs/synara/checkpoints/t/turn/1").unwrap();
        let whitespace_sensitive = diff_refs_with_options(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
            false,
        )
        .unwrap();
        assert!(whitespace_sensitive.contains("a.txt"));
        let whitespace_insensitive = diff_refs_with_options(
            &dir,
            "refs/synara/checkpoints/t/turn/0",
            "refs/synara/checkpoints/t/turn/1",
            true,
        )
        .unwrap();
        assert_eq!(whitespace_insensitive, "");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn orphaned_first_live_checkpoint_still_supplies_thread_base() {
        let dir = temp_repo();
        let conn = live_projection_conn();
        conn.execute(
            "INSERT INTO projection_turns \
             (thread_id, turn_id, state, checkpoint_files_json) \
             VALUES ('t', 'first', 'interrupted', '[]'), \
                    ('t', 'next', 'running', '[]')",
            [],
        )
        .unwrap();
        let first_baseline = ref_for_turn_start("t", "first");
        capture(&dir, &first_baseline).unwrap();
        let next_baseline = ref_for_turn_start("t", "next");
        std::fs::write(dir.join("a.txt"), "orphaned edit").unwrap();
        capture(&dir, &next_baseline).unwrap();

        ensure_thread_base_checkpoint(&conn, &dir, "t", "next", 2);

        let base_ref = ref_for_turn("t", 0);
        assert_eq!(
            ref_commit(&dir, &base_ref),
            ref_commit(&dir, &first_baseline),
            "base must be the first turn baseline, not the second turn baseline"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn capture_tree_at_head_mirrors_head() {
        let dir = temp_repo();
        std::fs::write(dir.join("a.txt"), "dirty").unwrap();
        let reference = "refs/synara/checkpoints/t/turn/0";
        capture_tree_at_head(&dir, reference).unwrap();
        let content = git_stdout(&dir, &["show", &format!("{reference}:a.txt")]).unwrap();
        assert_eq!(
            content, "one",
            "base ref must mirror HEAD, not the dirty worktree"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
