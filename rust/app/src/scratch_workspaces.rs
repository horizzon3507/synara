//! Per-thread scratch working directories for provider sessions that start
//! before any project workspace exists, mirroring apps/server/src/scratchWorkspaces.ts.

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const SCRATCH_WORKSPACES_DIRNAME: &str = "synara-codex-workspaces";

fn sha256_hex(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        })
}

fn cache_root_for_flavor(home: &Path, beta: bool) -> PathBuf {
    #[cfg(target_os = "macos")]
    {
        home.join("Library")
            .join("Caches")
            .join(if beta { "synara-beta" } else { "synara" })
    }
    #[cfg(target_os = "windows")]
    {
        home.join("AppData")
            .join("Local")
            .join(if beta { "Synara Beta" } else { "Synara" })
            .join("Cache")
    }
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        home.join(".cache")
            .join(if beta { "synara-beta" } else { "synara" })
    }
}

fn cache_root(home: &Path) -> PathBuf {
    let beta = std::env::var("SYNARA_DESKTOP_FLAVOR").ok().as_deref() == Some("beta")
        || std::env::var("SYNARA_HOME")
            .ok()
            .and_then(|value| {
                Path::new(&value)
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
            })
            .as_deref()
            == Some(".synara-beta");
    cache_root_for_flavor(home, beta)
}

fn owner_segment(home: &Path) -> String {
    #[cfg(unix)]
    {
        let _ = home;
        // SAFETY: getuid has no failure mode and does not mutate process state.
        let uid = unsafe { libc::getuid() };
        sha256_hex(&format!("uid:{uid}"))[..16].to_string()
    }
    #[cfg(not(unix))]
    {
        sha256_hex(&home.to_string_lossy())[..16].to_string()
    }
}

fn workspace_segment(thread_id: &str) -> String {
    let mut safe_prefix: String = thread_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '-'
            }
        })
        .collect();
    while safe_prefix.starts_with('.') {
        safe_prefix.remove(0);
    }
    safe_prefix = safe_prefix.chars().take(64).collect();
    if safe_prefix.is_empty() {
        safe_prefix = "thread".to_string();
    }
    let digest = &sha256_hex(thread_id)[..12];
    format!("{safe_prefix}-{digest}")
}

fn scratch_workspaces_root_in_home(home: &Path) -> PathBuf {
    cache_root(home)
        .join(format!(".synara-{}", owner_segment(home)))
        .join(SCRATCH_WORKSPACES_DIRNAME)
}

pub(crate) fn scratch_workspace_path(thread_id: &str, home: &Path) -> PathBuf {
    scratch_workspaces_root_in_home(home).join(workspace_segment(thread_id))
}

/// The shared private root containing every per-thread scratch workspace.
/// This does not create anything; callers that serve files only allowlist it
/// when it already exists.
pub(crate) fn scratch_workspaces_root() -> Option<PathBuf> {
    home_dir().map(|home| scratch_workspaces_root_in_home(&home))
}

#[cfg(unix)]
fn existing_private_dir(path: &Path) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    metadata.is_dir()
        && !metadata.file_type().is_symlink()
        && metadata.uid() == unsafe { libc::getuid() }
        && metadata.permissions().mode() & 0o777 == 0o700
}

#[cfg(not(unix))]
fn existing_private_dir(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
        .unwrap_or(false)
}

fn existing_thread_workspace_in_home(thread_id: &str, home: &Path) -> Option<PathBuf> {
    let cache = cache_root(home);
    let owner_container = cache.join(format!(".synara-{}", owner_segment(home)));
    let root = scratch_workspaces_root_in_home(home);
    let workspace = root.join(workspace_segment(thread_id));
    for path in [&cache, &owner_container, &root, &workspace] {
        if !existing_private_dir(path) {
            return None;
        }
    }
    Some(workspace)
}

/// Return the thread scratch cwd only when it already exists as a valid
/// private workspace. Unlike `ensure_thread_workspace`, this never creates a
/// directory merely because a read or checkpoint operation looked at a chat.
pub(crate) fn existing_thread_workspace(thread_id: &str) -> Option<PathBuf> {
    let home = home_dir()?;
    existing_thread_workspace_in_home(thread_id, &home)
}

#[cfg(unix)]
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};

    if let Ok(metadata) = std::fs::symlink_metadata(path) {
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "scratch path is not an owned real directory",
            ));
        }
        if metadata.uid() != unsafe { libc::getuid() } {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "scratch path is owned by another user",
            ));
        }
    } else {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
    }
    let mut permissions = std::fs::metadata(path)?.permissions();
    permissions.set_mode(0o700);
    std::fs::set_permissions(path, permissions)
}

#[cfg(not(unix))]
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    if let Ok(metadata) = std::fs::symlink_metadata(path) {
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "scratch path is not a real directory",
            ));
        }
    } else {
        std::fs::create_dir_all(path)?;
    }
    Ok(())
}

/// Create or repair the private scratch cwd for a thread. Returning None is
/// safer than falling back to the user's home directory: a folderless chat
/// must never execute an agent in the whole home folder.
fn ensure_thread_workspace_in_home(thread_id: &str, home: &Path) -> Option<PathBuf> {
    let cache = cache_root(home);
    let owner_container = cache.join(format!(".synara-{}", owner_segment(home)));
    let root = scratch_workspaces_root_in_home(home);
    let workspace = root.join(workspace_segment(thread_id));
    for path in [&cache, &owner_container, &root, &workspace] {
        ensure_private_dir(path).ok()?;
    }
    Some(workspace)
}

pub(crate) fn ensure_thread_workspace(thread_id: &str) -> Option<PathBuf> {
    let home = home_dir()?;
    ensure_thread_workspace_in_home(thread_id, &home)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_path_is_private_per_thread_and_deterministic() {
        let home = Path::new("/tmp/home");
        let first = scratch_workspace_path("thread/one", home);
        let again = scratch_workspace_path("thread/one", home);
        let other = scratch_workspace_path("thread/two", home);
        assert_eq!(first, again);
        assert_ne!(first, other);
        let text = first.to_string_lossy();
        assert!(text.contains(".synara-"));
        assert!(text.contains(SCRATCH_WORKSPACES_DIRNAME));
        assert!(!text.contains("thread/one"));
    }


    #[test]
    fn scratch_cache_root_is_flavor_isolated() {
        let home = Path::new("/tmp/home");
        let stable = cache_root_for_flavor(home, false);
        let beta = cache_root_for_flavor(home, true);
        assert_ne!(stable, beta);
        assert!(stable.to_string_lossy().contains("synara"));
        assert!(beta.to_string_lossy().contains("beta"));
    }

    #[cfg(unix)]
    #[test]
    fn existing_scratch_workspace_requires_private_chain() {
        let base = std::env::temp_dir().join(format!(
            "synara-scratch-existing-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let home = base.join("home");
        std::fs::create_dir_all(&home).unwrap();
        assert!(existing_thread_workspace_in_home("thread/one", &home).is_none());
        let workspace = ensure_thread_workspace_in_home("thread/one", &home)
            .expect("scratch workspace created");
        assert_eq!(
            existing_thread_workspace_in_home("thread/one", &home),
            Some(workspace)
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn created_scratch_workspace_has_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!(
            "synara-scratch-test-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let home = base.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let workspace = ensure_thread_workspace_in_home("thread/one", &home)
            .expect("scratch workspace created");
        assert!(workspace.is_dir());
        assert_eq!(
            std::fs::metadata(&workspace).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            workspace,
            ensure_thread_workspace_in_home("thread/one", &home).unwrap()
        );
        let _ = std::fs::remove_dir_all(&base);
    }
}
