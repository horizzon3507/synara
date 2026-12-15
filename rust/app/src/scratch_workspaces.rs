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

fn beta_flavor() -> bool {
    std::env::var("SYNARA_DESKTOP_FLAVOR").ok().as_deref() == Some("beta")
        || std::env::var("SYNARA_HOME")
            .ok()
            .and_then(|value| {
                Path::new(&value)
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
            })
            .as_deref()
            == Some(".synara-beta")
}

fn cache_root(home: &Path) -> PathBuf {
    cache_root_for_flavor(home, beta_flavor())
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

fn legacy_scratch_workspaces_root_for_flavor(beta: bool) -> Option<PathBuf> {
    // The historical pre-migration root predates flavor separation. Reusing it
    // from Beta would let a copied Stable chat keep writing the same files in
    // both apps, so only Stable may continue a legacy cwd; Beta folderless
    // threads start in their already-isolated private cache root instead.
    (!beta).then(|| std::env::temp_dir().join(SCRATCH_WORKSPACES_DIRNAME))
}

fn legacy_scratch_workspaces_root() -> Option<PathBuf> {
    legacy_scratch_workspaces_root_for_flavor(beta_flavor())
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

#[cfg(unix)]
fn open_owned_real_dir(path: &Path) -> Option<std::fs::File> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
        .ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_dir() || metadata.uid() != unsafe { libc::getuid() } {
        return None;
    }
    Some(file)
}

#[cfg(unix)]
fn same_open_directory_identity(file: &std::fs::File, path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    let Ok(opened) = file.metadata() else {
        return false;
    };
    let Ok(current) = std::fs::symlink_metadata(path) else {
        return false;
    };
    current.is_dir()
        && !current.file_type().is_symlink()
        && current.dev() == opened.dev()
        && current.ino() == opened.ino()
}

#[cfg(unix)]
fn repair_owned_scratch_workspace(workspace: &Path) -> Option<()> {
    use std::os::fd::AsRawFd;

    let file = open_owned_real_dir(workspace)?;
    // Chmod the opened inode, never a path that a local agent may have swapped
    // for a symlink after validation.
    if unsafe { libc::fchmod(file.as_raw_fd(), 0o700) } != 0 {
        return None;
    }
    same_open_directory_identity(&file, workspace).then_some(())
}

#[cfg(not(unix))]
fn repair_owned_scratch_workspace(workspace: &Path) -> Option<()> {
    existing_private_dir(workspace).then_some(())
}

#[cfg(unix)]
fn secure_owned_legacy_root(root: &Path) -> bool {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::PermissionsExt;

    let Some(file) = open_owned_real_dir(root) else {
        return false;
    };
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    let mode = metadata.permissions().mode();
    if mode & 0o022 != 0 && mode & 0o1000 == 0 {
        // Legacy roots lived in shared temp directories. Preserve multi-user
        // access where it existed, but add the sticky bit so another user
        // cannot replace this user's workspace entry after validation.
        if unsafe { libc::fchmod(file.as_raw_fd(), (mode & 0o7777) | 0o1000) } != 0 {
            return false;
        }
    }
    same_open_directory_identity(&file, root)
}

#[cfg(not(unix))]
fn secure_owned_legacy_root(root: &Path) -> bool {
    existing_private_dir(root)
}

fn repair_legacy_scratch_workspace(legacy_root: &Path, workspace_segment: &str) -> Option<PathBuf> {
    if !secure_owned_legacy_root(legacy_root) {
        return None;
    }
    let workspace = legacy_root.join(workspace_segment);
    repair_owned_scratch_workspace(&workspace).map(|_| workspace)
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

fn existing_thread_workspace_with_legacy(
    thread_id: &str,
    home: &Path,
    legacy_root: Option<&Path>,
) -> Option<PathBuf> {
    let segment = workspace_segment(thread_id);
    if let Some(legacy_root) = legacy_root
        && let Some(workspace) = repair_legacy_scratch_workspace(legacy_root, &segment)
    {
        return Some(workspace);
    }
    existing_thread_workspace_in_home(thread_id, home)
}

/// Return the thread scratch cwd only when it already exists as a valid
/// private workspace. Unlike `ensure_thread_workspace`, this never creates a
/// directory merely because a read or checkpoint operation looked at a chat.
pub(crate) fn existing_thread_workspace(thread_id: &str) -> Option<PathBuf> {
    let home = home_dir()?;
    let legacy_root = legacy_scratch_workspaces_root();
    existing_thread_workspace_with_legacy(thread_id, &home, legacy_root.as_deref())
}

#[cfg(unix)]
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::DirBuilderExt;

    if let Ok(metadata) = std::fs::symlink_metadata(path) {
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "scratch path is not an owned real directory",
            ));
        }
    } else {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
    }
    let file = open_owned_real_dir(path).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "scratch path is not an owned real directory",
        )
    })?;
    if unsafe { libc::fchmod(file.as_raw_fd(), 0o700) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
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

fn ensure_thread_workspace_with_legacy(
    thread_id: &str,
    home: &Path,
    legacy_root: Option<&Path>,
) -> Option<PathBuf> {
    let segment = workspace_segment(thread_id);
    if let Some(legacy_root) = legacy_root
        && let Some(workspace) = repair_legacy_scratch_workspace(legacy_root, &segment)
    {
        return Some(workspace);
    }
    ensure_thread_workspace_in_home(thread_id, home)
}

pub(crate) fn ensure_thread_workspace(thread_id: &str) -> Option<PathBuf> {
    let home = home_dir()?;
    let legacy_root = legacy_scratch_workspaces_root();
    ensure_thread_workspace_with_legacy(thread_id, &home, legacy_root.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_test_base(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "synara-scratch-{name}-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ))
    }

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

    #[test]
    fn shared_legacy_scratch_root_is_stable_only() {
        assert!(legacy_scratch_workspaces_root_for_flavor(false).is_some());
        assert!(legacy_scratch_workspaces_root_for_flavor(true).is_none());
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

    #[cfg(unix)]
    #[test]
    fn reused_private_workspace_permissions_are_tightened() {
        use std::os::unix::fs::PermissionsExt;

        let base = scratch_test_base("tighten");
        let home = base.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let workspace = ensure_thread_workspace_in_home("thread/reused", &home)
            .expect("scratch workspace created");
        std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o755)).unwrap();

        assert_eq!(
            ensure_thread_workspace_in_home("thread/reused", &home),
            Some(workspace.clone())
        );
        assert_eq!(
            std::fs::metadata(&workspace).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn legacy_workspace_is_securely_reused() {
        use std::os::unix::fs::PermissionsExt;

        let base = scratch_test_base("legacy");
        let home = base.join("home");
        let legacy_root = base.join("legacy").join(SCRATCH_WORKSPACES_DIRNAME);
        let segment = workspace_segment("thread/legacy");
        let legacy_workspace = legacy_root.join(&segment);
        std::fs::create_dir_all(&legacy_workspace).unwrap();
        std::fs::write(legacy_workspace.join("resume.txt"), "preserved").unwrap();
        std::fs::set_permissions(&legacy_root, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&legacy_workspace, std::fs::Permissions::from_mode(0o755))
            .unwrap();

        let workspace =
            ensure_thread_workspace_with_legacy("thread/legacy", &home, Some(&legacy_root))
                .expect("legacy workspace reused");

        assert_eq!(workspace, legacy_workspace);
        assert_eq!(
            std::fs::read_to_string(workspace.join("resume.txt")).unwrap(),
            "preserved"
        );
        assert_eq!(
            std::fs::metadata(&legacy_root)
                .unwrap()
                .permissions()
                .mode()
                & 0o1777,
            0o1777
        );
        assert_eq!(
            std::fs::metadata(&workspace).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn legacy_root_symlink_falls_back_to_private_workspace() {
        use std::os::unix::fs::symlink;

        let base = scratch_test_base("legacy-symlink");
        let home = base.join("home");
        let redirected = base.join("redirected");
        let legacy_root = base.join("legacy-link");
        std::fs::create_dir_all(&redirected).unwrap();
        symlink(&redirected, &legacy_root).unwrap();

        let workspace =
            ensure_thread_workspace_with_legacy("thread/legacy-symlink", &home, Some(&legacy_root))
                .expect("private workspace created");

        assert_eq!(
            workspace,
            scratch_workspace_path("thread/legacy-symlink", &home)
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn reused_workspace_symlink_is_refused() {
        use std::os::unix::fs::symlink;

        let base = scratch_test_base("workspace-symlink");
        let home = base.join("home");
        let workspace = ensure_thread_workspace_in_home("thread/symlinked", &home)
            .expect("scratch workspace created");
        let redirected = base.join("redirected");
        std::fs::create_dir_all(&redirected).unwrap();
        std::fs::remove_dir_all(&workspace).unwrap();
        symlink(&redirected, &workspace).unwrap();

        assert!(ensure_thread_workspace_in_home("thread/symlinked", &home).is_none());
        let _ = std::fs::remove_dir_all(&base);
    }
}
