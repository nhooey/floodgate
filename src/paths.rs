use crate::core::resolve_repo_root_with;
use etcetera::base_strategy::{BaseStrategy, Xdg};
use std::env;
use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

const APP_NAME: &str = "floodgate";

/// Resolved filesystem paths used by the daemon and CLI clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatePaths {
    pub socket_path: PathBuf,
    pub status_file: PathBuf,
    pub jobserver_fifo: PathBuf,
}

impl GatePaths {
    pub fn resolve(
        socket_override: Option<PathBuf>,
        status_override: Option<PathBuf>,
        fifo_override: Option<PathBuf>,
    ) -> Self {
        Self::resolve_with_runtime_dir(None, socket_override, status_override, fifo_override)
    }

    pub fn resolve_with_runtime_dir(
        config_runtime_dir: Option<PathBuf>,
        socket_override: Option<PathBuf>,
        status_override: Option<PathBuf>,
        fifo_override: Option<PathBuf>,
    ) -> Self {
        let explicit_runtime_dir = env_path("FLOODGATE_RUNTIME_DIR").or(config_runtime_dir);
        let state_dir = xdg_state_dir(APP_NAME);
        let runtime_dir = explicit_runtime_dir
            .clone()
            .unwrap_or_else(|| xdg_runtime_dir(APP_NAME));
        let status_base_dir = explicit_runtime_dir.unwrap_or(state_dir);

        let socket_path = socket_override
            .or_else(|| env_path("FLOODGATE_SOCKET"))
            .unwrap_or_else(|| runtime_dir.join("daemon.sock"));

        let status_file = status_override
            .or_else(|| env_path("FLOODGATE_STATUS_FILE"))
            .unwrap_or_else(|| status_base_dir.join("status.json"));

        let jobserver_fifo = fifo_override
            .or_else(|| env_path("FLOODGATE_JOBSERVER_FIFO"))
            .unwrap_or_else(|| runtime_dir.join("jobserver.fifo"));

        Self {
            socket_path,
            status_file,
            jobserver_fifo,
        }
    }

    /// Resolve the per-slot jobserver FIFO path (`slot-<id>.fifo`) in the runtime directory.
    pub fn slot_fifo_path(&self, slot_id: u64) -> PathBuf {
        self.jobserver_fifo
            .parent()
            .unwrap_or_else(|| Path::new("/tmp"))
            .join(format!("slot-{slot_id}.fifo"))
    }
}

/// Resolve `$XDG_CONFIG_HOME/<app_name>/config.yaml` (falling back to
/// `~/.config/<app_name>/config.yaml`) via [`etcetera::base_strategy::Xdg`].
pub fn xdg_config_path(app_name: &str) -> Result<PathBuf, etcetera::HomeDirError> {
    let strategy = Xdg::new()?;
    Ok(strategy.config_dir().join(app_name).join("config.yaml"))
}

/// Resolve `$XDG_STATE_HOME/<app_name>` (falling back to `~/.local/state/<app_name>`)
/// via [`etcetera::base_strategy::Xdg`], or `/tmp/<app_name>` if home cannot be determined.
pub fn xdg_state_dir(app_name: &str) -> PathBuf {
    Xdg::new()
        .ok()
        .and_then(|strategy| strategy.state_dir())
        .map(|dir| dir.join(app_name))
        .unwrap_or_else(|| PathBuf::from("/tmp").join(app_name))
}

/// Resolve `$XDG_RUNTIME_DIR/<app_name>`, falling back to [`xdg_state_dir`] when
/// `XDG_RUNTIME_DIR` is unset or relative.
pub fn xdg_runtime_dir(app_name: &str) -> PathBuf {
    if let Ok(strategy) = Xdg::new() {
        if let Some(runtime_dir) = strategy.runtime_dir() {
            return runtime_dir.join(app_name);
        }
        if let Some(state_dir) = strategy.state_dir() {
            return state_dir.join(app_name);
        }
    }
    PathBuf::from("/tmp").join(app_name)
}

/// Walk parent directories upward from `cwd` to locate the nearest repository root containing
/// a `.git` directory or linked-worktree `.git` file, without spawning `git`.
pub fn resolve_repo_root(cwd: &Path) -> Option<PathBuf> {
    resolve_repo_root_with(cwd, |dir| dir.join(".git").exists())
}

fn effective_uid() -> u32 {
    // geteuid() is infallible and has no preconditions.
    unsafe { libc::geteuid() }
}

/// Return `true` if `dir` exists as a directory owned by the effective user with no group/other
/// permission bits (`mode & 0o077 == 0`).
pub fn is_dir_private_owner_only(dir: &Path) -> io::Result<bool> {
    let meta = fs::symlink_metadata(dir)?;
    let my_uid = effective_uid();
    Ok(meta.is_dir() && meta.uid() == my_uid && (meta.mode() & 0o077) == 0)
}

/// Ensure a runtime directory exists with owner-only `0700` permissions via `DirBuilderExt::mode`.
/// Existing directories that are foreign-owned or carry the sticky bit (such as `/tmp`) are left
/// untouched rather than failing with `EPERM`.
pub fn ensure_runtime_dir(dir: &Path) -> io::Result<()> {
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
    if !dir.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        return Ok(());
    }
    let meta = fs::symlink_metadata(dir)?;
    let my_uid = effective_uid();
    let is_sticky = (meta.mode() & 0o1000) != 0;
    if meta.is_dir() && meta.uid() == my_uid && !is_sticky && (meta.mode() & 0o777) != 0o700 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn env_path(var: &str) -> Option<PathBuf> {
    env::var_os(var)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_runtime_dir_routes_all_three_paths() {
        let dir = PathBuf::from("/tmp/floodgate-custom-test");
        let paths = GatePaths::resolve_with_runtime_dir(Some(dir.clone()), None, None, None);
        if env_path("FLOODGATE_RUNTIME_DIR").is_none()
            && env_path("FLOODGATE_SOCKET").is_none()
            && env_path("FLOODGATE_STATUS_FILE").is_none()
            && env_path("FLOODGATE_JOBSERVER_FIFO").is_none()
        {
            assert_eq!(paths.socket_path, dir.join("daemon.sock"));
            assert_eq!(paths.status_file, dir.join("status.json"));
            assert_eq!(paths.jobserver_fifo, dir.join("jobserver.fifo"));
        }
    }

    #[test]
    fn ensure_runtime_dir_creates_0700_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("rt-dir");
        ensure_runtime_dir(&target).unwrap();
        let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
    }

    #[test]
    fn xdg_config_path_uses_posix_layout() {
        let path = xdg_config_path(APP_NAME).expect("XDG config path should resolve");
        assert!(path.ends_with("floodgate/config.yaml"));
        assert!(!path.to_string_lossy().contains("Application Support"));
    }

    #[test]
    fn resolve_repo_root_handles_git_dir_and_linked_worktree_file() {
        let tmp = tempfile::tempdir().unwrap();
        let wt_root = tmp.path().join("linked-wt");
        let sub = wt_root.join("a/b");
        fs::create_dir_all(&sub).unwrap();
        fs::write(
            wt_root.join(".git"),
            "gitdir: /tmp/main/.git/worktrees/wt\n",
        )
        .unwrap();
        assert_eq!(resolve_repo_root(&sub), Some(wt_root));

        let normal_root = tmp.path().join("normal-repo");
        let sub2 = normal_root.join("nested");
        fs::create_dir_all(normal_root.join(".git")).unwrap();
        fs::create_dir_all(&sub2).unwrap();
        assert_eq!(resolve_repo_root(&sub2), Some(normal_root));
    }
}
