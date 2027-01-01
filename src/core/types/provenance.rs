use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};

/// Whether a holder's CPU work runs inside its local process subtree or inside an external daemon.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerVisibility {
    #[default]
    LocalSubtree,
    OpaqueWorker,
}

impl fmt::Display for WorkerVisibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LocalSubtree => write!(f, "local_subtree"),
            Self::OpaqueWorker => write!(f, "opaque_worker"),
        }
    }
}

/// Classify whether `tool` delegates work to an external daemon outside the gated client subtree.
pub fn classify_worker_visibility(
    tool: Option<&str>,
    opaque_worker_tools: &[String],
) -> WorkerVisibility {
    let Some(raw) = tool else {
        return WorkerVisibility::LocalSubtree;
    };
    let name = Path::new(raw)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(raw)
        .trim();
    if name.is_empty() {
        return WorkerVisibility::LocalSubtree;
    }
    if opaque_worker_tools
        .iter()
        .any(|entry| entry.eq_ignore_ascii_case(name))
    {
        WorkerVisibility::OpaqueWorker
    } else {
        WorkerVisibility::LocalSubtree
    }
}

/// Pure upward directory walk finding the nearest directory containing a `.git` file or directory.
pub fn resolve_repo_root_with<F>(cwd: &Path, mut has_git_entry: F) -> Option<PathBuf>
where
    F: FnMut(&Path) -> bool,
{
    let mut current = Some(cwd);
    while let Some(dir) = current {
        if has_git_entry(dir) {
            return Some(dir.to_path_buf());
        }
        current = dir.parent();
    }
    None
}

/// Structured job provenance attached to queued requests and active slot holders.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobProvenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subcommand: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

impl JobProvenance {
    pub fn is_empty(&self) -> bool {
        self.cwd.is_none()
            && self.repo_root.is_none()
            && self.tool.is_none()
            && self.subcommand.is_none()
            && self.initiator.is_none()
            && self.label.is_none()
    }

    /// Canonical checkout location key for same-repository contention grouping.
    pub fn location_key(&self) -> Option<&str> {
        self.repo_root
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| self.cwd.as_deref().filter(|s| !s.is_empty()))
    }
}

/// Typed per-waiter explanation for why a specific queued request cannot start yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueBlockReason {
    SlotsFull,
    LaunchCooldown,
    PressureHold,
    Warmup,
    SupervisorCap,
    ClassPaused,
}

impl fmt::Display for QueueBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SlotsFull => write!(f, "slots_full"),
            Self::LaunchCooldown => write!(f, "launch_cooldown"),
            Self::PressureHold => write!(f, "pressure_hold"),
            Self::Warmup => write!(f, "warmup"),
            Self::SupervisorCap => write!(f, "supervisor_cap"),
            Self::ClassPaused => write!(f, "class_paused"),
        }
    }
}

/// Raw local process-tree CPU and RSS reading for one active holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessTreeMetrics {
    pub sample_ts_ms: u64,
    pub total_cpu_ns: u64,
    pub rss_bytes: u64,
    pub process_count: usize,
}

/// Pure stall classification for an active slot holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HolderStallState {
    #[default]
    Active,
    IdleLocal {
        idle_for_ms: u64,
    },
    Stalled {
        idle_for_ms: u64,
        same_repo_waiters: usize,
    },
    Opaque,
}

/// Lightweight live health telemetry tracked on each active holder.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HolderHealth {
    #[serde(default)]
    pub wait_ms: u64,
    #[serde(default)]
    pub worker_visibility: WorkerVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_idle_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_count: Option<usize>,
    #[serde(default)]
    pub stall_state: HolderStallState,
    #[serde(default)]
    pub same_repo_waiters: usize,
    #[serde(skip)]
    pub last_cpu_sample: Option<(u64, u64)>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::HealthPolicyConfig;

    #[test]
    fn resolve_repo_root_with_walks_upward_to_matching_ancestor() {
        let nested = Path::new("/work/repo/crates/app/src");
        let found = resolve_repo_root_with(nested, |p| p == Path::new("/work/repo"));
        assert_eq!(found, Some(PathBuf::from("/work/repo")));

        let no_git = resolve_repo_root_with(nested, |_| false);
        assert_eq!(no_git, None);
    }

    #[test]
    fn classify_worker_visibility_marks_nix_docker_bazel_sccache_opaque() {
        let cfg = HealthPolicyConfig::default();
        for tool in [
            "nix",
            "/nix/var/nix/profiles/default/bin/nix",
            "docker",
            "bazel",
            "sccache",
        ] {
            assert_eq!(
                classify_worker_visibility(Some(tool), &cfg.opaque_worker_tools),
                WorkerVisibility::OpaqueWorker,
                "expected {tool} to be OpaqueWorker"
            );
        }
        for tool in ["cargo", "rustc", "pytest", "/usr/bin/make"] {
            assert_eq!(
                classify_worker_visibility(Some(tool), &cfg.opaque_worker_tools),
                WorkerVisibility::LocalSubtree,
                "expected {tool} to be LocalSubtree"
            );
        }
        assert_eq!(
            classify_worker_visibility(None, &cfg.opaque_worker_tools),
            WorkerVisibility::LocalSubtree
        );
    }
}
