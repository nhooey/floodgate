use super::types::JobProvenance;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;

pub const DEFAULT_ETA_WINDOW: usize = 16;
pub const DEFAULT_ETA_DECAY: f64 = 0.7;

/// Derive the canonical `(tool, subcommand)` duration/denylist key from job provenance,
/// falling back to the command executable basename when provenance is absent.
pub fn duration_key(provenance: &JobProvenance, command: &str) -> String {
    if let Some(tool) = provenance
        .tool
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let sub = provenance
            .subcommand
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        return match sub {
            Some(subcommand) => format!("{tool}:{subcommand}"),
            None => tool.to_string(),
        };
    }
    let first = command.split_whitespace().next().unwrap_or("unknown");
    let base = Path::new(first)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(first)
        .trim();
    if base.is_empty() {
        "unknown".to_string()
    } else {
        base.to_string()
    }
}

/// Bounded per-`(tool, subcommand)` ring buffer using exponential recency weights.
///
/// Exposes weighted `p50` (`decayed_median_ms`) for queue ETAs and weighted `p80`
/// (`decayed_quantile_ms(..., 0.80)`) for conservative fast-lane admission.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DurationEstimator {
    window: usize,
    decay: f64,
    #[serde(default)]
    samples: BTreeMap<String, VecDeque<u64>>,
}

impl Default for DurationEstimator {
    fn default() -> Self {
        Self::new(DEFAULT_ETA_WINDOW, DEFAULT_ETA_DECAY)
    }
}

impl DurationEstimator {
    /// Create a new estimator with bounded ring size `window >= 1` and exponential decay in `(0.0, 1.0]`.
    pub fn new(window: usize, decay: f64) -> Self {
        let clamped_window = window.max(1);
        let clamped_decay = if decay.is_finite() && decay > 0.0 && decay <= 1.0 {
            decay
        } else {
            DEFAULT_ETA_DECAY
        };
        Self {
            window: clamped_window,
            decay: clamped_decay,
            samples: BTreeMap::new(),
        }
    }

    pub const fn window(&self) -> usize {
        self.window
    }

    pub const fn decay(&self) -> f64 {
        self.decay
    }

    /// Record a completed duration sample (ms) for `key`, evicting the oldest sample when full.
    pub fn record(&mut self, key: impl Into<String>, duration_ms: u64) {
        let buf = self.samples.entry(key.into()).or_default();
        if buf.len() >= self.window {
            buf.pop_front();
        }
        buf.push_back(duration_ms);
    }

    /// Number of retained samples for `key`.
    pub fn sample_count(&self, key: &str) -> usize {
        self.samples.get(key).map_or(0, VecDeque::len)
    }

    /// Compute the exponentially recency-weighted quantile `q` in `[0.0, 1.0]` for `key`.
    /// Returns `None` if no samples have been recorded for `key`.
    pub fn decayed_quantile_ms(&self, key: &str, q: f64) -> Option<u64> {
        let buf = self.samples.get(key)?;
        if buf.is_empty() {
            return None;
        }
        let target_q = q.clamp(0.0, 1.0);
        let n = buf.len();
        let mut weighted: Vec<(u64, f64)> = buf
            .iter()
            .enumerate()
            .map(|(idx, &val)| {
                let age = (n - 1 - idx) as i32;
                (val, self.decay.powi(age))
            })
            .collect();
        weighted.sort_unstable_by_key(|(val, _)| *val);
        let total_weight: f64 = weighted.iter().map(|(_, w)| *w).sum();
        if !total_weight.is_finite() || total_weight <= 0.0 {
            return Some(weighted[weighted.len() / 2].0);
        }
        let threshold = target_q * total_weight;
        let mut cum = 0.0;
        for (val, w) in weighted {
            cum += w;
            if cum >= threshold {
                return Some(val);
            }
        }
        buf.back().copied()
    }

    /// Exponentially recency-weighted `p50` duration estimate (ms) for queue ETAs.
    pub fn decayed_median_ms(&self, key: &str) -> Option<u64> {
        self.decayed_quantile_ms(key, 0.50)
    }

    /// Exponentially recency-weighted `p80` duration estimate (ms) for conservative fast-lane gating.
    pub fn decayed_p80_ms(&self, key: &str) -> Option<u64> {
        self.decayed_quantile_ms(key, 0.80)
    }

    /// Return the decayed median duration for `key`, falling back to `default_ms` when unseen
    /// (or `None` if `default_ms == 0`).
    pub fn estimate_or_default_ms(&self, key: &str, default_ms: u64) -> Option<u64> {
        self.decayed_median_ms(key)
            .or_else(|| (default_ms > 0).then_some(default_ms))
    }

    /// Borrow all retained per-key sample buffers.
    pub fn samples(&self) -> &BTreeMap<String, VecDeque<u64>> {
        &self.samples
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_key_prefers_provenance_tool_and_subcommand() {
        let prov = JobProvenance {
            tool: Some("cargo".to_string()),
            subcommand: Some("check".to_string()),
            ..JobProvenance::default()
        };
        assert_eq!(duration_key(&prov, "cargo check --all"), "cargo:check");

        let tool_only = JobProvenance {
            tool: Some("pytest".to_string()),
            ..JobProvenance::default()
        };
        assert_eq!(duration_key(&tool_only, "/usr/bin/pytest -q"), "pytest");

        assert_eq!(
            duration_key(&JobProvenance::default(), "/usr/local/bin/make -j4"),
            "make"
        );
    }

    #[test]
    fn cold_to_warm_regime_adapts_within_two_samples() {
        let mut est = DurationEstimator::new(16, 0.7);
        for _ in 0..8 {
            est.record("nix:build", 120_000);
        }
        assert_eq!(est.decayed_median_ms("nix:build"), Some(120_000));

        // 1 warm sample shifts total warm weight to 1.0 / 3.333 = 30% -> p50 still cold.
        est.record("nix:build", 10_000);
        assert_eq!(est.decayed_median_ms("nix:build"), Some(120_000));

        // 2nd warm sample lifts warm weight to 1.7 / 3.333 > 50% -> p50 flips immediately to 10s.
        est.record("nix:build", 10_000);
        assert_eq!(est.decayed_median_ms("nix:build"), Some(10_000));
    }

    #[test]
    fn outlier_resilience_keeps_post_outlier_error_within_five_seconds() {
        let mut est = DurationEstimator::new(16, 0.7);
        for _ in 0..6 {
            est.record("cargo:test", 30_000);
        }
        // Inject a huge 10-minute outlier followed by a normal 30s run.
        est.record("cargo:test", 600_000);
        let p50_at_outlier = est.decayed_median_ms("cargo:test").unwrap();
        let p80_at_outlier = est.decayed_p80_ms("cargo:test").unwrap();
        assert_eq!(p50_at_outlier, 30_000);
        assert_eq!(p80_at_outlier, 600_000);

        est.record("cargo:test", 30_000);
        let post_outlier = est.decayed_median_ms("cargo:test").unwrap();
        assert!(
            post_outlier.abs_diff(30_000) <= 5_000,
            "expected post-outlier error <= 5s, got {post_outlier}ms"
        );
    }

    #[test]
    fn ring_buffer_bounds_samples_per_key_and_serde_roundtrips() {
        let mut est = DurationEstimator::new(4, 0.7);
        for i in 1..=6u64 {
            est.record("cargo:check", i * 1_000);
        }
        est.record("nix:build", 90_000);

        assert_eq!(est.sample_count("cargo:check"), 4);
        assert_eq!(est.sample_count("nix:build"), 1);
        assert_eq!(
            est.estimate_or_default_ms("unseen:key", 25_000),
            Some(25_000)
        );
        assert_eq!(est.estimate_or_default_ms("unseen:key", 0), None);

        let json = serde_json::to_string(&est).unwrap();
        let restored: DurationEstimator = serde_json::from_str(&json).unwrap();
        assert_eq!(restored, est);
    }
}
