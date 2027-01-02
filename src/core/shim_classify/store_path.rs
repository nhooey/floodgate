use super::ShimClassifyContext;
use super::argv::ParsedToolArgs;
use super::tables::NIX_BUILD_FORCING_FLAGS;
use std::ffi::{OsStr, OsString};
use std::path::{Component, Path, PathBuf};

/// Default Nix store root prefix used for realized store-path passthrough validation.
pub const DEFAULT_NIX_STORE_PREFIX: &str = "/nix/store";

/// Maximum number of symlink redirects followed when validating realized store paths.
pub const MAX_SYMLINK_HOPS: usize = 8;

/// Single-step filesystem probe result injected from the shell for bounded symlink resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathProbe {
    /// Path exists on disk and is a non-symlink entry (file, directory, etc.).
    Realized,
    /// Path is a symlink pointing to `target` (absolute or relative to the symlink's parent).
    Symlink(PathBuf),
    /// Path does not exist or cannot be inspected.
    Missing,
}

/// Return `true` when `b` belongs to the 32-character Nix base32 alphabet
/// (`0123456789abcdfghijklmnpqrsvwxyz` — lowercase digits and letters excluding `e`, `o`, `t`, `u`).
const fn is_nixbase32_byte(b: u8) -> bool {
    matches!(
        b,
        b'0'..=b'9' | b'a'..=b'd' | b'f'..=b'n' | b'p'..=b's' | b'v'..=b'z'
    )
}

fn is_valid_nixbase32_store_entry(entry: &str) -> bool {
    if entry.len() < 34 {
        return false;
    }
    let bytes = entry.as_bytes();
    if bytes[32] != b'-' {
        return false;
    }
    if !bytes[..32].iter().all(|&b| is_nixbase32_byte(b)) {
        return false;
    }
    let name = &entry[33..];
    if name.is_empty() || name.starts_with('.') || name.ends_with(".drv") || name.contains(".drv^")
    {
        return false;
    }
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.' | b'_' | b'?' | b'='))
}

/// Return `true` when `path` is a valid realized `/nix/store/<32-nixbase32>-<name>` path
/// (rejecting `.drv` suffixes, `.drv^` output selectors, invalid base32 chars, and subpaths).
pub fn is_nixbase32_store_path(path: &str) -> bool {
    is_nixbase32_store_path_in(Path::new(path), Path::new(DEFAULT_NIX_STORE_PREFIX))
}

/// Pure store-path validator parameterized by `store_prefix` (defaults to `/nix/store` in
/// production; accepts a temp store root in real-filesystem integration tests).
pub fn is_nixbase32_store_path_in(path: &Path, store_prefix: &Path) -> bool {
    let Some(raw) = path.to_str() else {
        return false;
    };
    if raw.ends_with(".drv") || raw.contains(".drv^") {
        return false;
    }
    let Ok(rel) = path.strip_prefix(store_prefix) else {
        return false;
    };
    let mut comps = rel.components();
    let Some(Component::Normal(entry_os)) = comps.next() else {
        return false;
    };
    if comps.next().is_some() {
        return false;
    }
    let Some(entry) = entry_os.to_str() else {
        return false;
    };
    is_valid_nixbase32_store_entry(entry)
}

/// Pure lexical path normalization collapsing `.` and `..` without touching the filesystem.
fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.pop();
                } else if !out.has_root() {
                    out.push(comp.as_os_str());
                }
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

/// Pure bounded symlink resolver following at most [`MAX_SYMLINK_HOPS`] (8) redirects.
///
/// Relative starting paths are anchored against `cwd` when supplied; relative symlink targets
/// are resolved against the symlink's parent directory. Returns `Some(final_path)` only when
/// a non-symlink realized entry is reached within 8 hops; returns `None` on missing/dangling
/// paths or cycles/chains exceeding 8 hops.
pub fn resolve_bounded_path<F>(start: &Path, cwd: Option<&Path>, mut probe: F) -> Option<PathBuf>
where
    F: FnMut(&Path) -> PathProbe,
{
    let initial = if start.is_absolute() {
        normalize_lexical_path(start)
    } else if let Some(base) = cwd {
        normalize_lexical_path(&base.join(start))
    } else {
        normalize_lexical_path(start)
    };

    let mut current = initial;
    for hop in 0..=MAX_SYMLINK_HOPS {
        match probe(&current) {
            PathProbe::Realized => return Some(current),
            PathProbe::Missing => return None,
            PathProbe::Symlink(target) => {
                if hop == MAX_SYMLINK_HOPS {
                    return None;
                }
                let next = if target.is_absolute() {
                    target
                } else {
                    current
                        .parent()
                        .map_or_else(|| target.clone(), |p| p.join(&target))
                };
                current = normalize_lexical_path(&next);
            }
        }
    }
    None
}

pub(super) fn is_realized_nix_build_passthrough(
    parsed: &ParsedToolArgs,
    ctx: &ShimClassifyContext<'_>,
) -> bool {
    if parsed.tool != "nix" || parsed.positional_str(0) != Some("build") {
        return false;
    }

    // Any build-forcing flag disables realized store-path passthrough.
    if parsed
        .flags
        .iter()
        .any(|f| NIX_BUILD_FORCING_FLAGS.contains(&f.name.as_str()))
    {
        return false;
    }

    // Targets are all positionals after `build` plus any trailing installables after `--`.
    let targets: Vec<&OsStr> = parsed
        .positionals
        .iter()
        .skip(1)
        .chain(parsed.trailing_args.iter())
        .map(OsString::as_os_str)
        .collect();
    if targets.is_empty() {
        return false;
    }

    targets.into_iter().all(|target| {
        if let Some(s) = target.to_str() {
            if s.ends_with(".drv") || s.contains(".drv^") {
                return false;
            }
        }
        resolve_bounded_path(Path::new(target), ctx.cwd, ctx.probe_path)
            .is_some_and(|resolved| is_nixbase32_store_path_in(&resolved, ctx.nix_store_prefix))
    })
}

#[cfg(test)]
mod tests {
    use super::super::{
        GateSpec, ShimDecision, ShimToolConfig, SubcommandPattern, classify_shim_invocation,
        os_args,
    };
    use super::*;
    use crate::core::PriorityClass;
    use std::collections::BTreeMap;

    #[test]
    fn nixbase32_store_path_validator_enforces_alphabet_length_and_drv_rejection() {
        // Exact 32-char nixbase32 alphabet.
        assert!(is_nixbase32_store_path(
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello-2.12.1"
        ));
        assert!(is_nixbase32_store_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-devshell-env/"
        ));

        // Reject forbidden letters e, o, t, u and uppercase.
        for bad_char in ['e', 'o', 't', 'u', 'A', 'Z', '_'] {
            let hash: String = std::iter::repeat_n(bad_char, 32).collect();
            let path = format!("/nix/store/{hash}-pkg");
            assert!(!is_nixbase32_store_path(&path), "should reject {path}");
        }

        // Reject wrong length, missing name, .drv, .drv^out, subpaths, non-store prefixes.
        for rejected in [
            "/nix/store/0123456789abcdfghijklmnpqrsvwxy-short",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz0-long",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv^out",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv^dev,out",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello/bin/hello",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-.hidden",
            "/tmp/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello",
            ".#default",
            "nixpkgs#hello",
        ] {
            assert!(
                !is_nixbase32_store_path(rejected),
                "should reject {rejected}"
            );
        }
    }

    #[test]
    fn bounded_symlink_walk_accepts_8_hops_and_rejects_9_hops_and_cycles() {
        let realized = PathBuf::from("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell");
        let mut fs_map: BTreeMap<PathBuf, PathProbe> = BTreeMap::new();
        fs_map.insert(realized.clone(), PathProbe::Realized);

        // Build chain link0 -> link1 -> ... -> link8 -> realized (9 links total).
        // link1 -> ... -> link8 -> realized is 8 hops; link0 -> ... -> link8 -> realized is 9 hops.
        for idx in 0..8 {
            fs_map.insert(
                PathBuf::from(format!("/tmp/link{idx}")),
                PathProbe::Symlink(PathBuf::from(format!("/tmp/link{}", idx + 1))),
            );
        }
        fs_map.insert(
            PathBuf::from("/tmp/link8"),
            PathProbe::Symlink(realized.clone()),
        );

        // 2-node cycle.
        fs_map.insert(
            PathBuf::from("/tmp/cycle-a"),
            PathProbe::Symlink(PathBuf::from("/tmp/cycle-b")),
        );
        fs_map.insert(
            PathBuf::from("/tmp/cycle-b"),
            PathProbe::Symlink(PathBuf::from("/tmp/cycle-a")),
        );

        let probe = |p: &Path| fs_map.get(p).cloned().unwrap_or(PathProbe::Missing);

        // 0 hops (direct realized path)
        assert_eq!(
            resolve_bounded_path(&realized, None, probe),
            Some(realized.clone())
        );
        // 1 hop
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link8"), None, probe),
            Some(realized.clone())
        );
        // Exactly 8 hops
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link1"), None, probe),
            Some(realized)
        );
        // 9 hops -> rejected
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link0"), None, probe),
            None
        );
        // Cycle -> rejected
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/cycle-a"), None, probe),
            None
        );
    }

    #[test]
    fn nix_build_realized_store_path_passthrough_and_build_forcing_flags() {
        let realized = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell";
        let drv = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell.drv";
        let gc_root = "/repo/.direnv/flake-profile-1";

        let mut fs_map: BTreeMap<PathBuf, PathProbe> = BTreeMap::new();
        fs_map.insert(PathBuf::from(realized), PathProbe::Realized);
        fs_map.insert(PathBuf::from(drv), PathProbe::Realized);
        fs_map.insert(
            PathBuf::from(gc_root),
            PathProbe::Symlink(PathBuf::from(realized)),
        );

        let probe = |p: &Path| fs_map.get(p).cloned().unwrap_or(PathProbe::Missing);
        let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
        let ancestors = ["nix".to_string(), "direnv".to_string()];

        let ctx = ShimClassifyContext {
            env_class: None,
            env_present: &direnv_env,
            ancestors: &ancestors,
            is_interactive_tty: false,
            is_stderr_tty: false,
            cwd: Some(Path::new("/repo")),
            probe_path: &probe,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        };
        let nix_rule = ShimToolConfig {
            subcommands: vec![SubcommandPattern::Single("build".to_string())],
            skip_plus_prefix: false,
            ..ShimToolConfig::default()
        };

        // Realized store path with --out-link .direnv/... passes through and is NOT Batch.
        let pass = classify_shim_invocation(
            "nix",
            &os_args(&[
                "build",
                "--out-link",
                "/repo/.direnv/flake-profile-2",
                realized,
            ]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(pass.decision, ShimDecision::Passthrough);
        assert_eq!(pass.reason, "realized-store-path");
        assert_eq!(pass.priority, PriorityClass::Normal);

        // Symlinked GC root target passes through.
        let pass_link =
            classify_shim_invocation("nix", &os_args(&["build", gc_root]), &nix_rule, &ctx);
        assert_eq!(pass_link.decision, ShimDecision::Passthrough);
        assert_eq!(pass_link.reason, "realized-store-path");

        // Unbuilt .direnv evaluation remains Gate with Batch demotion.
        let gated_direnv = classify_shim_invocation(
            "nix",
            &os_args(&[
                "build",
                "--out-link",
                "/repo/.direnv/flake-profile-2",
                ".#devShells",
            ]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(
            gated_direnv.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Batch
            })
        );

        // Every build-forcing flag forces Gate even on a realized store path.
        for args in [
            &["build", "--rebuild", realized][..],
            &["build", "--expr", "1", realized],
            &["build", "-e", "1", realized],
            &["build", "-f", "default.nix", realized],
            &["build", "--file", "default.nix", realized],
            &["build", "--arg", "x", "1", realized],
            &["build", "--argstr", "x", "1", realized],
            &["build", "--override-input", "nixpkgs", "/tmp", realized],
            &["build", drv],
            &[
                "build",
                "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell.drv^out",
            ],
            &["build"],
        ] {
            let res = classify_shim_invocation("nix", &os_args(args), &nix_rule, &ctx);
            assert!(
                matches!(res.decision, ShimDecision::Gate(_)),
                "expected Gate for `nix {}`, got {:?}",
                args.join(" "),
                res.decision
            );
        }
    }
}
