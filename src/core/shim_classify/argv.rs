use super::tables::{COMPOUND_SUBCOMMAND_LEADERS, builtin_flag_arities};
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::Path;

/// A parsed flag occurrence recorded during the single-pass argv scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedFlag {
    /// Flag name with any `=value` suffix stripped (e.g. `"--log-format"`, `"-o"`).
    pub name: String,
    /// Value tokens consumed by this flag (empty for arity 0, 1 for `--flag=value` or arity 1,
    /// 2 for arity 2), preserving raw `OsString` bytes.
    pub values: Vec<OsString>,
    /// Number of positional tokens seen before this flag.
    pub after_positionals: usize,
}

/// Structured result of a single-pass scan over a foreign tool's `argv[1..]`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedToolArgs {
    /// Normalized tool basename (e.g. `"nix"`, `"cargo"`).
    pub tool: String,
    /// Leading `+toolchain` selector if present (e.g. `"+nightly"`).
    pub plus_prefix: Option<OsString>,
    /// Flags encountered before `--`, in encounter order.
    pub flags: Vec<ParsedFlag>,
    /// Non-flag positional arguments encountered before `--`, preserving raw `OsString`s.
    pub positionals: Vec<OsString>,
    /// Whether a `--` end-of-options sentinel was encountered.
    pub saw_double_dash: bool,
    /// Raw arguments appearing after `--`, preserving raw `OsString`s.
    pub trailing_args: Vec<OsString>,
    /// All raw arguments appearing before `--` (including flag values), preserving raw `OsString`s.
    pub raw_before_ddash: Vec<OsString>,
}

impl ParsedToolArgs {
    /// Return positional argument at `index` as UTF-8 if valid.
    pub fn positional_str(&self, index: usize) -> Option<&str> {
        self.positionals.get(index).and_then(|s| s.to_str())
    }

    /// Return `true` if any flag before `--` has exact normalized name `flag`.
    pub fn has_flag(&self, flag: &str) -> bool {
        self.flags.iter().any(|f| f.name == flag)
    }

    /// Normalized subcommand provenance string derived from `tool` and `positionals`
    /// (joining compound subcommands such as `nix flake check`, `cargo nextest run`,
    /// or `npm run build`).
    pub fn normalized_subcommand(&self) -> Option<String> {
        let first = self.positional_str(0)?;
        if let Some(second) = self.positional_str(1) {
            let is_compound = COMPOUND_SUBCOMMAND_LEADERS
                .iter()
                .any(|(t, leaders)| *t == self.tool && leaders.contains(&first));
            if is_compound {
                return Some(format!("{first} {second}"));
            }
        }
        Some(first.to_string())
    }

    /// Match a subcommand/flag pattern against this single-pass parsed representation.
    pub fn matches_pattern_tokens(&self, pattern: &[&str]) -> bool {
        if pattern.is_empty() {
            return false;
        }
        let mut pos_idx = 0usize;
        for &expected in pattern {
            if is_flag_token(expected) {
                let flag_found = if pos_idx == 0 {
                    self.flags
                        .iter()
                        .any(|f| f.name == expected && f.after_positionals == 0)
                } else {
                    self.flags
                        .iter()
                        .any(|f| f.name == expected && f.after_positionals >= pos_idx)
                };
                if !flag_found {
                    return false;
                }
            } else {
                if self.positional_str(pos_idx) != Some(expected) {
                    return false;
                }
                pos_idx += 1;
            }
        }
        true
    }
}

fn lookup_flag_arity(tool: &str, flag: &str, extra_value_flags: &BTreeMap<String, usize>) -> usize {
    if let Some(&arity) = extra_value_flags.get(flag) {
        return arity;
    }
    builtin_flag_arities(tool)
        .iter()
        .find_map(|&(f, arity)| (f == flag).then_some(arity))
        .unwrap_or(0)
}

fn is_flag_token(token: &str) -> bool {
    token.starts_with('-') && token != "-"
}

fn is_plus_prefix_token(token: &str) -> bool {
    token.starts_with('+') && token.len() > 1
}

fn normalize_tool_name(raw: &str) -> String {
    Path::new(raw)
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or(raw)
        .trim()
        .to_string()
}

/// Scan `args` (`argv[1..]`) in a single pass using the tool's declarative `(flag, arity)` table
/// merged with `extra_value_flags`.
///
/// Preserves raw `OsString` arguments across `positionals`, `flags[..].values`, `trailing_args`,
/// and `raw_before_ddash`.
pub fn parse_tool_args(
    tool: &str,
    args: &[OsString],
    extra_value_flags: &BTreeMap<String, usize>,
    skip_plus_prefix: bool,
) -> ParsedToolArgs {
    let norm_tool = normalize_tool_name(tool);
    let mut parsed = ParsedToolArgs {
        tool: norm_tool.clone(),
        ..ParsedToolArgs::default()
    };

    let mut i = 0usize;
    while i < args.len() {
        let raw = &args[i];
        if raw == "--" {
            parsed.saw_double_dash = true;
            parsed.trailing_args.extend_from_slice(&args[i + 1..]);
            break;
        }

        parsed.raw_before_ddash.push(raw.clone());

        if let Some(token) = raw.to_str() {
            if skip_plus_prefix && parsed.positionals.is_empty() && is_plus_prefix_token(token) {
                if parsed.plus_prefix.is_none() {
                    parsed.plus_prefix = Some(raw.clone());
                }
                i += 1;
                continue;
            }

            if is_flag_token(token) {
                if token.starts_with("--") {
                    if let Some((name, val)) = token.split_once('=') {
                        parsed.flags.push(ParsedFlag {
                            name: name.to_string(),
                            values: vec![OsString::from(val)],
                            after_positionals: parsed.positionals.len(),
                        });
                        i += 1;
                        continue;
                    }
                }

                let arity = lookup_flag_arity(&norm_tool, token, extra_value_flags);
                let end = i.saturating_add(1).saturating_add(arity).min(args.len());
                let mut values = Vec::with_capacity(end.saturating_sub(i + 1));
                for val in &args[i + 1..end] {
                    parsed.raw_before_ddash.push(val.clone());
                    values.push(val.clone());
                }
                parsed.flags.push(ParsedFlag {
                    name: token.to_string(),
                    values,
                    after_positionals: parsed.positionals.len(),
                });
                i = end;
                continue;
            }
        } else {
            // Non-UTF-8 token: check whether it starts with `--name=<non-utf8>` using safe encoded bytes.
            let bytes = raw.as_encoded_bytes();
            if bytes.starts_with(b"--") {
                if let Some(eq_idx) = bytes.iter().position(|&b| b == b'=') {
                    if let Ok(name) = std::str::from_utf8(&bytes[..eq_idx]) {
                        parsed.flags.push(ParsedFlag {
                            name: name.to_string(),
                            values: vec![raw.clone()],
                            after_positionals: parsed.positionals.len(),
                        });
                        i += 1;
                        continue;
                    }
                }
            }
        }

        parsed.positionals.push(raw.clone());
        i += 1;
    }

    parsed
}

/// Extract normalized `(tool, subcommand)` provenance fields from a command vector (`argv[0..]`)
/// and optional `argv[0]` shim name using the single-pass scanner.
pub fn extract_tool_and_subcommand(
    command: &[String],
    arg0: Option<&str>,
) -> (Option<String>, Option<String>) {
    let raw_tool = arg0
        .filter(|s| !s.is_empty())
        .or_else(|| command.first().map(String::as_str));
    let Some(raw_tool) = raw_tool else {
        return (None, None);
    };
    let tool = normalize_tool_name(raw_tool);
    if tool.is_empty() {
        return (None, None);
    }

    let os_args: Vec<OsString> = command
        .get(1..)
        .unwrap_or(&[])
        .iter()
        .map(OsString::from)
        .collect();
    let parsed = parse_tool_args(&tool, &os_args, &BTreeMap::new(), true);
    let subcommand = parsed.normalized_subcommand();
    (Some(tool), subcommand)
}

#[cfg(test)]
mod tests {
    use super::super::os_args;
    use super::*;

    #[test]
    fn single_pass_scanner_handles_arity_0_1_2_equals_ddash_and_plus_prefix() {
        let empty = BTreeMap::new();

        // Arity 2 (--option), arity 1 (--log-format, --max-jobs), arity 0 (--impure), --flag=value.
        let parsed = parse_tool_args(
            "nix",
            &os_args(&[
                "--option",
                "warn-dirty",
                "false",
                "--log-format",
                "bar",
                "--max-jobs=4",
                "--impure",
                "build",
                ".#pkg",
                "--",
                "--dry-run",
            ]),
            &empty,
            false,
        );
        assert_eq!(parsed.tool, "nix");
        assert_eq!(parsed.positionals, os_args(&["build", ".#pkg"]));
        assert_eq!(parsed.normalized_subcommand().as_deref(), Some("build"));
        assert!(parsed.saw_double_dash);
        assert_eq!(parsed.trailing_args, os_args(&["--dry-run"]));
        assert!(!parsed.has_flag("--dry-run"));
        assert!(parsed.has_flag("--option"));
        assert!(parsed.has_flag("--log-format"));
        assert!(parsed.has_flag("--max-jobs"));
        assert!(parsed.has_flag("--impure"));
        assert_eq!(parsed.flags[0].values, os_args(&["warn-dirty", "false"]));
        assert_eq!(parsed.flags[1].values, os_args(&["bar"]));
        assert_eq!(parsed.flags[2].values, os_args(&["4"]));
        assert!(parsed.flags[3].values.is_empty());

        // Cargo +toolchain prefix and arity-1 flags before subcommand.
        let cargo = parse_tool_args(
            "cargo",
            &os_args(&["+nightly", "-p", "foo", "--target-dir", "target/x", "check"]),
            &empty,
            true,
        );
        assert_eq!(cargo.plus_prefix, Some(OsString::from("+nightly")));
        assert_eq!(cargo.positionals, os_args(&["check"]));
        assert_eq!(cargo.normalized_subcommand().as_deref(), Some("check"));

        // `--` stops scanning before any positional.
        let stopped = parse_tool_args("nix", &os_args(&["--", "build"]), &empty, false);
        assert!(stopped.positionals.is_empty());
        assert_eq!(stopped.trailing_args, os_args(&["build"]));
    }

    #[cfg(unix)]
    #[test]
    fn single_pass_scanner_preserves_non_utf8_osstrings_losslessly() {
        use std::os::unix::ffi::OsStringExt;

        let raw_non_utf8 = OsString::from_vec(vec![b'/', b't', b'm', b'p', b'/', 0xff, 0xfe]);
        let args = vec![
            OsString::from("build"),
            OsString::from("--out-link"),
            raw_non_utf8.clone(),
            raw_non_utf8.clone(),
            OsString::from("--"),
            raw_non_utf8.clone(),
        ];
        let parsed = parse_tool_args("nix", &args, &BTreeMap::new(), false);
        assert_eq!(parsed.positionals.len(), 2);
        assert_eq!(parsed.positionals[0], OsString::from("build"));
        assert_eq!(parsed.positionals[1], raw_non_utf8);
        assert_eq!(parsed.flags[0].name, "--out-link");
        assert_eq!(parsed.flags[0].values, vec![raw_non_utf8.clone()]);
        assert_eq!(parsed.trailing_args, vec![raw_non_utf8]);
    }
}
