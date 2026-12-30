#!/usr/bin/env bash
# Shared unprivileged cgroup v2 chaos helpers for tests/chaos/*.sh.

CHAOS_TRACKED_PIDS=()
CHAOS_TEMP_DIRS=()

chaos_log() {
  printf '[chaos] %s\n' "$*" >&2
}

chaos_fail() {
  printf '[chaos][FAIL] %s\n' "$*" >&2
  return 1
}

chaos_register_pid() {
  CHAOS_TRACKED_PIDS+=("$1")
}

chaos_register_temp_dir() {
  CHAOS_TEMP_DIRS+=("$1")
}

chaos_cleanup() {
  local pid
  for pid in "${CHAOS_TRACKED_PIDS[@]}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done

  local deadline=$((SECONDS + 5))
  for pid in "${CHAOS_TRACKED_PIDS[@]}"; do
    while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  done

  local dir
  for dir in "${CHAOS_TEMP_DIRS[@]}"; do
    if [[ -n "$dir" && -d "$dir" && "$dir" == */floodgate-chaos-* ]]; then
      rm -rf -- "$dir"
    fi
  done
}

chaos_resolve_floodgate_bin() {
  local explicit="${1:-}"
  if [[ -n "$explicit" ]]; then
    if [[ -x "$explicit" ]]; then
      printf '%s\n' "$explicit"
      return 0
    fi
    chaos_fail "floodgate binary is not executable: $explicit"
    return 1
  fi
  if [[ -n "${FLOODGATE_BIN:-}" && -x "$FLOODGATE_BIN" ]]; then
    printf '%s\n' "$FLOODGATE_BIN"
    return 0
  fi
  if command -v floodgate >/dev/null 2>&1; then
    command -v floodgate
    return 0
  fi
  local repo_root
  repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
  local candidate
  for candidate in "$repo_root/target/release/floodgate" "$repo_root/target/debug/floodgate"; do
    if [[ -x "$candidate" ]]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  chaos_fail "unable to locate floodgate binary (pass --floodgate <path> or set FLOODGATE_BIN)"
  return 1
}

chaos_preflight() {
  local tool
  for tool in systemd-run systemctl python3; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      chaos_fail "required tool missing from PATH: $tool"
      return 1
    fi
  done

  if [[ ! -f /sys/fs/cgroup/cgroup.controllers ]]; then
    chaos_fail "cgroup v2 unified hierarchy not mounted at /sys/fs/cgroup"
    return 1
  fi

  if ! systemd-run --user --scope --collect --quiet -- true 2>/dev/null; then
    chaos_fail "unprivileged systemd-run --user --scope --collect failed (user systemd manager or cgroup v2 delegation unavailable)"
    return 1
  fi
}

chaos_scrub_host_env() {
  local runtime_dir="$1"
  local var
  while IFS= read -r var; do
    if [[ -n "$var" ]]; then
      unset "$var"
    fi
  done < <(compgen -v FLOODGATE || true)

  mkdir -p \
    "$runtime_dir/.isolated-home" \
    "$runtime_dir/.isolated-xdg/config" \
    "$runtime_dir/.isolated-xdg/state" \
    "$runtime_dir/.isolated-xdg/runtime"

  export HOME="$runtime_dir/.isolated-home"
  export XDG_CONFIG_HOME="$runtime_dir/.isolated-xdg/config"
  export XDG_STATE_HOME="$runtime_dir/.isolated-xdg/state"
  export XDG_RUNTIME_DIR="$runtime_dir/.isolated-xdg/runtime"
  export FLOODGATE_RUNTIME_DIR="$runtime_dir"
}

chaos_wait_healthy() {
  local floodgate_bin="$1"
  local runtime_dir="$2"
  local timeout_secs="${3:-15}"
  local deadline=$((SECONDS + timeout_secs))
  while ((SECONDS < deadline)); do
    if FLOODGATE_RUNTIME_DIR="$runtime_dir" "$floodgate_bin" health >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.2
  done
  chaos_fail "floodgate daemon in $runtime_dir did not become healthy within ${timeout_secs}s"
  return 1
}

chaos_status_fields() {
  local floodgate_bin="$1"
  local runtime_dir="$2"
  local workload_py="$3"
  shift 3
  FLOODGATE_RUNTIME_DIR="$runtime_dir" "$floodgate_bin" status --json \
    | python3 "$workload_py" inspect-status "$@"
}

chaos_assert_no_lingering_scope() {
  local unit_name="$1"
  local deadline=$((SECONDS + 10))
  while ((SECONDS < deadline)); do
    if ! systemctl --user is-active --quiet "$unit_name" 2>/dev/null; then
      local listed
      listed="$(systemctl --user list-units --all --no-legend --plain "$unit_name" 2>/dev/null || true)"
      if [[ -z "$listed" ]]; then
        return 0
      fi
    fi
    sleep 0.2
  done
  chaos_fail "transient user scope lingered after teardown: $unit_name"
  return 1
}

chaos_run_scoped() {
  local scenario_slug="$1"
  local script_path="$2"
  shift 2

  local props=()
  while (($# > 0)); do
    if [[ "$1" == "--" ]]; then
      shift
      break
    fi
    props+=("--property=$1")
    shift
  done

  local scope_unit="floodgate-chaos-${scenario_slug}-$$.scope"
  chaos_log "launching transient user scope ${scope_unit} (${props[*]})"
  local rc=0
  systemd-run \
    --user \
    --scope \
    --collect \
    --quiet \
    --unit="$scope_unit" \
    "${props[@]}" \
    -- bash "$script_path" --inside-scope "$@" || rc=$?

  chaos_assert_no_lingering_scope "$scope_unit"
  return "$rc"
}
