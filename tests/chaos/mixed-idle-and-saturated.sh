#!/usr/bin/env bash
# Scenario 3: Mixed idle-worker expansion followed by saturated-worker clamping.
# Runs inside an unprivileged systemd-run user scope with CPUQuota=200% and confirms:
#   1. Low-CPU idle/remote-waiting workers expand beyond 1 slot under headroom.
#   2. CPU-saturating workers trigger CFS throttle clamping without runaway expansion.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

INSIDE_SCOPE=false
CHAOS_FLOODGATE_ARG=""
CPU_QUOTA="200%"

while (($# > 0)); do
  case "$1" in
    --inside-scope)
      INSIDE_SCOPE=true
      shift
      ;;
    --floodgate)
      CHAOS_FLOODGATE_ARG="$2"
      shift 2
      ;;
    --cpu-quota)
      CPU_QUOTA="$2"
      shift 2
      ;;
    *)
      chaos_fail "unknown argument: $1"
      exit 2
      ;;
  esac
done

CHAOS_FLOODGATE_BIN="$(chaos_resolve_floodgate_bin "$CHAOS_FLOODGATE_ARG")"

if [[ "$INSIDE_SCOPE" != true ]]; then
  chaos_preflight
  chaos_run_scoped "mixed-workers" "${BASH_SOURCE[0]}" \
    "CPUQuota=${CPU_QUOTA}" \
    -- --floodgate "$CHAOS_FLOODGATE_BIN" --cpu-quota "$CPU_QUOTA"
  chaos_log "PASS mixed-idle-and-saturated (CPUQuota=${CPU_QUOTA})"
  exit 0
fi

trap chaos_cleanup EXIT

RUNTIME_DIR="$(mktemp -d "${TMPDIR:-/tmp}/floodgate-chaos-mixed-XXXXXX")"
chaos_register_temp_dir "$RUNTIME_DIR"
chaos_scrub_host_env "$RUNTIME_DIR"
WORKLOAD_PY="$SCRIPT_DIR/workload.py"
DAEMON_CFG="$SCRIPT_DIR/daemon-config.yaml"

FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" \
  "$CHAOS_FLOODGATE_BIN" daemon --config "$DAEMON_CFG" \
  >"$RUNTIME_DIR/daemon.log" 2>&1 &
DAEMON_PID=$!
chaos_register_pid "$DAEMON_PID"

chaos_wait_healthy "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" 15

# Phase 1: launch 3 low-CPU idle workers and confirm headroom-driven expansion.
idle_pids=()
for idx in 1 2 3; do
  FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" \
    "$CHAOS_FLOODGATE_BIN" run -- python3 "$WORKLOAD_PY" sleep --seconds 10 \
    >"$RUNTIME_DIR/idle-${idx}.log" 2>&1 &
  pid=$!
  chaos_register_pid "$pid"
  idle_pids+=("$pid")
  sleep 0.2
done

max_idle_active=0
max_idle_limit=0
while kill -0 "${idle_pids[0]}" 2>/dev/null \
  || kill -0 "${idle_pids[1]}" 2>/dev/null \
  || kill -0 "${idle_pids[2]}" 2>/dev/null; do
  if fields="$(chaos_status_fields "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" "$WORKLOAD_PY" \
    status.heavy_slots.active \
    status.heavy_slots.limit 2>/dev/null)"; then
    IFS=$'\t' read -r idle_active idle_limit <<<"$fields"
    if [[ "$idle_active" =~ ^[0-9]+$ ]] && ((idle_active > max_idle_active)); then
      max_idle_active=$idle_active
    fi
    if [[ "$idle_limit" =~ ^[0-9]+$ ]] && ((idle_limit > max_idle_limit)); then
      max_idle_limit=$idle_limit
    fi
  fi
  sleep 0.4
done

for pid in "${idle_pids[@]}"; do
  wait "$pid"
done

if ((max_idle_active < 2)); then
  chaos_fail "expected idle workers to expand concurrency under headroom (peak_idle_active=${max_idle_active}, expected >= 2)"
  exit 1
fi

# Phase 2: launch 3 CPU-saturating workers inside the 200% quota scope and verify CFS clamping.
sat_pids=()
for idx in 1 2 3; do
  FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" \
    "$CHAOS_FLOODGATE_BIN" run -- python3 "$WORKLOAD_PY" cpu --workers 3 --seconds 8 \
    >"$RUNTIME_DIR/sat-${idx}.log" 2>&1 &
  pid=$!
  chaos_register_pid "$pid"
  sat_pids+=("$pid")
  sleep 0.2
done

observed_throttle=false
min_sat_limit=99
max_sat_active=0

while kill -0 "${sat_pids[0]}" 2>/dev/null \
  || kill -0 "${sat_pids[1]}" 2>/dev/null \
  || kill -0 "${sat_pids[2]}" 2>/dev/null; do
  if fields="$(chaos_status_fields "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" "$WORKLOAD_PY" \
    status.heavy_slots.active \
    status.heavy_slots.limit \
    status.telemetry.cgroup_cpu_throttle_ratio 2>/dev/null)"; then
    IFS=$'\t' read -r active limit throttle <<<"$fields"
    if [[ "$active" =~ ^[0-9]+$ ]] && ((active > max_sat_active)); then
      max_sat_active=$active
    fi
    if [[ "$limit" =~ ^[0-9]+$ ]] && ((limit < min_sat_limit)); then
      min_sat_limit=$limit
    fi
    if [[ "$throttle" != "null" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) > 0.0 else 1)" "$throttle"; then
      observed_throttle=true
    fi
  fi
  sleep 0.4
done

for pid in "${sat_pids[@]}"; do
  wait "$pid"
done

if [[ "$observed_throttle" != true ]]; then
  chaos_fail "expected CFS throttling during saturated phase under CPUQuota=${CPU_QUOTA}"
  exit 1
fi

if ((min_sat_limit >= max_idle_limit && min_sat_limit > 1)); then
  chaos_fail "expected saturated phase to contract concurrency below idle peak (min_sat_limit=${min_sat_limit}, max_idle_limit=${max_idle_limit})"
  exit 1
fi

chaos_log "verified mixed workload: peak_idle_active=${max_idle_active}, max_idle_limit=${max_idle_limit}, min_sat_limit=${min_sat_limit}, max_sat_active=${max_sat_active}, throttle=true"
