#!/usr/bin/env bash
# Scenario 1: CPU quota saturation inside an unprivileged systemd-run user scope.
# Verifies real cgroup v2 CFS throttle clamping (delta_nr_throttled / delta_nr_periods)
# and confirms floodgate prevents runaway heavy-slot admission under saturation.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

INSIDE_SCOPE=false
CHAOS_FLOODGATE_ARG=""
CPU_QUOTA="100%"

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
  chaos_run_scoped "cpu-quota" "${BASH_SOURCE[0]}" \
    "CPUQuota=${CPU_QUOTA}" \
    -- --floodgate "$CHAOS_FLOODGATE_BIN" --cpu-quota "$CPU_QUOTA"
  chaos_log "PASS cpu-quota-saturation (CPUQuota=${CPU_QUOTA})"
  exit 0
fi

trap chaos_cleanup EXIT

RUNTIME_DIR="$(mktemp -d "${TMPDIR:-/tmp}/floodgate-chaos-cpu-XXXXXX")"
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

# Launch two CPU-saturating workers concurrently inside the 1-core quota scope.
FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" \
  "$CHAOS_FLOODGATE_BIN" run -- python3 "$WORKLOAD_PY" cpu --workers 2 --seconds 6 \
  >"$RUNTIME_DIR/worker1.log" 2>&1 &
W1_PID=$!
chaos_register_pid "$W1_PID"

sleep 0.3

FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" \
  "$CHAOS_FLOODGATE_BIN" run -- python3 "$WORKLOAD_PY" cpu --workers 2 --seconds 4 \
  >"$RUNTIME_DIR/worker2.log" 2>&1 &
W2_PID=$!
chaos_register_pid "$W2_PID"

max_active=0
observed_throttle=false
observed_queued=false

while kill -0 "$W1_PID" 2>/dev/null || kill -0 "$W2_PID" 2>/dev/null; do
  if fields="$(chaos_status_fields "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" "$WORKLOAD_PY" \
    status.heavy_slots.active \
    status.heavy_slots.limit \
    status.heavy_slots.queued \
    status.telemetry.cgroup_cpu_throttle_ratio 2>/dev/null)"; then
    IFS=$'\t' read -r active limit queued throttle <<<"$fields"
    if [[ "$active" =~ ^[0-9]+$ ]] && ((active > max_active)); then
      max_active=$active
    fi
    if [[ "$queued" =~ ^[0-9]+$ ]] && ((queued >= 1)); then
      observed_queued=true
    fi
    if [[ "$throttle" != "null" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) > 0.0 else 1)" "$throttle"; then
      observed_throttle=true
    fi
  fi
  sleep 0.4
done

wait "$W1_PID"
wait "$W2_PID"

if [[ "$observed_throttle" != true ]]; then
  chaos_fail "expected real cgroup v2 CFS throttling (cgroup_cpu_throttle_ratio > 0) under CPUQuota=${CPU_QUOTA}"
  exit 1
fi

if ((max_active > 1)); then
  chaos_fail "runaway admission under CPUQuota=${CPU_QUOTA}: peak heavy_slots.active=${max_active} (expected <= 1)"
  exit 1
fi

if [[ "$observed_queued" != true ]]; then
  chaos_fail "expected second saturated worker to queue while first held the slot under CPUQuota=${CPU_QUOTA}"
  exit 1
fi

chaos_log "verified CFS throttle clamping, queued=true, peak_active=${max_active}"
