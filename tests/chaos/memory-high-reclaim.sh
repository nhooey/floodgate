#!/usr/bin/env bash
# Scenario 2: MemoryHigh / MemoryMax zram reclaim hold inside an unprivileged user scope.
# Verifies floodgate reacts to min(memory.high, memory.max) reclaim with an immediate
# admission hold, zero OOM kills, and clean recovery once memory pressure releases.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

INSIDE_SCOPE=false
CHAOS_FLOODGATE_ARG=""
MEMORY_HIGH="48M"
MEMORY_MAX="192M"
ALLOC_MIB="60"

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
    --memory-high)
      MEMORY_HIGH="$2"
      shift 2
      ;;
    --memory-max)
      MEMORY_MAX="$2"
      shift 2
      ;;
    --alloc-mib)
      ALLOC_MIB="$2"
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
  chaos_run_scoped "mem-reclaim" "${BASH_SOURCE[0]}" \
    "MemoryHigh=${MEMORY_HIGH}" \
    "MemoryMax=${MEMORY_MAX}" \
    -- --floodgate "$CHAOS_FLOODGATE_BIN" \
    --memory-high "$MEMORY_HIGH" \
    --memory-max "$MEMORY_MAX" \
    --alloc-mib "$ALLOC_MIB"
  chaos_log "PASS memory-high-reclaim (MemoryHigh=${MEMORY_HIGH}, MemoryMax=${MEMORY_MAX})"
  exit 0
fi

trap chaos_cleanup EXIT

RUNTIME_DIR="$(mktemp -d "${TMPDIR:-/tmp}/floodgate-chaos-mem-XXXXXX")"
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

# Trigger incremental dirty allocation above MemoryHigh while staying well below MemoryMax.
python3 "$WORKLOAD_PY" memory \
  --mib "$ALLOC_MIB" \
  --chunk-mib 4 \
  --step-ms 150 \
  --hold-seconds 6 \
  >"$RUNTIME_DIR/allocator.log" 2>&1 &
ALLOC_PID=$!
chaos_register_pid "$ALLOC_PID"

observed_hold=false
observed_pressure=false

while kill -0 "$ALLOC_PID" 2>/dev/null; do
  if fields="$(chaos_status_fields "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" "$WORKLOAD_PY" \
    status.pressure.state \
    status.telemetry.memory_pressure \
    status.heavy_slots.hold_reason \
    status.admission_blocked_reason 2>/dev/null)"; then
    IFS=$'\t' read -r pstate mpress hold_reason blocked_reason <<<"$fields"
    if [[ "$mpress" != "normal" && "$mpress" != "null" ]] || [[ "$pstate" != "normal" && "$pstate" != "null" ]]; then
      observed_pressure=true
    fi
    if [[ "$hold_reason" != "null" ]] || [[ "$blocked_reason" != "null" ]]; then
      observed_hold=true
    fi
  fi
  sleep 0.35
done

wait "$ALLOC_PID"

oom_kills="$(python3 "$WORKLOAD_PY" cgroup-memory-event --key oom_kill)"
if [[ "$oom_kills" != "0" ]]; then
  chaos_fail "unexpected OOM kills inside scope: memory.events oom_kill=${oom_kills}"
  exit 1
fi

if [[ "$observed_pressure" != true || "$observed_hold" != true ]]; then
  chaos_fail "expected real MemoryHigh reclaim pressure (${observed_pressure}) and admission hold (${observed_hold})"
  exit 1
fi

# Verify clean recovery after memory allocator exits.
recovered=false
deadline=$((SECONDS + 20))
while ((SECONDS < deadline)); do
  if fields="$(chaos_status_fields "$CHAOS_FLOODGATE_BIN" "$RUNTIME_DIR" "$WORKLOAD_PY" \
    status.pressure.state \
    status.heavy_slots.hold_reason 2>/dev/null)"; then
    IFS=$'\t' read -r pstate hold_reason <<<"$fields"
    if [[ "$pstate" == "normal" && "$hold_reason" == "null" ]] \
      && FLOODGATE_RUNTIME_DIR="$RUNTIME_DIR" "$CHAOS_FLOODGATE_BIN" health >/dev/null 2>&1; then
      recovered=true
      break
    fi
  fi
  sleep 0.5
done

if [[ "$recovered" != true ]]; then
  chaos_fail "floodgate did not recover to normal/healthy within 20s after MemoryHigh release"
  exit 1
fi

chaos_log "verified MemoryHigh hold, zero OOM kills, and clean recovery"
