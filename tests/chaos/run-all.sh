#!/usr/bin/env bash
# Run all unprivileged cgroup v2 chaos scenarios sequentially.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

EXTRA_ARGS=()
while (($# > 0)); do
  case "$1" in
    --floodgate)
      EXTRA_ARGS+=("--floodgate" "$2")
      shift 2
      ;;
    *)
      chaos_fail "unknown argument: $1"
      exit 2
      ;;
  esac
done

scenarios=(
  "cpu-quota-saturation.sh"
  "memory-high-reclaim.sh"
  "mixed-idle-and-saturated.sh"
)

for scenario in "${scenarios[@]}"; do
  chaos_log "=== running ${scenario} ==="
  bash "$SCRIPT_DIR/$scenario" ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
done

chaos_log "all ${#scenarios[@]} cgroup v2 chaos scenarios passed"
