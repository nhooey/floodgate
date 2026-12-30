#!/usr/bin/env python3
"""Synthetic CPU, memory, and sleep workloads plus status JSON helpers for cgroup chaos tests."""

from __future__ import annotations

import argparse
import functools
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import signal
import sys
import time
from types import FrameType
from typing import Any


def parse_cgroup_v2_rel_path(proc_self_cgroup: str) -> str | None:
    """Return the relative unified cgroup v2 path from /proc/self/cgroup text."""
    for line in proc_self_cgroup.splitlines():
        if line.startswith("0::"):
            rel = line[3:].strip().lstrip("/")
            if any(part == ".." for part in rel.split("/")):
                return None
            return rel
    return None


def parse_memory_events(raw: str) -> dict[str, int]:
    """Parse cgroup v2 memory.events key/value lines into an integer mapping."""
    pairs = (
        line.split()
        for line in raw.splitlines()
        if line.strip()
    )
    return {
        parts[0]: int(parts[1])
        for parts in pairs
        if len(parts) >= 2 and parts[1].isdigit()
    }


def extract_dotted_field(data: Any, dotted_path: str) -> Any:
    """Walk a dotted path over parsed JSON dicts without mutating input."""
    return functools.reduce(
        lambda cur, key: cur[key] if isinstance(cur, dict) and key in cur else None,
        dotted_path.split("."),
        data,
    )


def burn_cpu_worker(duration_seconds: float) -> None:
    """Tight CPU-bound loop for one child process."""
    deadline = time.monotonic() + duration_seconds
    acc = 0
    while time.monotonic() < deadline:
        for idx in range(50_000):
            acc = (acc + idx * idx) & 0xFFFFFFFF


def run_cpu(duration_seconds: float, workers: int) -> int:
    """Run one or more parallel CPU-burning child processes for duration_seconds."""
    count = max(1, workers)
    if count == 1:
        burn_cpu_worker(duration_seconds)
        return 0
    procs = tuple(
        multiprocessing.Process(target=burn_cpu_worker, args=(duration_seconds,))
        for _ in range(count)
    )

    def terminate_workers(_signum: int, _frame: FrameType | None) -> None:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
        for proc in procs:
            proc.join(timeout=2.0)
        raise SystemExit(143)

    prev_handler = signal.signal(signal.SIGTERM, terminate_workers)
    try:
        for proc in procs:
            proc.start()
        for proc in procs:
            proc.join()
        return 0 if all(proc.exitcode == 0 for proc in procs) else 1
    finally:
        signal.signal(signal.SIGTERM, prev_handler)
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=2.0)


def incompressible_chunk(size_bytes: int, seed: int) -> bytearray:
    """Generate a non-zero, low-compressibility byte buffer so zram reclaim allocates real pages."""
    block = hashlib.sha256(f"floodgate-chaos-{seed}".encode("ascii")).digest()
    repeats = (size_bytes + len(block) - 1) // len(block)
    buf = bytearray((block * repeats)[:size_bytes])
    # Touch every 4 KiB page with a unique byte so pages are dirtied and resist deduplication.
    for offset in range(0, size_bytes, 4096):
        buf[offset] = (seed + (offset // 4096)) & 0xFF
    return buf


def run_memory(mib: int, chunk_mib: int, step_ms: int, hold_seconds: float) -> int:
    """Incrementally allocate dirty pages to cross MemoryHigh without triggering OOM."""
    chunk_bytes = max(1, chunk_mib) * 1024 * 1024
    total_chunks = max(1, (mib + max(1, chunk_mib) - 1) // max(1, chunk_mib))
    buffers: list[bytearray] = []
    for idx in range(total_chunks):
        buffers.append(incompressible_chunk(chunk_bytes, idx))
        if step_ms > 0:
            time.sleep(step_ms / 1000.0)
    if hold_seconds > 0:
        time.sleep(hold_seconds)
    # Keep buffers live until after the hold window.
    checksum = sum(buf[0] for buf in buffers)
    _ = checksum
    return 0


def run_sleep(duration_seconds: float) -> int:
    """Sleep with minimal CPU and memory footprint to model idle or remote-waiting workers."""
    time.sleep(max(0.0, duration_seconds))
    return 0


def run_inspect_status(fields: tuple[str, ...]) -> int:
    """Read `floodgate status --json` from stdin and print requested dotted fields tab-separated."""
    payload = json.loads(sys.stdin.read())
    values = tuple(
        "null"
        if val is None
        else ("true" if val is True else ("false" if val is False else str(val)))
        for val in (extract_dotted_field(payload, path) for path in fields)
    )
    print("\t".join(values))
    return 0


def run_cgroup_memory_events(event_key: str) -> int:
    """Print the requested integer counter from the current process's cgroup v2 memory.events."""
    cgroup_text = Path("/proc/self/cgroup").read_text(encoding="utf-8")
    rel = parse_cgroup_v2_rel_path(cgroup_text)
    if rel is None:
        print("0")
        return 0
    cgroup_dir = Path("/sys/fs/cgroup") / rel if rel else Path("/sys/fs/cgroup")
    events_path = cgroup_dir / "memory.events"
    if not events_path.is_file():
        print("0")
        return 0
    events = parse_memory_events(events_path.read_text(encoding="utf-8"))
    print(events.get(event_key, 0))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Synthetic workload and status helper for cgroup chaos tests.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    cpu_parser = subparsers.add_parser("cpu", help="Burn CPU across N worker processes.")
    cpu_parser.add_argument("--seconds", type=float, required=True)
    cpu_parser.add_argument("--workers", type=int, default=1)

    mem_parser = subparsers.add_parser("memory", help="Allocate dirty anonymous memory incrementally.")
    mem_parser.add_argument("--mib", type=int, required=True)
    mem_parser.add_argument("--chunk-mib", type=int, default=4)
    mem_parser.add_argument("--step-ms", type=int, default=150)
    mem_parser.add_argument("--hold-seconds", type=float, default=6.0)

    sleep_parser = subparsers.add_parser("sleep", help="Sleep with near-zero CPU/memory use.")
    sleep_parser.add_argument("--seconds", type=float, required=True)

    status_parser = subparsers.add_parser("inspect-status", help="Extract dotted fields from status JSON on stdin.")
    status_parser.add_argument("fields", nargs="+")

    events_parser = subparsers.add_parser("cgroup-memory-event", help="Read a counter from cgroup v2 memory.events.")
    events_parser.add_argument("--key", default="oom_kill")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "cpu":
        return run_cpu(args.seconds, args.workers)
    if args.command == "memory":
        return run_memory(args.mib, args.chunk_mib, args.step_ms, args.hold_seconds)
    if args.command == "sleep":
        return run_sleep(args.seconds)
    if args.command == "inspect-status":
        return run_inspect_status(tuple(args.fields))
    if args.command == "cgroup-memory-event":
        return run_cgroup_memory_events(args.key)
    return 2


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    sys.exit(main())
