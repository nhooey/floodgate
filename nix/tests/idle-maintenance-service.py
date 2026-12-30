import json
import re


def parse_systemd_properties(raw: str) -> dict[str, str]:
    pairs = (line.split("=", 1) for line in raw.splitlines() if "=" in line)
    return {key.strip(): value.strip() for key, value in pairs}


def extract_config_path(exec_start: str) -> str:
    match = re.search(r"--config\s+(\S+)", exec_start)
    assert match is not None, f"could not locate --config path in ExecStart: {exec_start}"
    return match.group(1).strip("'\"")


fgidle.start()
fgidle.wait_for_unit("floodgate.service", timeout=60)
fgidle.wait_for_unit("idle-maintenance.timer", timeout=60)

with subtest("floodgate daemon is healthy under PID 1 systemd"):
    fgidle.succeed("floodgate health")

with subtest("idle-maintenance.timer is active and targets idle-maintenance.service"):
    timer_props = parse_systemd_properties(
        fgidle.succeed(
            "systemctl show idle-maintenance.timer "
            "-p ActiveState -p SubState -p Unit"
        )
    )
    assert timer_props.get("ActiveState") == "active", f"unexpected timer state: {timer_props}"
    assert timer_props.get("SubState") == "waiting", f"unexpected timer substate: {timer_props}"
    assert timer_props.get("Unit") == "idle-maintenance.service", (
        f"unexpected timer target: {timer_props}"
    )

with subtest("idle-maintenance.service unit properties and config check"):
    svc_props = parse_systemd_properties(
        fgidle.succeed(
            "systemctl show idle-maintenance.service "
            "-p Type -p Nice -p ExecStart"
        )
    )
    assert svc_props.get("Type") == "oneshot", f"unexpected service Type: {svc_props}"
    assert svc_props.get("Nice") == "19", f"unexpected Nice: {svc_props}"
    config_path = extract_config_path(svc_props.get("ExecStart", ""))
    fgidle.succeed(f"idle-maintenance --config {config_path} config check")
    status_before = json.loads(
        fgidle.succeed(f"idle-maintenance --config {config_path} status --json")
    )
    smoke_before = [t for t in status_before["tasks"] if t["id"] == "smoke"]
    assert len(smoke_before) == 1, f"smoke task missing from status: {status_before}"
    assert smoke_before[0]["due"] is True, f"expected smoke task due before run: {smoke_before}"

with subtest("idle-maintenance.service executes due smoke task cleanly under floodgate"):
    fgidle.succeed("systemctl start idle-maintenance.service")
    fgidle.succeed("test -f /tmp/idle-maintenance-smoke-ran")
    svc_props = parse_systemd_properties(
        fgidle.succeed("systemctl show idle-maintenance.service -p ExecStart")
    )
    config_path = extract_config_path(svc_props.get("ExecStart", ""))
    status_after = json.loads(
        fgidle.succeed(f"idle-maintenance --config {config_path} status --json")
    )
    smoke_after = [t for t in status_after["tasks"] if t["id"] == "smoke"]
    assert len(smoke_after) == 1
    assert smoke_after[0]["due"] is False, f"expected smoke task stamped after run: {smoke_after}"
    assert smoke_after[0]["last_run_secs"] is not None
