import json
import time


def parse_systemd_properties(raw: str) -> dict[str, str]:
    pairs = (line.split("=", 1) for line in raw.splitlines() if "=" in line)
    return {key.strip(): value.strip() for key, value in pairs}


fg.start()
fg.wait_for_unit("floodgate.service", timeout=60)

with subtest("systemd Type=notify and WatchdogSec unit properties"):
    props = parse_systemd_properties(
        fg.succeed(
            "systemctl show floodgate.service "
            "-p Type -p ActiveState -p SubState -p WatchdogUSec"
        )
    )
    assert props.get("Type") == "notify", f"unexpected Type: {props}"
    assert props.get("ActiveState") == "active", f"unexpected ActiveState: {props}"
    assert props.get("SubState") == "running", f"unexpected SubState: {props}"
    watchdog = props.get("WatchdogUSec", "")
    assert watchdog not in ("", "0", "infinity"), f"WatchdogSec not configured: {props}"

with subtest("0o700 runtime dir and 0o600 socket and status permissions"):
    dir_mode = fg.succeed("stat -c '%a' /run/floodgate").strip()
    sock_mode = fg.succeed("stat -c '%a' /run/floodgate/daemon.sock").strip()
    status_mode = fg.succeed("stat -c '%a' /run/floodgate/status.json").strip()
    assert dir_mode == "700", f"expected /run/floodgate mode 700, got {dir_mode}"
    assert sock_mode == "600", f"expected daemon.sock mode 600, got {sock_mode}"
    assert status_mode == "600", f"expected status.json mode 600, got {status_mode}"

with subtest("floodgate health exits 0 and reports healthy JSON"):
    health_raw = fg.succeed("floodgate health --json")
    health = json.loads(health_raw)
    assert health["state"] == "healthy", f"unexpected health report: {health}"
    assert health["reachable"] is True
    assert health["fresh"] is True

with subtest("floodgate status --markdown emits GFM pipe tables"):
    md = fg.succeed("floodgate status --markdown")
    assert "| Metric | Value |" in md, f"missing GFM header in:\n{md}"
    assert "| --- | --- |" in md, f"missing GFM separator in:\n{md}"
    assert "| State | online |" in md, f"missing online state row in:\n{md}"

with subtest("multi-client floodgate run admission and queueing"):
    fg.succeed(
        "sh -c 'floodgate run -- sh -c "
        "\"touch /tmp/fg-h1-started; sleep 3; touch /tmp/fg-h1-done\" "
        ">/tmp/fg-h1.log 2>&1 & echo $! > /tmp/fg-h1.pid'"
    )

    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        rc, _ = fg.execute("test -f /tmp/fg-h1-started")
        if rc == 0:
            break
        time.sleep(0.1)
    fg.succeed("test -f /tmp/fg-h1-started")

    fg.succeed(
        "sh -c 'floodgate run -- sh -c \"touch /tmp/fg-h2-done\" "
        ">/tmp/fg-h2.log 2>&1 & echo $! > /tmp/fg-h2.pid'"
    )

    queued_seen = False
    active_seen = False
    poll_deadline = time.monotonic() + 15.0
    while time.monotonic() < poll_deadline:
        snap = json.loads(fg.succeed("floodgate status --json"))
        heavy = snap["status"]["heavy_slots"]
        if heavy["active"] == 1:
            active_seen = True
        if heavy["queued"] >= 1:
            queued_seen = True
            break
        rc_done, _ = fg.execute("test -f /tmp/fg-h2-done")
        if rc_done == 0:
            break
        time.sleep(0.1)

    assert active_seen, "first client was never observed holding the active slot"
    assert queued_seen, "second client was never observed queued behind the active holder"

    wait_deadline = time.monotonic() + 20.0
    while time.monotonic() < wait_deadline:
        rc1, _ = fg.execute("test -f /tmp/fg-h1-done")
        rc2, _ = fg.execute("test -f /tmp/fg-h2-done")
        if rc1 == 0 and rc2 == 0:
            break
        time.sleep(0.15)

    fg.succeed("test -f /tmp/fg-h1-done")
    fg.succeed("test -f /tmp/fg-h2-done")

    settle_deadline = time.monotonic() + 10.0
    while time.monotonic() < settle_deadline:
        snap = json.loads(fg.succeed("floodgate status --json"))
        heavy = snap["status"]["heavy_slots"]
        if heavy["active"] == 0 and heavy["queued"] == 0:
            break
        time.sleep(0.15)

    final_snap = json.loads(fg.succeed("floodgate status --json"))
    assert final_snap["status"]["heavy_slots"]["active"] == 0
    assert final_snap["status"]["heavy_slots"]["queued"] == 0
    fg.succeed("floodgate health")
