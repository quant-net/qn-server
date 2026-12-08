#!/usr/bin/env python
"""
Minimal 2-agent link adjacency test.

Starts only LBNL-Q and LBNL-SWITCH agents to verify fast convergence.
Useful for quick local testing and debugging.

Prerequisites:
  - mosquitto running on localhost:1883
  - mongo running on localhost:27017
  - workspace root at /Users/se-youngyu/quantum/

Usage:
  python -u regression_tests/scripts/link_adjacency_minimal.py
"""

import asyncio
import json
import logging
import os
import subprocess
import sys
import tempfile
from quantnet_mq.msgserver import MsgServer
from quantnet_mq.rpcclient import RPCClient

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
log = logging.getLogger(__name__)

# Resolve workspace root from this script's path
WORKSPACE = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))


def make_local_agent_cfg(workspace, template_cfg_path):
    """
    Read agent.cfg template and rewrite Docker paths to workspace-absolute paths.

    Replaces /qn-agent/config/ and ../qn-agent/config/ with absolute workspace paths.

    Args:
        workspace: Absolute path to workspace root
        template_cfg_path: Path to the template agent.cfg

    Returns:
        Path to temporary agent.cfg with rewritten paths
    """
    with open(template_cfg_path, 'r') as f:
        lines = f.readlines()

    # Process line by line: replace qn-agent/config paths with workspace absolute path
    # Be careful to avoid double-replacement by checking the source pattern first
    workspace_cfg_path = os.path.join(workspace, 'qn-agent', 'config') + '/'
    new_lines = []
    for line in lines:
        if 'path=' in line and 'qn-agent/config/' in line:
            # First try relative path
            if '../qn-agent/config/' in line:
                line = line.replace('../qn-agent/config/', workspace_cfg_path)
            # Then try absolute path (only if relative wasn't already replaced)
            elif '/qn-agent/config/' in line:
                line = line.replace('/qn-agent/config/', workspace_cfg_path)
        new_lines.append(line)

    # Write to temp file
    temp_file = tempfile.NamedTemporaryFile(
        mode='w',
        prefix='agent_cfg_',
        suffix='.cfg',
        delete=False
    )
    temp_file.writelines(new_lines)
    temp_file.close()

    return temp_file.name


# Expected outbound links for 2-agent topology (only LBNL-Q and LBNL-SWITCH)
EXPECTED_LINKS = {
    ("LBNL-Q", "LBNL-SWITCH", "1"): "QUANTUM_UP",
    ("LBNL-Q", "LBNL-SWITCH", "4"): "CONTROL_UP",
    ("LBNL-SWITCH", "LBNL-Q", "2"): "CONTROL_UP",
    ("LBNL-SWITCH", "LBNL-Q", "3"): "CONTROL_UP",
}

# Agent topology config file mapping
AGENTS = {
    "LBNL-Q": "conf_lbnl-q.json",
    "LBNL-SWITCH": "conf_lbnl-switch.json",
}


def start_controller():
    """Start the quantnet controller as a subprocess with output redirection."""
    logfile = os.path.join(tempfile.gettempdir(), "link_minimal_controller.log")
    log_file = open(logfile, "w")
    cmd = [
        sys.executable,
        "-m", "quantnet_controller.cli",
        "--mq-broker-host", "localhost",
        "--mq-mongo-host", "localhost",
        "-c", os.path.join(WORKSPACE, "etc", "quantnet.cfg"),
        "--plugin-path", os.path.join(WORKSPACE, "qn-plugins", "plugins"),
        "--schema-path", os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"),
    ]
    env = os.environ.copy()
    env["QUANTNET_LINK_ADJACENCY"] = "true"
    proc = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT, env=env)
    proc._logfile = logfile
    proc._log_file = log_file
    return proc


def start_agent(agent_id, node_config):
    """Start a quantnet agent as a subprocess with output redirection."""
    logfile = os.path.join(tempfile.gettempdir(), f"link_minimal_{agent_id}.log")
    log_file = open(logfile, "w")

    # Create a local agent.cfg with workspace-absolute paths
    local_agent_cfg = make_local_agent_cfg(
        WORKSPACE,
        os.path.join(WORKSPACE, "qn-agent", "config", "agent.cfg")
    )

    cmd = [
        sys.executable,
        "-m", "quantnet_agent.cli",
        "-a", agent_id,
        "-n", node_config,
        "-c", local_agent_cfg,
        "--mq-broker-host", "localhost",
        "--no-repl",
        "--interpreter-path", os.path.join(WORKSPACE, "qn-plugins", "plugins", "pingpong", "interpreter"),
        "--schema-path", os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"),
    ]
    proc = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
    proc._logfile = logfile
    proc._log_file = log_file
    return proc


def terminate_all(procs):
    """Terminate all subprocesses, with SIGTERM then SIGKILL."""
    for proc in procs:
        try:
            proc.terminate()
        except Exception:
            pass
    for proc in procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def check_logs(procs):
    """Check all process logs for errors."""
    ERROR_PATTERNS = [
        "Traceback",
        "FileNotFoundError",
        "Errno",
        "InvalidStateError",
        "Task exception was never retrieved",
    ]
    # Patterns to exclude (acceptable errors when running --no-repl)
    EXCLUDE_PATTERNS = [
        "Timeout awaiting RPC response",  # Expected with --no-repl
    ]

    errors = []
    for proc in procs:
        if not hasattr(proc, "_logfile"):
            continue
        try:
            if hasattr(proc, "_log_file"):
                proc._log_file.flush()
            with open(proc._logfile) as f:
                log_content = f.read()

            for pattern in ERROR_PATTERNS:
                if pattern in log_content:
                    # Extract the matching lines for context, excluding acceptable ones
                    matching_lines = [
                        line for line in log_content.split('\n')
                        if pattern in line and not any(exc in line for exc in EXCLUDE_PATTERNS)
                    ]
                    if matching_lines:
                        errors.append(f"{os.path.basename(proc._logfile)}: {pattern} found")
                        # Only report first 3 matching lines to avoid spam
                        for line in matching_lines[:3]:
                            if line.strip():
                                errors.append(f"  → {line[:100]}")  # Truncate long lines
        except Exception as e:
            log.debug("Error reading log %s: %s", proc._logfile, e)
    return errors


class LinkMonitor:
    """Subscribe to monitor topic and collect link state updates."""

    def __init__(self, known_cids):
        self.states = {}  # (src, dst, ch) -> state
        self.down_events = []
        self.known_cids = known_cids

    async def on_message(self, msg):
        """Async callback for monitor messages."""
        try:
            data = json.loads(msg)
            if data.get("eventType") != "linkStateUpdate":
                return
            value = data["value"]
            src = value["src_cid"]
            if src not in self.known_cids:
                return  # Filter out events from other agents
            key = (src, value["dst_cid"], str(value["channel_id"]))
            self.states[key] = value["state"]
            if value["state"] == "DOWN":
                self.down_events.append(key)
        except Exception as e:
            log.debug("Error processing monitor message: %s", e)

    def check_convergence(self, expected):
        """Check if all expected links have converged to their exact target state."""
        failures = []
        for key, exp_state in expected.items():
            actual = self.states.get(key)
            if actual == exp_state:
                continue
            failures.append(key)
        return len(failures) == 0, failures


async def verify_bilateral_tables_and_hold_stability(monitor):
    """Verify inbound channel flags/probe counts and hold-timer stability under offline ports."""
    client = RPCClient(f"link-minimal-verify-{os.getpid()}", host="localhost")
    client.set_handler(
        "link.control",
        None,
        "quantnet_mq.schema.models.link_adjacency.linkControl",
    )
    await client.start()
    try:
        # 1. Verify inbound channel classification and probe reception on LBNL-SWITCH
        sw_show = json.loads(
            await client.call("link.control", {"action": "show"}, topic="link/LBNL-SWITCH", timeout=10.0)
        )
        if sw_show.get("status") != "ok":
            return False, f"LBNL-SWITCH show failed: {sw_show}"
        sw_links = sw_show.get("data", {}).get("links", {})
        in_ch1 = sw_links.get("LBNL-Q:1") or {}
        in_ch4 = sw_links.get("LBNL-Q:4") or {}
        if in_ch1.get("direction") != "in" or in_ch1.get("is_quantum") is not True:
            return False, f"LBNL-SWITCH inbound LBNL-Q:1 mismatch: {in_ch1}"
        if in_ch1.get("probe_rx_count", 0) < 1 or in_ch1.get("probe_ok_count", 0) < 1:
            return False, f"LBNL-SWITCH LBNL-Q:1 missing probe rx/ok telemetry: {in_ch1}"
        if in_ch4.get("direction") != "in" or in_ch4.get("is_quantum") is not False:
            return False, f"LBNL-SWITCH inbound LBNL-Q:4 mismatch: {in_ch4}"

        # 2. Verify classical hello RTT sanity on LBNL-SWITCH:4 (guards TCP_NODELAY)
        q_ch4_resp = json.loads(
            await client.call(
                "link.control",
                {"action": "show_detail", "target": "LBNL-SWITCH:4"},
                topic="link/LBNL-Q",
                timeout=10.0,
            )
        )
        if q_ch4_resp.get("status") != "ok":
            return False, f"LBNL-Q show_detail(LBNL-SWITCH:4) failed: {q_ch4_resp}"
        q_ch4_info = q_ch4_resp.get("data", {}).get("last_probe_info") or {}
        rtt_ms = q_ch4_info.get("rtt_ms")
        if not isinstance(rtt_ms, (int, float)) or rtt_ms < 0 or rtt_ms >= 250:
            return False, f"Classical hello RTT out of expected range (<250ms): {q_ch4_info}"

        # 3. Shorten hold-time (9s) and hello-interval (2s) on LBNL-Q and hello-interval (3s)
        # on LBNL-SWITCH while 6 offline switch ports remain disconnected, then hold 13s.
        # Concurrent + cadence loop: 3.0s gap << 9s hold-time.
        # Sequential regression: 6 * 2.0s = 12s > 9s hold-time, caught within 13s.
        await client.call(
            "link.control",
            {"action": "set", "param": "hello-interval", "value": 2},
            topic="link/LBNL-Q",
            timeout=10.0,
        )
        await client.call(
            "link.control",
            {"action": "set", "param": "hold-time", "value": 9},
            topic="link/LBNL-Q",
            timeout=10.0,
        )
        await client.call(
            "link.control",
            {"action": "set", "param": "hello-interval", "value": 3},
            topic="link/LBNL-SWITCH",
            timeout=10.0,
        )
        down_before = len(monitor.down_events)
        log.info("Holding 13s (> 9s hold-time) with 6 offline ports on LBNL-SWITCH...")
        await asyncio.sleep(13)
        down_after = len(monitor.down_events)
        if down_after > down_before:
            return False, f"Unexpected DOWN events during hold stability window: {monitor.down_events[down_before:]}"

        q_show = json.loads(
            await client.call("link.control", {"action": "show"}, topic="link/LBNL-Q", timeout=10.0)
        )
        sw_show_after = json.loads(
            await client.call("link.control", {"action": "show"}, topic="link/LBNL-SWITCH", timeout=10.0)
        )
        q_links = q_show.get("data", {}).get("links", {})
        sw_links_after = sw_show_after.get("data", {}).get("links", {})

        checks = {
            ("LBNL-Q", "LBNL-SWITCH", "1"): q_links.get("LBNL-SWITCH:1", {}).get("state"),
            ("LBNL-Q", "LBNL-SWITCH", "4"): q_links.get("LBNL-SWITCH:4", {}).get("state"),
            ("LBNL-SWITCH", "LBNL-Q", "2"): sw_links_after.get("LBNL-Q:2", {}).get("state"),
            ("LBNL-SWITCH", "LBNL-Q", "3"): sw_links_after.get("LBNL-Q:3", {}).get("state"),
        }
        for key, exp_state in EXPECTED_LINKS.items():
            if monitor.states.get(key) != exp_state:
                return False, f"Monitor state drifted for {key}: {monitor.states.get(key)} != {exp_state}"
            if checks.get(key) != exp_state:
                return False, f"Agent table drifted for {key}: {checks.get(key)} != {exp_state}"

        return True, f"Inbound ch1/ch4 flags, RTT={rtt_ms}ms, and 13s hold-timer stability verified"
    finally:
        await client.stop()


def print_summary(monitor, expected):
    """Print a summary table of link states."""
    print("\nMINIMAL LINK ADJACENCY CONVERGENCE RESULTS")
    print("=" * 70)
    print(f"{'SRC':<15} {'DST':<15} {'CH':>3}  {'EXPECTED':<12} {'ACTUAL':<12} {'STATUS':<10}")
    print("-" * 70)

    all_ok = True
    for key in sorted(expected.keys()):
        src, dst, ch = key
        exp_state = expected[key]
        actual = monitor.states.get(key, "NONE")

        if actual == exp_state:
            status = "OK"
        else:
            status = "FAIL"
            all_ok = False

        print(f"{src:<15} {dst:<15} {ch:>3}  {exp_state:<12} {actual:<12} {status:<10}")

    print("-" * 70)
    total = len(expected)
    converged = sum(1 for k in expected if monitor.states.get(k) == expected[k])
    print(f"Total: {converged}/{total} links converged")
    print("=" * 70)
    return all_ok


async def main():
    """Main minimal test flow."""
    procs = []
    try:
        # 1. Start controller
        log.info("Starting controller...")
        procs.append(start_controller())
        await asyncio.sleep(2)

        # 2. Start only 2 agents
        log.info("Starting 2 agents (LBNL-Q, LBNL-SWITCH)...")
        topo_dir = os.path.join(WORKSPACE, "qn-mq", "quantnet_mq", "schema", "examples", "topology")
        for agent_id, config_file in AGENTS.items():
            node_config = os.path.join(topo_dir, config_file)
            procs.append(start_agent(agent_id, node_config))
            await asyncio.sleep(0.5)

        # 3. Connect monitor
        log.info("Connecting to MQTT monitor...")
        monitor = LinkMonitor(set(AGENTS.keys()))
        server = MsgServer(host="localhost")
        server.subscribe("monitor", monitor.on_message)
        await server.start()

        # 4. Poll for convergence
        log.info("Waiting for link convergence (timeout: 60s)...")
        timeout = 60
        interval = 2
        elapsed = 0
        converged = False

        while elapsed < timeout:
            await asyncio.sleep(interval)
            elapsed += interval
            is_converged, failures = monitor.check_convergence(EXPECTED_LINKS)
            n_ok = len(EXPECTED_LINKS) - len(failures)
            print(f"[{elapsed:3d}s] {n_ok}/{len(EXPECTED_LINKS)} links converged", flush=True)

            if is_converged:
                converged = True
                log.info("All links converged!")
                break

        # 5. Print summary
        all_ok = print_summary(monitor, EXPECTED_LINKS)

        if not converged or not all_ok:
            log.error("FAILED: Not all links converged")
            return False

        # 6. Verify bilateral inbound channel flags and hold-timer stability
        log.info("Verifying bilateral tables and 18s hold-timer stability...")
        bilateral_ok, bilateral_msg = await verify_bilateral_tables_and_hold_stability(monitor)
        if not bilateral_ok:
            log.error("FAILED bilateral verification: %s", bilateral_msg)
            return False
        log.info("Bilateral verification passed: %s", bilateral_msg)

        # 7. Check logs for errors
        log.info("Checking process logs for errors...")
        log_errors = check_logs(procs)
        if log_errors:
            log.error("Log errors found:")
            for err in log_errors:
                log.error(err)
            return False

        log.info("SUCCESS: All minimal test links converged and remained stable")
        return True

    finally:
        log.info("Terminating processes...")
        terminate_all(procs)


if __name__ == "__main__":
    try:
        success = asyncio.run(main())
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        log.info("Interrupted")
        sys.exit(1)
    except Exception as e:
        log.error("Fatal error: %s", e, exc_info=True)
        sys.exit(1)
